/**
 * Supported Turbopuffer drop-in client adapter for Kosha `/v1` (#964).
 *
 * Graduated from `scripts/turbopuffer_replay/adapter.py` into a tested,
 * supported TypeScript SDK subpath (`@decover/kosha/compat/turbopuffer`) so
 * applications built against Turbopuffer can switch to Kosha by swapping only
 * the client layer.
 */

import { KoshaConfigError, KoshaError } from "../errors.js";
import type { RetryOptions } from "../retry.js";
import { Transport, type CallOptions } from "../transport.js";

/** Maximum groups returned by a grouped count aggregation. */
export const MAX_GROUPS = 10_000;

export const MATCH_ALL: Record<string, unknown> = { match_all: {} };

export const COMPARISONS: Readonly<Record<string, string>> = {
  Lt: "lt",
  Lte: "lte",
  Gt: "gt",
  Gte: "gte",
};

const SUPPORTED_WRITE_KEYS = new Set([
  "upsert_rows",
  "upsert_columns",
  "upsert_condition",
  "patch_rows",
  "patch_columns",
  "patch_condition",
  "deletes",
  "delete_by_filter",
  "distance_metric",
  "schema",
]);

const SUPPORTED_QUERY_KEYS = new Set([
  "rank_by",
  "filters",
  "top_k",
  "aggregate_by",
  "group_by",
  "include_attributes",
  "include_vectors",
]);

/** Thrown when a Turbopuffer construct has no Kosha mapping. */
export class UnsupportedError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "UnsupportedError";
  }
}

export type KoshaFieldTypeName =
  | "Text"
  | "Keyword"
  | "Integer"
  | "Float"
  | "Date"
  | "Boolean"
  | "Vector"
  | "GeoPoint"
  | "SparseVector"
  | "Uuid";

export type TurbopufferSchema = Record<string, KoshaFieldTypeName | string>;

export type TurbopufferRow = Record<string, unknown> & { id: string | number };

export type TurbopufferColumns = Record<string, unknown[]>;

export interface TurbopufferWriteRequest {
  upsert_rows?: TurbopufferRow[];
  upsert_columns?: TurbopufferColumns;
  upsert_condition?: unknown[];
  patch_rows?: TurbopufferRow[];
  patch_columns?: TurbopufferColumns;
  patch_condition?: unknown[];
  deletes?: Array<string | number>;
  delete_by_filter?: unknown[];
  distance_metric?: string;
  schema?: TurbopufferSchema;
  [key: string]: unknown;
}

export interface TurbopufferWriteResponse {
  rows_affected: number;
  statuses?: string[];
}

export interface TurbopufferQueryRequest {
  rank_by?: unknown[];
  filters?: unknown[];
  top_k?: number;
  aggregate_by?: Record<string, unknown>;
  group_by?: string[];
  include_attributes?: boolean | string[];
  include_vectors?: boolean;
  [key: string]: unknown;
}

export interface TurbopufferQueryResponse {
  rows?: Array<Record<string, unknown>>;
  aggregations?: Record<string, number>;
  aggregation_groups?: Array<Record<string, unknown>>;
}

export interface TurbopufferMultiQueryResponse {
  results: TurbopufferQueryResponse[];
}

export interface TurbopufferClientOptions {
  /** Kosha API key; defaults to KOSHA_API_KEY env var. */
  apiKey?: string;
  /** Kosha server base URL; defaults to KOSHA_HOST env var. */
  baseUrl?: string;
  /** Retry policy. */
  retry?: RetryOptions;
  /** Per-attempt timeout in milliseconds. */
  timeoutMs?: number;
  /** Custom fetch implementation. */
  fetch?: typeof globalThis.fetch;
  /** Extra headers sent on every request. */
  headers?: Record<string, string>;
}

function env(name: string): string | undefined {
  const p = (globalThis as { process?: { env?: Record<string, string | undefined> } }).process;
  const v = p?.env?.[name];
  return v === undefined || v === "" ? undefined : v;
}

function stringifyValue(v: unknown): string {
  if (typeof v === "boolean") return v ? "true" : "false";
  return String(v);
}

function tokenize(v: unknown): string[] {
  if (Array.isArray(v)) return v.map((t) => String(t).toLowerCase());
  const s = String(v).trim().toLowerCase();
  return s === "" ? [] : s.split(/\s+/);
}

function inferFieldType(v: unknown): KoshaFieldTypeName {
  if (typeof v === "boolean") return "Boolean";
  if (typeof v === "number") return Number.isInteger(v) ? "Integer" : "Float";
  if (Array.isArray(v) && v.length > 0 && v.every((x) => typeof x === "number")) {
    return "Vector";
  }
  return "Text";
}

function decodeFieldValue(fieldType: string | undefined, raw: unknown): unknown {
  if (typeof raw !== "string") return raw;
  const ft = (fieldType ?? "").toLowerCase();
  if (ft === "integer" || ft === "field_type_integer") {
    const n = Number(raw);
    return Number.isInteger(n) ? n : raw;
  }
  if (ft === "float" || ft === "field_type_float") {
    const n = Number(raw);
    return Number.isNaN(n) ? raw : n;
  }
  if (ft === "boolean" || ft === "field_type_boolean") {
    if (raw.toLowerCase() === "true") return true;
    if (raw.toLowerCase() === "false") return false;
    return raw;
  }
  if (ft === "vector" || ft === "field_type_vector") {
    try {
      const parsed: unknown = JSON.parse(raw);
      if (Array.isArray(parsed)) return parsed;
    } catch {
      // keep raw string
    }
  }
  return raw;
}

function formatFloat(x: number): string {
  return Number.isInteger(x) ? `${x}.0` : String(x);
}

/** Translate a Turbopuffer filter expression into a Kosha filter clause. */
export function filterClause(f: unknown): Record<string, unknown> {
  if (!Array.isArray(f) || f.length < 2) {
    throw new UnsupportedError(`filter ${JSON.stringify(f)}`);
  }
  if (f[0] === "And" || f[0] === "Or") {
    if (!Array.isArray(f[1])) {
      throw new UnsupportedError(`filter ${JSON.stringify(f)}`);
    }
    const children = f[1].map((c) => filterClause(c));
    if (f[0] === "And") return { bool: { must: children } };
    return { bool: { should: children, minimum_should_match: 1 } };
  }
  if (f[0] === "Not") {
    return { bool: { must_not: [filterClause(f[1])] } };
  }
  const field = String(f[0]);
  const op = String(f[1]);
  const operand = f.length > 2 ? f[2] : undefined;

  if (op === "Eq") return { term: { [field]: stringifyValue(operand) } };
  if (op === "NotEq") return { bool: { must_not: [{ term: { [field]: stringifyValue(operand) } }] } };
  if (op === "In") {
    if (!Array.isArray(operand)) {
      throw new UnsupportedError(`In filter operand must be an array, got ${JSON.stringify(operand)}`);
    }
    return { terms: { [field]: operand.map(stringifyValue) } };
  }
  if (op === "NotIn") {
    if (!Array.isArray(operand)) {
      throw new UnsupportedError(`NotIn filter operand must be an array, got ${JSON.stringify(operand)}`);
    }
    return { bool: { must_not: [{ terms: { [field]: operand.map(stringifyValue) } }] } };
  }
  const cmp = COMPARISONS[op];
  if (cmp !== undefined) {
    return { range: { [field]: { [cmp]: stringifyValue(operand) } } };
  }
  if (op === "ContainsAllTokens" || op === "ContainsAnyToken") {
    const mode = op === "ContainsAllTokens" ? "all" : "any";
    return { contains_tokens: { field, tokens: tokenize(operand), mode } };
  }
  if (op === "ContainsTokenSequence") {
    return { contains_token_sequence: { field, tokens: tokenize(operand) } };
  }
  throw new UnsupportedError(`filter operator ${JSON.stringify(op)}`);
}

function rankClause(c: unknown, weight = 1.0): Record<string, unknown> {
  if (!Array.isArray(c) || c.length === 0) {
    throw new UnsupportedError(`rank clause ${JSON.stringify(c)}`);
  }
  if (c[0] === "Product") {
    if (c.length !== 2 || !Array.isArray(c[1]) || c[1].length !== 2) {
      throw new UnsupportedError(`Product clause ${JSON.stringify(c)}`);
    }
    let [w, inner] = c[1] as [unknown, unknown];
    if (typeof inner === "number") {
      [w, inner] = [inner, w];
    }
    if (typeof w !== "number") {
      throw new UnsupportedError(`Product weight must be numeric, got ${JSON.stringify(w)}`);
    }
    return rankClause(inner, weight * w);
  }
  let clause: Record<string, unknown>;
  if (c.length === 3 && c[1] === "BM25") {
    clause = { bm25: { field: c[0], query: c[2] } };
  } else {
    clause = { filter: filterClause(c) };
  }
  if (weight !== 1.0) {
    clause.weight = weight;
  }
  return clause;
}

function hasTokenFilter(f: unknown): boolean {
  if (!Array.isArray(f)) return false;
  if (
    f.length > 1 &&
    (f[1] === "ContainsAllTokens" || f[1] === "ContainsAnyToken" || f[1] === "ContainsTokenSequence")
  ) {
    return true;
  }
  return f.some((c) => Array.isArray(c) && hasTokenFilter(c));
}

/** Classify a Turbopuffer query by its replay primitive name. */
export function primitive(query: TurbopufferQueryRequest): string {
  if (query.aggregate_by !== undefined) {
    return query.group_by && query.group_by.length > 0 ? "group_count" : "count";
  }
  const rankBy = query.rank_by ?? [];
  if (rankBy.length > 0 && (rankBy[0] === "Sum" || rankBy[0] === "Max")) {
    return "composite_rank";
  }
  if (rankBy.length === 3 && rankBy[1] === "BM25") {
    if (query.filters && hasTokenFilter(query.filters)) return "token_filter";
    return "bm25";
  }
  if (rankBy.length === 3 && rankBy[1] === "ANN") {
    return "knn";
  }
  if (query.filters && hasTokenFilter(query.filters)) return "token_filter";
  return "filter_order";
}

/** Transpose Turbopuffer `upsert_columns` / `patch_columns` into row objects. */
export function columnsToRows(columns: TurbopufferColumns): TurbopufferRow[] {
  if (!columns || typeof columns !== "object" || Array.isArray(columns)) {
    throw new UnsupportedError("columns payload must be an object");
  }
  const keys = Object.keys(columns);
  if (keys.length === 0) return [];
  const idCol = columns.id;
  if (!Array.isArray(idCol)) {
    throw new UnsupportedError("columns payload must include an array 'id' column");
  }
  const n = idCol.length;
  for (const key of keys) {
    const col = columns[key];
    if (!Array.isArray(col)) {
      throw new UnsupportedError(`column ${JSON.stringify(key)} must be an array`);
    }
    if (col.length !== n) {
      throw new UnsupportedError(
        `column ${JSON.stringify(key)} length ${col.length} does not match 'id' column length ${n}`,
      );
    }
  }
  const rows: TurbopufferRow[] = [];
  for (let i = 0; i < n; i++) {
    const row: Record<string, unknown> = {};
    for (const key of keys) {
      const val = columns[key]?.[i];
      if (val !== undefined && (val !== null || key === "id")) {
        row[key] = val;
      }
    }
    rows.push(row as TurbopufferRow);
  }
  return rows;
}

/** Translate a Turbopuffer query into a Kosha `/v1/namespaces/{ns}/search` body. */
export function searchBody(query: TurbopufferQueryRequest): Record<string, unknown> {
  if (!query || typeof query !== "object" || Array.isArray(query)) {
    throw new UnsupportedError("query must be an object");
  }
  const unknown = Object.keys(query).filter((k) => !SUPPORTED_QUERY_KEYS.has(k));
  if (unknown.length > 0) {
    throw new UnsupportedError(`unsupported query parameter(s): ${unknown.sort().join(", ")}`);
  }

  const inc = query.include_attributes;
  if (
    inc !== undefined &&
    typeof inc !== "boolean" &&
    !(Array.isArray(inc) && inc.every((a) => typeof a === "string"))
  ) {
    throw new UnsupportedError(`include_attributes must be boolean or string[], got ${JSON.stringify(inc)}`);
  }

  const topK = Math.trunc(query.top_k ?? 10);
  const body: Record<string, unknown> = {
    query_text: "",
    max_results: topK,
    exact_total_hits: true,
  };
  let filt: Record<string, unknown> | undefined =
    query.filters !== undefined ? filterClause(query.filters) : undefined;

  if (query.aggregate_by !== undefined) {
    const aggs = query.aggregate_by;
    if (!aggs || typeof aggs !== "object" || Array.isArray(aggs) || Object.keys(aggs).length === 0) {
      throw new UnsupportedError(`aggregate_by ${JSON.stringify(aggs)}`);
    }
    for (const spec of Object.values(aggs)) {
      if (!Array.isArray(spec) || spec.length !== 1 || spec[0] !== "Count") {
        throw new UnsupportedError(`aggregate_by ${JSON.stringify(aggs)}`);
      }
    }
    const groupBy = query.group_by ?? [];
    if (!Array.isArray(groupBy) || groupBy.length > 1) {
      throw new UnsupportedError("group_by on more than one attribute");
    }
    body.max_results = 0;
    if (groupBy.length === 1) {
      body.aggs = { groups: { terms: { field: groupBy[0], size: MAX_GROUPS } } };
    }
    body.filter = filt ?? MATCH_ALL;
    return body;
  }

  const rankBy = query.rank_by;
  if (!Array.isArray(rankBy) || rankBy.length === 0) {
    throw new UnsupportedError("a query with neither rank_by nor aggregate_by");
  }
  if (rankBy[0] === "Sum" || rankBy[0] === "Max") {
    if (rankBy.length !== 2 || !Array.isArray(rankBy[1])) {
      throw new UnsupportedError(`rank_by ${JSON.stringify(rankBy)}`);
    }
    const key = rankBy[0].toLowerCase();
    body.rank_by = { [key]: rankBy[1].map((c) => rankClause(c)) };
  } else if (rankBy.length === 3 && rankBy[1] === "BM25") {
    body.query_text = rankBy[2];
    body.fields = [rankBy[0]];
    body.operator = "or";
  } else if (rankBy.length === 3 && rankBy[1] === "ANN") {
    const knn: Record<string, unknown> = {
      field: rankBy[0],
      vector: rankBy[2],
      k: topK,
      num_candidates: Math.max(100, 10 * topK),
    };
    if (filt) {
      knn.filter = filt;
      filt = undefined;
    }
    body.knn = knn;
  } else if (rankBy.length === 2 && (rankBy[1] === "asc" || rankBy[1] === "desc")) {
    const attr = rankBy[0] === "id" ? "_id" : String(rankBy[0]);
    const sort: Array<Record<string, { order: string }>> = [{ [attr]: { order: rankBy[1] } }];
    if (attr !== "_id") {
      sort.push({ _id: { order: "asc" } });
    }
    body.sort = sort;
    filt = filt ?? MATCH_ALL;
  } else {
    throw new UnsupportedError(`rank_by ${JSON.stringify(rankBy)}`);
  }

  if (filt) {
    body.filter = filt;
  }
  return body;
}

/** Translate a Turbopuffer row into a Kosha document. */
export function document(row: TurbopufferRow, schema?: TurbopufferSchema): Record<string, unknown> {
  if (row.id === undefined || row.id === null) {
    throw new UnsupportedError("row is missing required 'id' attribute");
  }
  const idStr = String(row.id);
  const fields: Array<{ name: string; field_type: string; value: string }> =
    schema && "id" in schema ? [] : [{ name: "id", field_type: "Keyword", value: idStr }];

  for (const [name, value] of Object.entries(row)) {
    if (name === "id" || value === undefined || value === null) continue;
    let kind: string;
    if (schema) {
      const mapped = schema[name];
      if (!mapped) {
        throw new UnsupportedError(`attribute ${JSON.stringify(name)} is not in the schema`);
      }
      kind = mapped;
    } else {
      kind = inferFieldType(value);
    }
    let text: string;
    if (kind === "Vector") {
      if (!Array.isArray(value)) {
        throw new UnsupportedError(`vector attribute ${JSON.stringify(name)} must be an array`);
      }
      text = `[${value.map((x) => formatFloat(Number(x))).join(",")}]`;
    } else {
      text = stringifyValue(value);
    }
    fields.push({ name, field_type: kind, value: text });
  }
  return { id: idStr, fields };
}

/** Translate a Turbopuffer `upsert_condition` / `patch_condition` into a Kosha write condition. */
export function condition(cond: unknown[] | undefined | null): Record<string, unknown> | undefined {
  if (cond === undefined || cond === null) return undefined;
  if (!Array.isArray(cond)) {
    throw new UnsupportedError(`condition ${JSON.stringify(cond)}`);
  }
  if (cond.length === 3 && cond[1] === "Eq" && cond[2] === null) {
    return { not_exists: true };
  }
  if (
    cond.length === 3 &&
    (cond[1] === "Lt" || cond[1] === "Lte" || cond[1] === "Eq") &&
    Array.isArray(cond[2]) &&
    cond[2].length === 2 &&
    cond[2][0] === "$ref_new" &&
    cond[2][1] === cond[0]
  ) {
    return { field: cond[0], op: String(cond[1]).toLowerCase(), ref: "new" };
  }
  throw new UnsupportedError(`condition ${JSON.stringify(cond)}`);
}

/** Translate a Turbopuffer write into ordered `[pathSuffix, koshaBody]` requests. */
export function writeRequests(
  write: TurbopufferWriteRequest,
  schema?: TurbopufferSchema,
): Array<[string, Record<string, unknown>]> {
  if (!write || typeof write !== "object" || Array.isArray(write)) {
    throw new UnsupportedError("write payload must be an object");
  }
  const unknown = Object.keys(write).filter((k) => !SUPPORTED_WRITE_KEYS.has(k));
  if (unknown.length > 0) {
    throw new UnsupportedError(`unsupported write parameter(s): ${unknown.sort().join(", ")}`);
  }
  if (
    write.distance_metric !== undefined &&
    write.distance_metric !== "cosine_distance" &&
    write.distance_metric !== "cosine"
  ) {
    throw new UnsupportedError(
      `distance_metric ${JSON.stringify(write.distance_metric)} is not supported by Kosha (use cosine_distance)`,
    );
  }

  const out: Array<[string, Record<string, unknown>]> = [];

  const upsertRows: TurbopufferRow[] = [];
  if (write.upsert_rows) upsertRows.push(...write.upsert_rows);
  if (write.upsert_columns) upsertRows.push(...columnsToRows(write.upsert_columns));
  if (upsertRows.length > 0) {
    const body: Record<string, unknown> = {
      documents: upsertRows.map((r) => document(r, schema)),
    };
    const cond = condition(write.upsert_condition);
    if (cond !== undefined) body.condition = cond;
    out.push(["documents", body]);
  }

  const patchRows: TurbopufferRow[] = [];
  if (write.patch_rows) patchRows.push(...write.patch_rows);
  if (write.patch_columns) patchRows.push(...columnsToRows(write.patch_columns));
  if (patchRows.length > 0) {
    const body: Record<string, unknown> = {
      documents: patchRows.map((r) => document(r, schema)),
    };
    const cond = condition(write.patch_condition);
    if (cond !== undefined) body.condition = cond;
    out.push(["replace", body]);
  }

  if (write.deletes && write.deletes.length > 0) {
    out.push(["delete", { filter: { terms: { id: write.deletes.map(String) } } }]);
  }
  if (write.delete_by_filter !== undefined) {
    out.push(["delete", { filter: filterClause(write.delete_by_filter) }]);
  }
  return out;
}

/** Translate a Kosha search response back into the Turbopuffer response shape. */
export function queryResponse(
  query: TurbopufferQueryRequest,
  kosha: Record<string, unknown>,
): TurbopufferQueryResponse {
  if (query.aggregate_by !== undefined) {
    const name = Object.keys(query.aggregate_by)[0] ?? "count";
    if (query.group_by && query.group_by.length > 0) {
      const attr = query.group_by[0] ?? "";
      const aggs = kosha.aggregations as Record<string, { buckets?: Array<{ key: unknown; doc_count: number }> }> | undefined;
      const buckets = aggs?.groups?.buckets ?? [];
      return {
        aggregation_groups: buckets.map((b) => ({ [attr]: b.key, [name]: b.doc_count })),
      };
    }
    return { aggregations: { [name]: Number(kosha.total_hits ?? 0) } };
  }

  const inc = query.include_attributes;
  const includeVectors = Boolean(query.include_vectors);
  const allowed = Array.isArray(inc) ? new Set(inc) : undefined;
  const results = (kosha.results as Array<Record<string, unknown>> | undefined) ?? [];

  const rows: Array<Record<string, unknown>> = results.map((r) => {
    const row: Record<string, unknown> = { id: r.doc_id, $score: r.score };
    if (inc || includeVectors) {
      const fields = (r.fields as Array<{ name?: string; field_type?: string; value?: unknown }> | undefined) ?? [];
      for (const f of fields) {
        const fname = f.name;
        if (!fname || fname === "id") continue;
        const ft = (f.field_type ?? "").toLowerCase();
        const isVec = ft === "vector" || ft === "field_type_vector";
        if (isVec) {
          if (!includeVectors && (!allowed || !allowed.has(fname))) continue;
        } else {
          if (!inc) continue;
          if (allowed && !allowed.has(fname)) continue;
        }
        const val = decodeFieldValue(f.field_type, f.value);
        if (fname in row) {
          const existing = row[fname];
          row[fname] = Array.isArray(existing) ? [...existing, val] : [existing, val];
        } else {
          row[fname] = val;
        }
      }
    }
    return row;
  });

  return { rows };
}

/** Drop-in Turbopuffer namespace handle backed by Kosha `/v1`. */
export class TurbopufferNamespace {
  readonly name: string;
  private readonly transport: Transport;
  private readonly schema?: TurbopufferSchema;

  constructor(name: string, transport: Transport, schema?: TurbopufferSchema) {
    if (!name) throw new KoshaConfigError("namespace name is empty");
    this.name = name;
    this.transport = transport;
    this.schema = schema ? { ...schema } : undefined;
  }

  private path(suffix: string): string {
    const enc = encodeURIComponent(this.name);
    return suffix ? `/v1/namespaces/${enc}/${suffix}` : `/v1/namespaces/${enc}`;
  }

  async write(req: TurbopufferWriteRequest, opts?: CallOptions): Promise<TurbopufferWriteResponse> {
    const effectiveSchema = req.schema ?? this.schema;
    const requests = writeRequests(req, effectiveSchema);
    let rowsAffected = 0;
    let statuses: string[] | undefined;

    for (const [suffix, body] of requests) {
      const resp = await this.transport.request<Record<string, unknown>>(
        "POST",
        this.path(suffix),
        body,
        opts,
      );
      if (typeof resp.indexed_count === "number") rowsAffected += resp.indexed_count;
      else if (typeof resp.deleted_count === "number") rowsAffected += resp.deleted_count;
      if ("condition" in body && Array.isArray(resp.results)) {
        statuses = resp.results.map((r) => String((r as { status?: unknown }).status ?? "applied"));
      }
    }
    return statuses !== undefined ? { rows_affected: rowsAffected, statuses } : { rows_affected: rowsAffected };
  }

  async query(req: TurbopufferQueryRequest, opts?: CallOptions): Promise<TurbopufferQueryResponse> {
    const body = searchBody(req);
    const resp = await this.transport.request<Record<string, unknown>>(
      "POST",
      this.path("search"),
      body,
      opts,
    );
    return queryResponse(req, resp);
  }

  async multiQuery(
    queries: TurbopufferQueryRequest[],
    opts?: CallOptions,
  ): Promise<TurbopufferMultiQueryResponse> {
    if (!Array.isArray(queries)) {
      throw new UnsupportedError("multiQuery expects an array of query objects");
    }
    const bodies = queries.map((q) => searchBody(q));
    const resp = await this.transport.request<{
      responses?: Array<{ status: number; result?: Record<string, unknown>; error?: unknown }>;
    }>("POST", this.path("msearch"), { queries: bodies }, opts);
    const items = resp.responses ?? [];
    if (items.length !== queries.length) {
      throw new KoshaError({
        status: 502,
        code: "bad_gateway",
        message: `msearch returned ${items.length} responses for ${queries.length} queries`,
        retryable: false,
      });
    }
    const results = queries.map((q, i) => {
      const item = items[i]!;
      if (item.status < 200 || item.status >= 300) {
        throw new KoshaError({
          status: item.status,
          code: "msearch_item_error",
          message: typeof item.error === "string" ? item.error : JSON.stringify(item.error),
          retryable: false,
        });
      }
      return queryResponse(q, item.result ?? {});
    });
    return { results };
  }

  /** Snake-case alias matching the Turbopuffer HTTP/Python naming. */
  multi_query(
    queries: TurbopufferQueryRequest[],
    opts?: CallOptions,
  ): Promise<TurbopufferMultiQueryResponse> {
    return this.multiQuery(queries, opts);
  }

  hintCacheWarm(opts?: CallOptions): Promise<Record<string, unknown>> {
    return this.transport.request("POST", this.path("hint_cache_warm"), {}, opts);
  }

  /** Snake-case alias matching the Turbopuffer HTTP/Python naming. */
  hint_cache_warm(opts?: CallOptions): Promise<Record<string, unknown>> {
    return this.hintCacheWarm(opts);
  }

  flush(opts?: CallOptions): Promise<Record<string, unknown>> {
    return this.transport.request("POST", this.path("flush"), {}, opts);
  }

  deleteAll(opts?: CallOptions): Promise<Record<string, unknown>> {
    return this.transport.request("DELETE", this.path(""), undefined, opts);
  }
}

/** Drop-in Turbopuffer client backed by Kosha `/v1`. */
export class TurbopufferClient {
  private readonly transport: Transport;

  constructor(opts: TurbopufferClientOptions = {}) {
    const apiKey = opts.apiKey ?? env("KOSHA_API_KEY") ?? "";
    const baseUrl = opts.baseUrl ?? env("KOSHA_HOST");
    if (!baseUrl) {
      throw new KoshaConfigError("no server URL: pass baseUrl or set KOSHA_HOST");
    }
    if (!/^https?:\/\//.test(baseUrl)) {
      throw new KoshaConfigError(`server URL must start with http:// or https://, got ${baseUrl}`);
    }
    this.transport = new Transport({
      baseUrl,
      apiKey,
      ...(opts.retry ? { retry: opts.retry } : {}),
      ...(opts.timeoutMs !== undefined ? { timeoutMs: opts.timeoutMs } : {}),
      ...(opts.fetch ? { fetch: opts.fetch } : {}),
      ...(opts.headers ? { headers: opts.headers } : {}),
    });
  }

  namespace(name: string, schema?: TurbopufferSchema): TurbopufferNamespace {
    return new TurbopufferNamespace(name, this.transport, schema);
  }

  async namespaces(
    filter?: { prefix?: string },
    opts?: CallOptions,
  ): Promise<{ namespaces: Array<{ id: string }> }> {
    const resp = await this.transport.request<{ namespaces?: Array<{ name?: string; id?: string } | string> }>(
      "GET",
      "/v1/namespaces",
      undefined,
      opts,
    );
    const prefix = filter?.prefix;
    const out: Array<{ id: string }> = [];
    for (const item of resp.namespaces ?? []) {
      const id = typeof item === "string" ? item : (item.name ?? item.id ?? "");
      if (!id) continue;
      if (prefix && !id.startsWith(prefix)) continue;
      out.push({ id });
    }
    return { namespaces: out };
  }
}
