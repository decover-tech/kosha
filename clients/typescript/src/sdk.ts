// The ordinary-document namespace handle (clients/SDK.md, issues #591-#596).
import { bulkIndex, type BulkOptions, type BulkResult } from "./bulk.js";
import {
  decodeHit,
  decodeSearch,
  documentId,
  encodeDocument,
  normalizeTypes,
  type KoshaDocument,
  type SearchHit,
  type SearchResult,
} from "./documents.js";
import { KoshaConfigError, KoshaError, isRecord } from "./errors.js";
import { normalizeFilter, type Filter } from "./filters.js";
import { searchAll } from "./paginate.js";
import type { CallOptions, Transport } from "./transport.js";
import type { FieldType, Hit, NamespaceBranch, SearchRequest, SearchResponse } from "./types.js";
import type { NativeNamespace } from "./client.js";

export type Consistency = "strong" | "eventual";

export interface NamespaceOptions {
  /** Explicit field types: `{ status: "keyword", at: "date", count: "integer" }`. */
  types?: Record<string, string>;
  /** Default read consistency for this handle (the server default is strong). */
  consistency?: Consistency;
}

export type SortSpec = string | Record<string, { order?: "asc" | "desc" }>;

export interface SearchOptions extends CallOptions {
  filter?: Filter;
  /** Text fields the query matches, optionally boosted (`"title^2"`); default every Text field. */
  fields?: string[];
  /** Return only these stored fields. */
  select?: string[];
  limit?: number;
  offset?: number;
  /** `"field"`, `"-field"` (descending) or `{ field: { order } }`. */
  sort?: SortSpec | SortSpec[];
  highlight?: string[];
  /** Tags around each highlighted term, `[pre, post]`; default `["<b>", "</b>"]`, `["", ""]` for plain text. */
  highlightTags?: [string, string];
  /**
   * How the words of `text` combine: `"and"` (every word must match) or `"or"`
   * (any word; documents matching more words rank higher). Unset: the
   * namespace schema's `default_operator`, else `"and"`. Use `"or"` for
   * natural-language questions.
   */
  operator?: QueryOperator;
  rerank?: RerankOptions;
  consistency?: Consistency;
  /** Count every match instead of stopping at the server's cap. */
  exactTotal?: boolean;
  timings?: boolean;
}

export interface RerankOptions {
  provider?: string;
  model?: string;
  field?: string;
  query?: string;
  top_n?: number;
  timeout_ms?: number;
}

export interface SemanticOptions extends CallOptions {
  text?: string;
  vector?: number[];
  k?: number;
  numCandidates?: number;
  filter?: Filter;
  select?: string[];
  rerank?: RerankOptions;
  consistency?: Consistency;
}

export interface HybridOptions extends CallOptions {
  vector?: number[];
  semanticText?: string;
  k?: number;
  limit?: number;
  filter?: Filter;
  select?: string[];
  rerank?: RerankOptions;
  rankConstant?: number;
  consistency?: Consistency;
}

export interface SearchQuery extends SearchOptions {
  text?: string;
}

export type SearchOutcome<T> = { index: number; ok: true; result: SearchResult<T> } | { index: number; ok: false; error: KoshaError };

export const MAX_SEARCH_MANY_CONCURRENCY = 32;

const CALL_KEYS = ["signal", "timeoutMs", "maxAttempts", "retryNonIdempotent", "headers"];
const SEARCH_KEYS = new Set([...CALL_KEYS, "filter", "fields", "select", "limit", "offset", "sort", "highlight", "highlightTags", "operator", "rerank", "consistency", "exactTotal", "timings"]);
const CREATE_KEYS = new Set([...CALL_KEYS, "schema", "existOk"]);
const GET_KEYS = new Set([...CALL_KEYS, "select", "consistency"]);
const SEMANTIC_KEYS = new Set([...CALL_KEYS, "text", "vector", "k", "numCandidates", "filter", "select", "rerank", "consistency"]);
const HYBRID_KEYS = new Set([...CALL_KEYS, "vector", "semanticText", "k", "limit", "filter", "select", "rerank", "rankConstant", "consistency"]);
const COUNT_KEYS = new Set([...CALL_KEYS, "text", "exact", "consistency"]);
const AGGREGATE_KEYS = new Set([...CALL_KEYS, "filter", "text", "consistency"]);
const SEARCH_MANY_KEYS = new Set(["concurrency", "signal"]);
const RERANK_KEYS = new Set(["provider", "model", "field", "query", "top_n", "timeout_ms"]);

export function checkKeys(what: string, opts: object | undefined, allowed: Set<string>): void {
  const unknown = Object.keys(opts ?? {}).filter((k) => !allowed.has(k));
  if (unknown.length > 0) throw new KoshaConfigError(`${what}: unsupported option(s) ${unknown.join(", ")}`);
}

function callOpts(o: CallOptions | undefined): CallOptions {
  const out: Record<string, unknown> = {};
  for (const k of CALL_KEYS) if (o && (o as Record<string, unknown>)[k] !== undefined) out[k] = (o as Record<string, unknown>)[k];
  return out as CallOptions;
}

function intAtLeast(name: string, v: unknown, min: number): number {
  if (typeof v !== "number" || !Number.isInteger(v) || v < min) throw new KoshaConfigError(`${name} must be an integer >= ${min}, got ${JSON.stringify(v)}`);
  return v;
}

function strings(name: string, v: unknown, nonEmpty = false): string[] {
  if (!Array.isArray(v) || (nonEmpty && v.length === 0) || !v.every((s) => typeof s === "string" && s)) {
    throw new KoshaConfigError(`${name} must be ${nonEmpty ? "a non-empty" : "an"} array of non-empty strings`);
  }
  return v as string[];
}

function consistency(v: unknown): Consistency | undefined {
  if (v !== undefined && v !== "strong" && v !== "eventual") throw new KoshaConfigError('consistency must be "strong" or "eventual"');
  return v as Consistency | undefined;
}

function sortSpec(v: SortSpec | SortSpec[]): Record<string, unknown>[] {
  return (Array.isArray(v) ? v : [v]).map((e) => {
    if (typeof e === "string") {
      const field = e.replace(/^-/, "");
      if (!field) throw new KoshaConfigError(`sort entries are "field", "-field" or { field: { order } }, got ${JSON.stringify(e)}`);
      return { [field]: { order: e.startsWith("-") ? "desc" : "asc" } };
    }
    if (isRecord(e) && Object.keys(e).length === 1) return e;
    throw new KoshaConfigError(`sort entries are "field", "-field" or { field: { order } }, got ${JSON.stringify(e)}`);
  });
}

function rerank(v: unknown): RerankOptions {
  if (!isRecord(v)) throw new KoshaConfigError("rerank must be an object like { provider, model, field }");
  checkKeys("rerank", v, RERANK_KEYS);
  return v as RerankOptions;
}

export type QueryOperator = "and" | "or";

function queryOperator(v: unknown): QueryOperator {
  if (v !== "and" && v !== "or") throw new KoshaConfigError(`operator is "and" or "or", got ${JSON.stringify(v)}`);
  return v;
}

/**
 * A namespace schema for agent memory and natural-language questions:
 * standard tokenizing, English stopwords and stemming on every Text field,
 * and match-any queries (documents matching more words rank higher). Pass
 * it to `create({ schema })`, optionally with `fields`.
 */
export const NATURAL_LANGUAGE_SCHEMA = Object.freeze({
  default_analyzer: ["standard", "stop", "stem"],
  default_operator: "or",
} as const);

/** The native search body for the ordinary search options. */
export function searchBody(text: string, o: SearchOptions = {}): SearchRequest {
  checkKeys("search", o, SEARCH_KEYS);
  if (typeof text !== "string") throw new KoshaConfigError("search text must be a string");
  const body: Record<string, unknown> = { query_text: text, max_results: intAtLeast("limit", o.limit ?? 10, 0) };
  if (o.filter !== undefined) body.filter = normalizeFilter(o.filter);
  else if (!text) body.filter = { match_all: {} };
  if (o.fields !== undefined) body.fields = strings("fields", o.fields);
  if (o.select !== undefined) body.source_includes = strings("select", o.select);
  if (intAtLeast("offset", o.offset ?? 0, 0) > 0) body.from = o.offset;
  if (o.sort !== undefined) body.sort = sortSpec(o.sort);
  if (o.highlight !== undefined) body.highlight = { fields: Object.fromEntries(strings("highlight", o.highlight, true).map((f) => [f, {}])) };
  if (o.highlightTags !== undefined) {
    if (o.highlight === undefined) throw new KoshaConfigError("highlightTags needs highlight (the fields to highlight)");
    const tags = o.highlightTags;
    if (!Array.isArray(tags) || tags.length !== 2 || !tags.every((t) => typeof t === "string")) {
      throw new KoshaConfigError('highlightTags is [pre, post], e.g. ["<mark>", "</mark>"]');
    }
    Object.assign(body.highlight as object, { pre_tags: [tags[0]], post_tags: [tags[1]] });
  }
  if (o.operator !== undefined) body.operator = queryOperator(o.operator);
  if (o.rerank !== undefined) body.rerank = rerank(o.rerank);
  if (consistency(o.consistency) !== undefined) body.consistency = o.consistency;
  if (o.exactTotal) body.exact_total_hits = true;
  if (o.timings) body.timings = true;
  return body as SearchRequest;
}

function knn(field: string, text: string | undefined, vector: number[] | undefined, k: number, numCandidates: number | undefined, filter: Filter | undefined) {
  if (typeof field !== "string" || !field) throw new KoshaConfigError("semantic search needs the vector field name");
  if ((text === undefined) === (vector === undefined)) {
    throw new KoshaConfigError("semantic search needs exactly one of text (embedded by the namespace's configured model; see putSchema) and vector");
  }
  const out: Record<string, unknown> = { field, k: intAtLeast("k", k, 1) };
  if (text !== undefined) {
    if (typeof text !== "string" || !text) throw new KoshaConfigError("semantic text must be a non-empty string");
    out.query_text = text;
  } else {
    if (!Array.isArray(vector) || vector.length === 0 || !vector.every((x) => typeof x === "number" && Number.isFinite(x))) {
      throw new KoshaConfigError("vector must be a non-empty array of finite numbers");
    }
    out.vector = vector;
  }
  if (numCandidates !== undefined) out.num_candidates = intAtLeast("numCandidates", numCandidates, 1);
  if (filter !== undefined) out.filter = normalizeFilter(filter);
  return out;
}

function idList(ids: string | number | (string | number)[]): string[] {
  const list = (Array.isArray(ids) ? ids : [ids]).map((id) => documentId({ id }));
  if (list.length === 0) throw new KoshaConfigError("pass at least one id");
  return list;
}

/**
 * An immutable handle on one namespace that reads and writes ordinary
 * documents. Creating one sends nothing; share it freely.
 */
export class Namespace<T extends Record<string, unknown> = Record<string, unknown>> {
  readonly name: string;
  readonly types: Readonly<Record<string, FieldType>>;
  readonly consistency: Consistency | undefined;
  /** The wire-level handle: field arrays and raw request/response bodies. */
  readonly native: NativeNamespace;

  constructor(
    private readonly transport: Transport,
    native: NativeNamespace,
    opts: NamespaceOptions = {},
  ) {
    checkKeys("namespace", opts, new Set(["types", "consistency"]));
    this.name = native.name;
    this.native = native;
    this.types = Object.freeze(normalizeTypes(opts.types));
    this.consistency = consistency(opts.consistency);
    Object.freeze(this);
  }

  /** A handle with more field types or another default consistency. */
  withOptions(opts: NamespaceOptions): Namespace<T> {
    checkKeys("withOptions", opts, new Set(["types", "consistency"]));
    const c = opts.consistency ?? this.consistency;
    return new Namespace<T>(this.transport, this.native, { types: { ...this.types, ...(opts.types ?? {}) }, ...(c ? { consistency: c } : {}) });
  }

  private path(action?: string): string {
    const base = `/v1/namespaces/${encodeURIComponent(this.name)}`;
    return action ? `${base}/${action}` : base;
  }

  private post<R>(action: string, body: unknown, o?: CallOptions): Promise<R> {
    return this.transport.request<R>("POST", this.path(action), body, callOpts(o));
  }

  private withDefault(body: SearchRequest): SearchRequest {
    return this.consistency && body.consistency === undefined ? { ...body, consistency: this.consistency } : body;
  }

  private async run(body: SearchRequest, o?: CallOptions): Promise<SearchResult<T>> {
    return decodeSearch<T>(await this.post<SearchResponse>("search", this.withDefault(body), o));
  }

  private encode(docs: KoshaDocument | KoshaDocument[], partial = false) {
    return (Array.isArray(docs) ? docs : [docs]).map((d) => encodeDocument(d, this.types as Record<string, FieldType>, partial));
  }

  // Setup
  /** Creates the namespace; an existing one is not an error unless `existOk` is false. */
  async create(opts: { schema?: Record<string, unknown>; existOk?: boolean } & CallOptions = {}): Promise<{ created: boolean }> {
    checkKeys("create", opts, CREATE_KEYS);
    const body: Record<string, unknown> = { namespace: this.name };
    if (opts.schema !== undefined) body.schema = opts.schema;
    try {
      await this.transport.request("POST", "/v1/namespaces", body, callOpts(opts));
      return { created: true };
    } catch (e) {
      if ((opts.existOk ?? true) && e instanceof KoshaError && e.status === 409 && (e.code === "already_exists" || e.code === "unknown")) return { created: false };
      throw e;
    }
  }

  /** Deletes this namespace and all of its documents. */
  drop(o?: CallOptions) {
    return this.transport.request("DELETE", this.path(), undefined, callOpts(o));
  }

  getSchema(o?: CallOptions) {
    return this.native.getSchema(callOpts(o));
  }

  /** Declares field types and embedding configuration; repeatable. */
  putSchema(schema: Parameters<NativeNamespace["putSchema"]>[0], o?: CallOptions) {
    return this.native.putSchema(schema, callOpts(o));
  }

  /** Configures the shard count (1..=256) before the first write. */
  setShards(shards: number, o?: CallOptions) {
    return this.native.setShards(shards, callOpts(o));
  }

  // Writes
  /** Writes whole documents: each replaces any stored document with its id. */
  async upsert(docs: KoshaDocument | KoshaDocument[], o?: CallOptions): Promise<{ written: number }> {
    const documents = this.encode(docs);
    const r = await this.post<{ indexed_count?: number }>("documents", { documents }, o);
    return { written: Number(r?.indexed_count ?? documents.length) };
  }

  /** Merges the given fields into stored documents; fields not given are kept. */
  async update(docs: KoshaDocument | KoshaDocument[], o?: CallOptions): Promise<{ written: number }> {
    const documents = this.encode(docs, true);
    const r = await this.post<{ indexed_count?: number }>("replace", { documents }, o);
    return { written: Number(r?.indexed_count ?? documents.length) };
  }

  /** Upserts any number of documents in byte/count-capped batches (same document model as upsert). */
  bulkUpsert(docs: Iterable<KoshaDocument> | AsyncIterable<KoshaDocument>, opts?: BulkOptions): Promise<BulkResult> {
    const types = this.types as Record<string, FieldType>;
    async function* encoded() {
      for await (const d of docs as AsyncIterable<KoshaDocument>) yield encodeDocument(d, types);
    }
    return bulkIndex(this.native, encoded(), opts);
  }

  /** Deletes documents by id. */
  async delete(ids: string | number | (string | number)[], o?: CallOptions): Promise<{ deleted: number }> {
    const r = await this.post<{ deleted?: number }>("delete", { filter: { terms: { id: idList(ids) } } }, o);
    return { deleted: Number(r?.deleted ?? 0) };
  }

  async deleteWhere(filter: Filter, o?: CallOptions): Promise<{ deleted: number }> {
    if (!isRecord(filter) || Object.keys(filter).length === 0) throw new KoshaConfigError("deleteWhere needs a filter");
    const r = await this.post<{ deleted?: number }>("delete", { filter: normalizeFilter(filter) }, o);
    return { deleted: Number(r?.deleted ?? 0) };
  }

  /** Persists buffered writes now. Never needed before a read. */
  flush(o?: CallOptions) {
    return this.native.flush(callOpts(o));
  }

  // Reads
  /** The stored document, or `undefined` if there is none with this id. */
  async get(id: string | number, o: { select?: string[]; consistency?: Consistency } & CallOptions = {}): Promise<T | undefined> {
    checkKeys("get", o, GET_KEYS);
    const docId = documentId({ id });
    const body: Record<string, unknown> = {
      query_text: "",
      filter: { match_all: {} },
      max_results: 1,
      sort: [{ _id: { order: "desc" } }],
      search_after: [`${docId}\u0000`],
    };
    if (o.select) body.source_includes = [...new Set([...strings("select", o.select), "id"])];
    if (consistency(o.consistency)) body.consistency = o.consistency;
    const r = await this.post<SearchResponse>("search", this.withDefault(body as SearchRequest), o);
    const hit = (r.results ?? []).find((h) => h.doc_id === docId);
    return hit ? decodeHit<T>(hit).document : undefined;
  }

  exists(ids: string | number | (string | number)[], o?: CallOptions) {
    return this.native.exists(idList(ids), callOpts(o));
  }

  /** Lexical (BM25) search; needs no embeddings. */
  search(text = "", opts: SearchOptions = {}): Promise<SearchResult<T>> {
    return this.run(searchBody(text, opts), opts);
  }

  /** kNN search by `vector`, or by `text` embedded with the namespace's configured model. */
  semanticSearch(field: string, o: SemanticOptions): Promise<SearchResult<T>> {
    checkKeys("semanticSearch", o, SEMANTIC_KEYS);
    const k = o.k ?? 10;
    const body = searchBody("", {
      limit: k,
      ...(o.select ? { select: o.select } : {}),
      ...(o.rerank ? { rerank: o.rerank } : {}),
      ...(o.consistency ? { consistency: o.consistency } : {}),
    }) as Record<string, unknown>;
    delete body.filter;
    body.knn = knn(field, o.text, o.vector, k, o.numCandidates, o.filter);
    body.mode = "semantic";
    return this.run(body as SearchRequest, o);
  }

  /** Lexical + kNN fused with RRF; the kNN side embeds `text` unless `vector` or `semanticText` is given. */
  hybridSearch(text: string, field: string, o: HybridOptions = {}): Promise<SearchResult<T>> {
    checkKeys("hybridSearch", o, HYBRID_KEYS);
    if (typeof text !== "string" || !text) throw new KoshaConfigError("hybrid search needs the lexical text");
    if (o.vector !== undefined && o.semanticText !== undefined) {
      throw new KoshaConfigError("hybridSearch accepts at most one of vector and semanticText");
    }
    const body = searchBody(text, {
      limit: o.limit ?? 10,
      ...(o.filter ? { filter: o.filter } : {}),
      ...(o.select ? { select: o.select } : {}),
      ...(o.rerank ? { rerank: o.rerank } : {}),
      ...(o.consistency ? { consistency: o.consistency } : {}),
    }) as Record<string, unknown>;
    const semanticText = o.vector === undefined ? (o.semanticText ?? text) : undefined;
    body.knn = knn(field, semanticText, o.vector, o.k ?? 50, undefined, o.filter);
    body.mode = "hybrid";
    if (o.rankConstant !== undefined) body.rank = { rrf: { rank_constant: intAtLeast("rankConstant", o.rankConstant, 1) } };
    return this.run(body as SearchRequest, o);
  }

  /** `exact: false` may stop at the server's cap; the result then says `exact: false` (a lower bound). */
  async count(filter?: Filter, o: { text?: string; exact?: boolean; consistency?: Consistency } & CallOptions = {}) {
    checkKeys("count", o, COUNT_KEYS);
    const body = searchBody(o.text ?? "", { limit: 0, ...(filter ? { filter } : {}), ...(o.consistency ? { consistency: o.consistency } : {}) }) as Record<string, unknown>;
    body.exact_total_hits = o.exact ?? true;
    const r = await this.run(body as SearchRequest, o);
    return { count: r.total, exact: r.totalExact, diagnostics: r.diagnostics };
  }

  aggregate(aggs: Record<string, Filter>, o: { filter?: Filter; text?: string; consistency?: Consistency } & CallOptions = {}): Promise<SearchResult<T>> {
    checkKeys("aggregate", o, AGGREGATE_KEYS);
    if (!isRecord(aggs) || Object.keys(aggs).length === 0) throw new KoshaConfigError("aggregate needs named aggregations");
    const body = searchBody(o.text ?? "", { limit: 0, ...(o.filter ? { filter: o.filter } : {}), ...(o.consistency ? { consistency: o.consistency } : {}) }) as Record<string, unknown>;
    body.aggs = aggs;
    return this.run(body as SearchRequest, o);
  }

  /** Every matching hit, page by page with a stable cursor (not a snapshot). */
  async *iterate(text = "", opts: Omit<SearchOptions, "offset" | "rerank" | "highlight" | "limit"> & { pageSize?: number } = {}): AsyncGenerator<SearchHit<T>> {
    const { pageSize = 500, ...rest } = opts;
    for (const bad of ["offset", "rerank", "highlight", "limit"]) {
      if ((rest as Record<string, unknown>)[bad] !== undefined) throw new KoshaConfigError(`iterate pages with a cursor; ${bad} is not supported (use search)`);
    }
    const body = this.withDefault(searchBody(text, { ...rest, limit: intAtLeast("pageSize", pageSize, 1) }));
    for await (const raw of searchAll(this.native, body, { pageSize, ...callOpts(rest) })) yield decodeHit<T>(raw as Hit);
  }

  /**
   * Independent searches with bounded client-side concurrency (not a
   * server batch). Outcomes are in input order; one failure does not fail
   * the others. `signal` cancels every query.
   */
  async searchMany(queries: (string | SearchQuery)[], opts: { concurrency?: number; signal?: AbortSignal } = {}): Promise<SearchOutcome<T>[]> {
    checkKeys("searchMany", opts, SEARCH_MANY_KEYS);
    const limit = intAtLeast("concurrency", opts.concurrency ?? 4, 1);
    if (limit > MAX_SEARCH_MANY_CONCURRENCY) throw new KoshaConfigError(`concurrency is at most ${MAX_SEARCH_MANY_CONCURRENCY}`);
    const prepared = queries.map((q) => {
      if (typeof q === "string") return { text: q, o: opts.signal ? ({ signal: opts.signal } as SearchOptions) : ({} as SearchOptions) };
      if (!isRecord(q)) throw new KoshaConfigError("searchMany queries must be strings or query objects");
      const { text = "", ...o } = q as SearchQuery;
      const mergedSignal = opts.signal && o.signal ? AbortSignal.any([opts.signal, o.signal]) : (o.signal ?? opts.signal);
      return { text, o: { ...o, ...(mergedSignal ? { signal: mergedSignal } : {}) } };
    });
    const bodies = prepared.map(({ text, o }) => searchBody(text, o));
    const out: SearchOutcome<T>[] = new Array(prepared.length);
    let next = 0;
    const worker = async () => {
      while (next < prepared.length) {
        const i = next++;
        try {
          out[i] = { index: i, ok: true, result: await this.run(bodies[i]!, prepared[i]!.o) };
        } catch (e) {
          if (!(e instanceof KoshaError)) throw e;
          out[i] = { index: i, ok: false, error: e };
        }
      }
    };
    await Promise.all(Array.from({ length: Math.min(limit, prepared.length) }, worker));
    return out;
  }

  stats(o?: CallOptions) {
    return this.native.stats(callOpts(o));
  }

  // Branches
  /** A copy-on-write branch; returns its handle. Sharded namespaces cannot be branched (the server's error is thrown). */
  async createBranch(name: string, o?: CallOptions): Promise<Namespace<T>> {
    if (typeof name !== "string" || !name.trim()) throw new KoshaConfigError("branch name is empty");
    await this.post("branch", { name }, o);
    const native = new (this.native.constructor as new (t: Transport, n: string) => NativeNamespace)(this.transport, name);
    return new Namespace<T>(this.transport, native, { types: this.types, ...(this.consistency ? { consistency: this.consistency } : {}) });
  }

  async listBranches(o?: CallOptions): Promise<NamespaceBranch[]> {
    const r = await this.transport.request<{ branches?: NamespaceBranch[] }>("GET", this.path("branches"), undefined, callOpts(o));
    return r?.branches ?? [];
  }

  /** Deletes this namespace, which must be a branch. */
  deleteBranch(o?: CallOptions): Promise<unknown> {
    return this.transport.request("DELETE", this.path("branch"), undefined, callOpts(o));
  }
}
