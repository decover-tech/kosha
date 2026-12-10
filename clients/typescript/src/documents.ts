// Ordinary documents <-> the /v1 wire (clients/SDK.md). The same mapping as
// the Python and Go SDKs; clients/conformance/sdk/*.json pins it.
import { KoshaConfigError, isRecord } from "./errors.js";
import type { Document as WireDocument, Field, FieldType, Hit, SearchResponse } from "./types.js";

/** An ordinary document: a string (or integer) `id` plus plain values. */
export type KoshaDocument = { id: string | number } & Record<string, unknown>;

/** Explicit field types for values the value alone does not decide. */
export type FieldTypeName = "text" | "keyword" | "integer" | "float" | "date" | "boolean" | "vector" | "geo_point";

const FIELD_TYPES: Record<FieldTypeName, FieldType> = {
  text: "Text",
  keyword: "Keyword",
  integer: "Integer",
  float: "Float",
  date: "Date",
  boolean: "Boolean",
  vector: "Vector",
  geo_point: "GeoPoint",
} as Record<FieldTypeName, FieldType>;

/** Below this length a numeric array is a keyword list, not an embedding. */
export const MIN_VECTOR_DIM = 8;

export function normalizeTypes(types: Record<string, string> | undefined): Record<string, FieldType> {
  const out: Record<string, FieldType> = {};
  for (const [name, kind] of Object.entries(types ?? {})) {
    const key = String(kind).toLowerCase().replace("-", "_") as FieldTypeName;
    const wire = FIELD_TYPES[key] ?? (Object.values(FIELD_TYPES).includes(kind as FieldType) ? (kind as FieldType) : undefined);
    if (!wire) throw new KoshaConfigError(`field "${name}": unknown type "${kind}" (one of ${Object.keys(FIELD_TYPES).join(", ")})`);
    out[name] = wire;
  }
  return out;
}

const isNumber = (v: unknown): v is number => typeof v === "number";

function numberText(name: string, v: number): string {
  if (!Number.isFinite(v)) throw new KoshaConfigError(`field "${name}": ${v} is not a finite number`);
  return String(v);
}

function dateText(name: string, d: Date): string {
  if (Number.isNaN(d.getTime())) throw new KoshaConfigError(`field "${name}": invalid Date`);
  return d.toISOString();
}

function vectorText(name: string, values: unknown[]): string {
  return `[${values.map((x) => numberText(name, x as number)).join(",")}]`;
}

function json(name: string, v: unknown): string {
  try {
    return JSON.stringify(v, (_k, x) => {
      if (typeof x === "number" && !Number.isFinite(x)) throw new Error(`${x} is not a finite number`);
      if (typeof x === "bigint" || typeof x === "function" || typeof x === "symbol") throw new Error(`unsupported value of type ${typeof x}`);
      return x;
    });
  } catch (e) {
    throw new KoshaConfigError(`field "${name}": ${(e as Error).message}`);
  }
}

export function documentId(doc: unknown): string {
  if (!isRecord(doc)) throw new KoshaConfigError("a document must be a plain object");
  const id = doc.id;
  if ((typeof id !== "string" && !(typeof id === "number" && Number.isInteger(id))) || id === "") {
    throw new KoshaConfigError(`every document needs a non-empty string or integer "id", got ${JSON.stringify(id)}`);
  }
  return String(id);
}

/** One ordinary value as a wire field, or KoshaConfigError. */
export function encodeValue(name: string, value: unknown, declared?: FieldType): Field {
  if (declared) return { name, field_type: declared, value: encodeDeclared(name, value, declared) };
  let kind: FieldType;
  let text: string;
  if (typeof value === "boolean") [kind, text] = ["Boolean", value ? "true" : "false"];
  else if (isNumber(value)) [kind, text] = ["Float", numberText(name, value)];
  else if (typeof value === "string") [kind, text] = ["Text", value];
  else if (value instanceof Date) [kind, text] = ["Date", dateText(name, value)];
  else if (Array.isArray(value)) {
    if (value.length >= MIN_VECTOR_DIM && value.every(isNumber)) [kind, text] = ["Vector", vectorText(name, value)];
    else [kind, text] = ["Keyword", json(name, value)];
  } else if (isRecord(value)) [kind, text] = ["Keyword", json(name, value)];
  else {
    throw new KoshaConfigError(
      `field "${name}": unsupported value of type ${typeof value}; use a string, number, boolean, Date, array or object, or declare the field's type`,
    );
  }
  return { name, field_type: kind, value: text };
}

function encodeDeclared(name: string, v: unknown, kind: FieldType): string {
  switch (kind) {
    case "Text":
      if (typeof v === "string") return v;
      break;
    case "Keyword":
      if (typeof v === "string") return v;
      if (Array.isArray(v) || isRecord(v)) return json(name, v);
      break;
    case "Integer":
      if (isNumber(v) && Number.isInteger(v)) return String(v);
      break;
    case "Float":
      if (isNumber(v)) return numberText(name, v);
      break;
    case "Boolean":
      if (typeof v === "boolean") return v ? "true" : "false";
      break;
    case "Date":
      if (v instanceof Date) return dateText(name, v);
      if (typeof v === "string" && v) return v;
      break;
    case "Vector":
      if (Array.isArray(v) && v.length > 0 && v.every(isNumber)) return vectorText(name, v);
      if (Array.isArray(v) && v.length > 0 && v.every((t) => Array.isArray(t) && t.length > 0 && t.every(isNumber))) {
        return `[${v.map((t) => vectorText(name, t as unknown[])).join(",")}]`;
      }
      break;
    case "GeoPoint":
      if (typeof v === "string" && v) return v;
      if (isRecord(v) && isNumber(v.lat) && isNumber(v.lon)) return json(name, { lat: v.lat, lon: v.lon });
      if (Array.isArray(v) && v.length === 2 && v.every(isNumber)) return json(name, v);
      break;
  }
  throw new KoshaConfigError(`field "${name}" is declared ${kind} but the value is ${JSON.stringify(v)}`);
}

/**
 * An ordinary document as a wire document. `undefined`/`null` values are
 * left out of a full write; a partial write (update) rejects them.
 */
export function encodeDocument(doc: unknown, types: Record<string, FieldType> = {}, partial = false): WireDocument {
  const id = documentId(doc);
  const fields: Field[] = [];
  for (const [name, value] of Object.entries(doc as Record<string, unknown>)) {
    if (name === "id") continue;
    if (!name) throw new KoshaConfigError("field names must be non-empty strings");
    if (value === null || value === undefined) {
      if (partial) throw new KoshaConfigError(`document "${id}": update() cannot remove field "${name}"; upsert the whole document instead`);
      continue;
    }
    fields.push(encodeValue(name, value, types[name]));
  }
  // The id is also a keyword field so filters, delete(ids) and get() can select it.
  fields.push({ name: "id", field_type: "Keyword", value: id });
  return { id, fields };
}

export function decodeValue(value: unknown, kind: string | undefined): unknown {
  if (typeof value !== "string") return value;
  switch (kind) {
    case "Integer":
    case "Float": {
      const n = Number(value);
      return value.trim() !== "" && Number.isFinite(n) ? n : value;
    }
    case "Boolean":
      return value === "true";
    case "Vector":
    case "Keyword":
    case "GeoPoint": {
      const t = value.trim();
      if (t.startsWith("[") || t.startsWith("{")) {
        try {
          return JSON.parse(t);
        } catch {
          return value;
        }
      }
      return value;
    }
    default:
      return value;
  }
}

export function decodeFields(id: string | undefined, fields: Field[] | undefined): Record<string, unknown> {
  const out: Record<string, unknown> = id === undefined ? {} : { id };
  for (const f of fields ?? []) {
    if (!f.name || (f.name === "id" && id !== undefined)) continue;
    out[f.name] = decodeValue(f.value, f.field_type);
  }
  return out;
}

export interface SearchHit<T = Record<string, unknown>> {
  id: string;
  score: number | undefined;
  /** The stored user data (with `id`); scores and metadata are never mixed in. */
  document: T;
  highlight?: Record<string, string[]>;
  rankDetails?: Record<string, unknown>;
  fusedScore?: number;
  rerankScore?: number;
  sort?: unknown[];
}

/** Correctness and degradation signals the server reported for this request. */
export interface SearchDiagnostics {
  consistencyFallback?: string;
  exhaustiveSearchCount?: number;
  knnDegradedSegments?: number;
  knnFilteredCandidates?: number;
  knnMode?: string;
  prefixExpansionsTruncated?: boolean;
  rerankDegraded?: boolean;
  rerankDegradedReason?: string;
  timings?: Record<string, unknown>;
}

export interface SearchResult<T = Record<string, unknown>> {
  hits: SearchHit<T>[];
  total: number;
  /** false: `total` is a lower bound (the server stopped counting at its cap). */
  totalExact: boolean;
  aggregations?: Record<string, unknown>;
  diagnostics: SearchDiagnostics;
}

const DIAGNOSTICS: [string, keyof SearchDiagnostics][] = [
  ["consistency_fallback", "consistencyFallback"],
  ["exhaustive_search_count", "exhaustiveSearchCount"],
  ["knn_degraded_segments", "knnDegradedSegments"],
  ["knn_filtered_candidates", "knnFilteredCandidates"],
  ["knn_mode", "knnMode"],
  ["prefix_expansions_truncated", "prefixExpansionsTruncated"],
  ["rerank_degraded", "rerankDegraded"],
  ["rerank_degraded_reason", "rerankDegradedReason"],
  ["timings", "timings"],
];

export function decodeHit<T = Record<string, unknown>>(raw: Hit): SearchHit<T> {
  const r = raw as Record<string, unknown>;
  const id = String(r.doc_id ?? "");
  const hit: SearchHit<T> = { id, score: r.score as number | undefined, document: decodeFields(id, raw.fields) as T };
  if (r.highlight != null) hit.highlight = r.highlight as Record<string, string[]>;
  if (r.rank_details != null) hit.rankDetails = r.rank_details as Record<string, unknown>;
  if (r.fused_score != null) hit.fusedScore = Number(r.fused_score);
  if (r.rerank_score != null) hit.rerankScore = Number(r.rerank_score);
  if (r.sort != null) hit.sort = r.sort as unknown[];
  return hit;
}

export function decodeSearch<T = Record<string, unknown>>(raw: SearchResponse): SearchResult<T> {
  const r = raw as Record<string, unknown>;
  const hits = (raw.results ?? []).map((h) => decodeHit<T>(h));
  const diagnostics: SearchDiagnostics = {};
  for (const [wire, key] of DIAGNOSTICS) {
    if (r[wire] != null) (diagnostics as Record<string, unknown>)[key] = key === "timings" ? r[wire] : r[wire];
  }
  const out: SearchResult<T> = {
    hits,
    total: r.total_hits == null ? hits.length : Number(r.total_hits),
    totalExact: r.total_hits_relation !== "gte",
    diagnostics,
  };
  if (r.aggregations != null) out.aggregations = r.aggregations as Record<string, unknown>;
  return out;
}
