// Typed builders for native filters and aggregations. Each returns the
// plain native clause; filter values travel as strings on the wire.
import { KoshaConfigError, isRecord } from "./errors.js";

export type Filter = Record<string, unknown>;
type Scalar = string | number | boolean | Date;

function value(v: unknown): string {
  if (typeof v === "boolean") return v ? "true" : "false";
  if (typeof v === "number") {
    if (!Number.isFinite(v)) throw new KoshaConfigError(`filter value ${v} is not a finite number`);
    return String(v);
  }
  if (typeof v === "string") return v;
  if (v instanceof Date) {
    if (Number.isNaN(v.getTime())) throw new KoshaConfigError("filter value is an invalid Date");
    return v.toISOString();
  }
  throw new KoshaConfigError(`filter value ${JSON.stringify(v)} must be a string, number, boolean or Date`);
}

function field(name: unknown): string {
  if (typeof name !== "string" || !name) throw new KoshaConfigError("filter field must be a non-empty string");
  return name;
}

function clauses(cs: Filter[]): Filter[] {
  if (cs.length === 0) throw new KoshaConfigError("a boolean filter needs at least one clause");
  for (const c of cs) if (!isRecord(c) || Object.keys(c).length !== 1) throw new KoshaConfigError(`not a filter clause: ${JSON.stringify(c)}`);
  return cs;
}

function agg(kind: string, body: Record<string, unknown>, sub?: Record<string, Filter>): Filter {
  const out: Filter = { [kind]: body };
  if (sub && Object.keys(sub).length > 0) out.aggs = sub;
  return out;
}

export const F = {
  eq: (f: string, v: Scalar): Filter => ({ term: { [field(f)]: value(v) } }),
  anyOf: (f: string, vs: Scalar[]): Filter => {
    if (vs.length === 0) throw new KoshaConfigError("anyOf needs at least one value");
    return { terms: { [field(f)]: vs.map(value) } };
  },
  range: (f: string, b: { gt?: Scalar; gte?: Scalar; lt?: Scalar; lte?: Scalar }): Filter => {
    const bounds: Record<string, string> = {};
    for (const k of ["gt", "gte", "lt", "lte"] as const) if (b[k] !== undefined) bounds[k] = value(b[k]);
    if (Object.keys(bounds).length === 0) throw new KoshaConfigError("range needs at least one of gt, gte, lt, lte");
    return { range: { [field(f)]: bounds } };
  },
  prefix: (f: string, v: string): Filter => ({ prefix: { [field(f)]: value(v) } }),
  exists: (f: string): Filter => ({ exists: { field: field(f) } }),
  missing: (f: string): Filter => ({ bool: { must_not: [{ exists: { field: field(f) } }] } }),
  allOf: (...cs: Filter[]): Filter => ({ bool: { must: clauses(cs) } }),
  either: (...cs: Filter[]): Filter => ({ bool: { should: clauses(cs), minimum_should_match: 1 } }),
  not: (...cs: Filter[]): Filter => ({ bool: { must_not: clauses(cs) } }),
  geoDistance: (f: string, lat: number, lon: number, distance: string): Filter => ({ geo_distance: { distance, [field(f)]: { lat, lon } } }),

  terms: (f: string, size = 10, sub?: Record<string, Filter>): Filter => agg("terms", { field: field(f), size }, sub),
  histogram: (f: string, interval: number, sub?: Record<string, Filter>): Filter => agg("histogram", { field: field(f), interval }, sub),
  dateHistogram: (
    f: string,
    o: { fixedInterval?: string; calendarInterval?: string; timeZone?: string },
    sub?: Record<string, Filter>,
  ): Filter => {
    if ((o.fixedInterval === undefined) === (o.calendarInterval === undefined)) {
      throw new KoshaConfigError("dateHistogram needs exactly one of fixedInterval and calendarInterval");
    }
    const body: Record<string, unknown> = { field: field(f) };
    if (o.fixedInterval !== undefined) body.fixed_interval = o.fixedInterval;
    if (o.calendarInterval !== undefined) body.calendar_interval = o.calendarInterval;
    if (o.timeZone !== undefined) body.time_zone = o.timeZone;
    return agg("date_histogram", body, sub);
  },
  metric: (kind: "min" | "max" | "sum" | "avg" | "value_count" | "cardinality", f: string): Filter => {
    if (!["min", "max", "sum", "avg", "value_count", "cardinality"].includes(kind)) throw new KoshaConfigError(`unknown metric "${kind}"`);
    return { [kind]: { field: field(f) } };
  },
};

const VALUE_CLAUSES = new Set(["term", "terms", "range", "prefix"]);

/** A hand-written filter with numbers/booleans in value clauses, as strings. */
export function normalizeFilter(clause: unknown): unknown {
  if (Array.isArray(clause)) return clause.map(normalizeFilter);
  if (!isRecord(clause)) return clause;
  const out: Record<string, unknown> = {};
  for (const [k, v] of Object.entries(clause)) {
    if (VALUE_CLAUSES.has(k) && isRecord(v)) {
      out[k] = Object.fromEntries(
        Object.entries(v).map(([f, x]) => {
          if (Array.isArray(x)) return [f, x.map(value)];
          if (isRecord(x)) return [f, Object.fromEntries(Object.entries(x).map(([b, y]) => [b, ["gt", "gte", "lt", "lte"].includes(b) ? value(y) : y]))];
          return [f, value(x)];
        }),
      );
    } else out[k] = normalizeFilter(v);
  }
  return out;
}
