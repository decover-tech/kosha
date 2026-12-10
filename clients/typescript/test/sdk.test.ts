import { readFileSync } from "node:fs";
import { afterEach, describe, expect, it } from "vitest";
import { F, Kosha, KoshaConfigError, NATURAL_LANGUAGE_SCHEMA, decodeSearch, encodeDocument, searchBody, type SearchResult } from "../src/index.js";
import { decodeFields, normalizeTypes } from "../src/documents.js";
import { errorBody, fakeServer, json, type FakeServer } from "./fake-server.js";

const fixtures = new URL("../../conformance/sdk/", import.meta.url);
const DOCS = JSON.parse(readFileSync(new URL("documents.json", fixtures), "utf8"));
const RESULTS = JSON.parse(readFileSync(new URL("results.json", fixtures), "utf8"));

const sorted = (fields: { name: string; field_type: string; value: string }[]) =>
  fields.map((f) => [f.name, f.field_type, f.value]).sort((a, b) => (a.join("\u0000") < b.join("\u0000") ? -1 : 1));
const camel = (s: string) => s.replace(/_([a-z])/g, (_m, c: string) => c.toUpperCase());
function toTs(result: any): SearchResult {
  return {
    hits: result.hits.map((h: any) => Object.fromEntries(Object.entries(h).map(([k, v]) => [camel(k), v]))),
    total: result.total,
    totalExact: result.total_exact,
    ...(result.aggregations ? { aggregations: result.aggregations } : {}),
    diagnostics: Object.fromEntries(Object.entries(result.diagnostics).map(([k, v]) => [camel(k), v])),
  } as SearchResult;
}

describe("shared fixtures", () => {
  for (const c of DOCS.encode) {
    it(`encode: ${c.name}`, () => {
      const wire = encodeDocument(c.document, normalizeTypes(c.types), c.partial ?? false);
      expect(wire.id).toBe(String(c.document.id));
      expect(sorted(wire.fields)).toEqual([...c.fields].sort((a: string[], b: string[]) => (a.join("\u0000") < b.join("\u0000") ? -1 : 1)));
    });
  }
  for (const c of DOCS.encode_errors) {
    it(`rejects: ${c.name}`, () => {
      expect(() => encodeDocument(c.document, normalizeTypes(c.types), c.partial ?? false)).toThrow(KoshaConfigError);
    });
  }
  for (const c of DOCS.decode) {
    it(`decode: ${c.name}`, () => {
      const fields = c.fields.map(([name, field_type, value]: string[]) => ({ name, field_type, value }));
      expect(decodeFields(c.doc_id, fields)).toEqual(c.document);
    });
  }
  for (const c of RESULTS.cases) {
    it(`result: ${c.name}`, () => expect(decodeSearch(c.wire)).toEqual(toTs(c.result)));
  }
  it("rejects values JSON cannot carry", () => {
    for (const bad of [() => 1, Symbol("x"), 10n, NaN]) expect(() => encodeDocument({ id: "x", bad })).toThrow(KoshaConfigError);
  });
});

let server: FakeServer | undefined;
afterEach(async () => {
  await server?.close();
  server = undefined;
});

function start(handler: (path: string, body: any) => unknown) {
  const calls: { method: string; path: string; body: any }[] = [];
  return fakeServer((req, res) => {
    calls.push({ method: req.method, path: req.path, body: req.body });
    const out = handler(req.path, req.body);
    if (out instanceof Error) return json(res, 409, errorBody("already_exists", false));
    json(res, 200, out ?? {});
  }).then((s) => {
    server = s;
    return { kosha: new Kosha({ baseUrl: s.url, apiKey: "k", retry: { maxAttempts: 1 } }), calls };
  });
}

describe("Kosha options", () => {
  it("validates options and handles", () => {
    expect(() => new Kosha({ baseUrl: "http://x", apiKey: "k", bogus: 1 } as any)).toThrow(/unknown option/);
    expect(() => new Kosha({ baseUrl: "localhost:8080", apiKey: "k" })).toThrow(KoshaConfigError);
    const ns = new Kosha({ baseUrl: "http://x", apiKey: "k" }).namespace("d", { types: { status: "keyword" } });
    expect(Object.isFrozen(ns)).toBe(true);
    expect(ns.withOptions({ types: { at: "date" } }).types).toEqual({ status: "Keyword", at: "Date" });
    expect(() => ns.search("x", { size: 3 } as any)).toThrow(/unsupported option/);
  });
});

describe("search options", () => {
  it("sends operator and highlight tags; rejects bad values", () => {
    expect(searchBody("what does the user prefer?", { operator: "or", highlight: ["body"], highlightTags: ["<mark>", "</mark>"] })).toEqual({
      query_text: "what does the user prefer?",
      max_results: 10,
      operator: "or",
      highlight: { fields: { body: {} }, pre_tags: ["<mark>"], post_tags: ["</mark>"] },
    });
    expect(searchBody("x", { operator: "and" }).operator).toBe("and");
    expect(searchBody("x")).not.toHaveProperty("operator");
    expect(() => searchBody("x", { operator: "any" as any })).toThrow(KoshaConfigError);
    expect(() => searchBody("x", { highlightTags: ["<b>", "</b>"] })).toThrow(KoshaConfigError);
    expect(NATURAL_LANGUAGE_SCHEMA).toEqual({ default_analyzer: ["standard", "stop", "stem"], default_operator: "or" });
  });

  it("whoami and listEmbeddingModels call their routes", async () => {
    const { kosha, calls } = await start((path) =>
      path === "/v1/whoami" ? { tenant: "acme", key: { masked: "sk-abc…wxyz" } } : { models: [{ model: "*", provider: "mock" }] },
    );
    expect((await kosha.whoami()).tenant).toBe("acme");
    expect((await kosha.listEmbeddingModels()).models?.[0]?.provider).toBe("mock");
    expect(calls.map((c) => `${c.method} ${c.path}`)).toEqual(["GET /v1/whoami", "GET /v1/embedding-models"]);
  });
});

describe("Namespace", () => {
  it("writes ordinary documents and returns ordinary hits", async () => {
    const wire = RESULTS.cases[0].wire;
    const { kosha, calls } = await start((path) => (path.endsWith("/search") ? wire : { indexed_count: 1 }));
    const ns = kosha.namespace("docs", { consistency: "eventual" });
    expect(await ns.upsert({ id: "1", title: "t", year: 2024 })).toEqual({ written: 1 });
    const r = await ns.search("indemnity", { filter: F.allOf(F.eq("status", "open"), F.range("year", { gte: 2020 })), select: ["title"], limit: 5, sort: "-year" });
    expect(r).toEqual(toTs(RESULTS.cases[0].result));
    expect(calls[1]!.body).toEqual({
      query_text: "indemnity",
      max_results: 5,
      filter: { bool: { must: [{ term: { status: "open" } }, { range: { year: { gte: "2020" } } }] } },
      source_includes: ["title"],
      sort: [{ year: { order: "desc" } }],
      consistency: "eventual",
    });
  });

  it("get, delete, count, branches and create", async () => {
    const { kosha, calls } = await start((path, body) => {
      if (path.endsWith("/search") && body.search_after) return { results: [{ doc_id: "a", fields: [{ name: "t", field_type: "Text", value: "x" }] }] };
      if (path.endsWith("/search")) return { results: [], total_hits: 10000, total_hits_relation: "gte" };
      if (path.endsWith("/delete")) return { deleted: 2 };
      if (path.endsWith("/branches")) return { branches: [{ name: "b" }] };
      if (path === "/v1/namespaces") return new Error("exists");
      return {};
    });
    const ns = kosha.namespace("d");
    expect(await ns.get("a")).toEqual({ id: "a", t: "x" });
    expect(await ns.get("b")).toBeUndefined();
    expect(await ns.delete(["1", 2])).toEqual({ deleted: 2 });
    expect(calls.at(-1)!.body).toEqual({ filter: { terms: { id: ["1", "2"] } } });
    expect(await ns.count(undefined, { exact: false })).toEqual({ count: 10000, exact: false, diagnostics: {} });
    const b = await ns.createBranch("b");
    expect(b.name).toBe("b");
    expect(await ns.listBranches()).toEqual([{ name: "b" }]);
    await b.deleteBranch();
    expect(calls.at(-1)).toMatchObject({ method: "DELETE", path: "/v1/namespaces/b/branch" });
    expect(await ns.create()).toEqual({ created: false });
    await expect(ns.create({ existOk: false })).rejects.toThrow();
  });

  it("semantic search needs explicit inputs", async () => {
    const { kosha, calls } = await start(() => ({ results: [] }));
    const ns = kosha.namespace("d");
    expect(() => ns.semanticSearch("emb", {})).toThrow(KoshaConfigError);
    await ns.semanticSearch("emb", { vector: [1, 2], k: 3 });
    expect(calls[0]!.body).toEqual({ query_text: "", max_results: 3, knn: { field: "emb", k: 3, vector: [1, 2] }, mode: "semantic" });
    await ns.hybridSearch("indemnity", "emb", { rankConstant: 60 });
    expect(calls[1]!.body).toMatchObject({ mode: "hybrid", knn: { query_text: "indemnity" }, rank: { rrf: { rank_constant: 60 } } });
  });

  it("searchMany keeps input order and isolates failures", async () => {
    const { kosha } = await start((_p, body) => (body.query_text === "boom" ? new Error("boom") : { results: [{ doc_id: body.query_text, fields: [] }] }));
    const out = await kosha.namespace("d").searchMany(["a", { text: "boom" }, "c"], { concurrency: 2 });
    expect(out.map((o) => [o.index, o.ok])).toEqual([[0, true], [1, false], [2, true]]);
    await expect(kosha.namespace("d").searchMany(["a"], { concurrency: 1000 })).rejects.toThrow(KoshaConfigError);
  });

  it("iterate pages; bulkUpsert batches ordinary documents", async () => {
    const pages = [[{ doc_id: "1", fields: [] }, { doc_id: "2", fields: [] }], [{ doc_id: "3", fields: [] }]];
    const { kosha, calls } = await start((path, body) => (path.endsWith("/search") ? { results: pages.shift() ?? [] } : { indexed_count: body.documents.length }));
    const ids: string[] = [];
    for await (const h of kosha.namespace("d").iterate("x", { pageSize: 2 })) ids.push(h.id);
    expect(ids).toEqual(["1", "2", "3"]);
    const r = await kosha.namespace("d").bulkUpsert([1, 2, 3, 4, 5].map((i) => ({ id: String(i), n: i })), { maxDocsPerBatch: 2, concurrency: 1 });
    expect([r.indexed, r.batches]).toEqual([5, 3]);
    expect(calls.at(-1)!.body.documents[0].fields.at(-1)).toEqual({ name: "id", field_type: "Keyword", value: "5" });
  });

  it("setShards before write succeeds and returns 400 when non-empty", async () => {
    let docs = 0;
    const calls: { method: string; path: string; body: any }[] = [];
    server = await fakeServer((req, res) => {
      calls.push({ method: req.method, path: req.path, body: req.body });
      if (req.path === "/v1/namespaces/big/shards") {
        if (docs > 0) return json(res, 400, errorBody("invalid_argument", false));
        return json(res, 200, { namespace: "big", shards: req.body.shards, changed: true });
      }
      if (req.path === "/v1/namespaces/big/documents") {
        docs += req.body.documents.length;
        return json(res, 200, { indexed_count: req.body.documents.length });
      }
      json(res, 404, errorBody("not_found", false));
    });
    const kosha = new Kosha({ baseUrl: server.url, apiKey: "k", retry: { maxAttempts: 1 } });
    expect(() => kosha.setShards("big", 0)).toThrow(KoshaConfigError);
    expect(() => kosha.setShards("big", 257)).toThrow(KoshaConfigError);
    expect(await kosha.setShards("big", 8)).toEqual({ namespace: "big", shards: 8, changed: true });
    await kosha.namespace("big").upsert({ id: "1", body: "hi" });
    await expect(kosha.namespace("big").setShards(4)).rejects.toMatchObject({ status: 400 });
    expect(calls[0]).toEqual({ method: "POST", path: "/v1/namespaces/big/shards", body: { shards: 8 } });
  });

  it("GA audit: validates options, invalid Dates, non-finite filters, hybridSearch and searchMany signal", async () => {
    expect(() => new Kosha({ baseUrl: "http://x", apiKey: "k", timeoutMs: 0 })).toThrow(KoshaConfigError);
    expect(() => new Kosha({ baseUrl: "http://x", apiKey: "k", retry: { maxAttempts: 0 } })).toThrow(KoshaConfigError);
    expect(() => new Kosha({ baseUrl: "http://x", apiKey: "k", retry: { bogus: 1 } as any })).toThrow(KoshaConfigError);
    expect(() => encodeDocument({ id: "1", at: new Date("not-a-date") })).toThrow(KoshaConfigError);
    expect(() => F.eq("n", Number.NaN)).toThrow(KoshaConfigError);
    expect(() => searchBody("x", { sort: "-" })).toThrow(KoshaConfigError);
    expect(() => searchBody("x", { highlight: [], highlightTags: ["<b>", "</b>"] })).toThrow(KoshaConfigError);

    const { kosha } = await start((path) => (path.endsWith("/search") ? { results: [] } : {}));
    expect(() => kosha.createNamespace("  ")).toThrow(KoshaConfigError);
    expect(() => kosha.deleteNamespace("")).toThrow(KoshaConfigError);
    const ns = kosha.namespace("d");
    expect(() => ns.withOptions({ bogus: 1 } as any)).toThrow(KoshaConfigError);
    await expect(ns.create({ exist_ok: true } as any)).rejects.toThrow(KoshaConfigError);
    await expect(ns.get("1", { bogus: 1 } as any)).rejects.toThrow(KoshaConfigError);
    expect(() => ns.semanticSearch("emb", { vector: [1, 2], bogus: 1 } as any)).toThrow(KoshaConfigError);
    expect(() => ns.hybridSearch("q", "emb", { vector: [1, 2], semanticText: "both" })).toThrow(KoshaConfigError);
    await expect(ns.count(undefined, { bogus: 1 } as any)).rejects.toThrow(KoshaConfigError);
    expect(() => ns.aggregate({ a: F.terms("tag") }, { bogus: 1 } as any)).toThrow(KoshaConfigError);
    await expect(ns.bulkUpsert([], { onError: "ignore" as any })).rejects.toThrow(KoshaConfigError);

    // AbortSignal propagates to string queries in searchMany
    const ac = new AbortController();
    ac.abort(new Error("cancelled"));
    await expect(ns.searchMany(["hello", "world"], { signal: ac.signal })).rejects.toThrow(/cancelled/);
    await ns.drop();
  });
});
