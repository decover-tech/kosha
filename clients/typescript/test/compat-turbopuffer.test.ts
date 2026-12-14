import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { describe, expect, it } from "vitest";
import {
  TurbopufferClient,
  UnsupportedError,
  columnsToRows,
  condition,
  document,
  filterClause,
  primitive,
  queryResponse,
  searchBody,
  writeRequests,
  type TurbopufferQueryRequest,
  type TurbopufferQueryResponse,
  type TurbopufferSchema,
  type TurbopufferWriteRequest,
} from "../src/compat/turbopuffer.js";
import { fakeServer, json } from "./fake-server.js";

const FIXTURES_DIR = resolve(import.meta.dirname, "../../../scripts/turbopuffer_replay/fixtures");

describe("compat/turbopuffer", () => {
  it("maps filters and fails fast on unsupported operators", () => {
    const f = [
      "And",
      [
        ["tier", "Eq", "gold"],
        ["Not", ["price", "Gte", 10]],
        ["body", "ContainsAnyToken", "Jade onyx"],
        [
          "Or",
          [
            ["category", "In", ["a", "b"]],
            ["body", "ContainsTokenSequence", ["new", "york"]],
          ],
        ],
        ["status", "NotEq", "deleted"],
        ["tag", "NotIn", ["spam"]],
        ["body", "ContainsAllTokens", ["alpha", "beta"]],
      ],
    ];
    const out = filterClause(f) as { bool: { must: unknown[] } };
    expect(out.bool.must[0]).toEqual({ term: { tier: "gold" } });
    expect(out.bool.must[1]).toEqual({ bool: { must_not: [{ range: { price: { gte: "10" } } }] } });
    expect(out.bool.must[2]).toEqual({
      contains_tokens: { field: "body", tokens: ["jade", "onyx"], mode: "any" },
    });
    expect(out.bool.must[4]).toEqual({ bool: { must_not: [{ term: { status: "deleted" } }] } });
    expect(out.bool.must[5]).toEqual({ bool: { must_not: [{ terms: { tag: ["spam"] } }] } });
    expect(out.bool.must[6]).toEqual({
      contains_tokens: { field: "body", tokens: ["alpha", "beta"], mode: "all" },
    });

    expect(() => filterClause(["title", "Glob", "*.txt"])).toThrow(UnsupportedError);
    expect(() => filterClause(["bad"])).toThrow(UnsupportedError);
  });

  it("transposes upsert_columns and patch_columns and builds ordered write requests", () => {
    const cols = {
      id: [1, 2],
      title: ["first", "second"],
      price: [10, 20],
      vector: [
        [0.1, 0.2],
        [0.3, 0.4],
      ],
    };
    expect(columnsToRows(cols)).toEqual([
      { id: 1, title: "first", price: 10, vector: [0.1, 0.2] },
      { id: 2, title: "second", price: 20, vector: [0.3, 0.4] },
    ]);

    const schema: TurbopufferSchema = { title: "Text", price: "Integer", vector: "Vector" };
    const reqs = writeRequests(
      {
        upsert_columns: cols,
        upsert_condition: ["id", "Eq", null],
        patch_columns: { id: [1], price: [15] },
        patch_condition: ["price", "Lt", ["$ref_new", "price"]],
        deletes: [99],
        delete_by_filter: ["price", "Gt", 100],
      },
      schema,
    );
    expect(reqs.map(([s]) => s)).toEqual(["documents", "replace", "delete", "delete"]);
    expect((reqs[0]![1].documents as unknown[]).length).toBe(2);
    expect(reqs[0]![1].condition).toEqual({ not_exists: true });
    expect(reqs[1]![1].condition).toEqual({ field: "price", op: "lt", ref: "new" });
    expect(reqs[2]![1]).toEqual({ filter: { terms: { id: ["99"] } } });
    expect(reqs[3]![1]).toEqual({ filter: { range: { price: { gt: "100" } } } });

    expect(() => columnsToRows({ id: [1, 2], title: ["only-one"] })).toThrow(UnsupportedError);
    expect(() => columnsToRows({ title: ["missing-id"] })).toThrow(UnsupportedError);
  });

  it("projects include_attributes and include_vectors on query responses", () => {
    const koshaResp = {
      results: [
        {
          doc_id: "doc-1",
          score: 2.5,
          fields: [
            { name: "id", field_type: "Keyword", value: "doc-1" },
            { name: "title", field_type: "Text", value: "hello world" },
            { name: "price", field_type: "Integer", value: "42" },
            { name: "vector", field_type: "Vector", value: "[0.5,0.25]" },
          ],
        },
      ],
      total_hits: 1,
    };

    expect(queryResponse({ rank_by: ["title", "BM25", "hello"] }, koshaResp)).toEqual({
      rows: [{ id: "doc-1", $score: 2.5 }],
    });
    expect(
      queryResponse({ rank_by: ["title", "BM25", "hello"], include_attributes: true }, koshaResp),
    ).toEqual({
      rows: [{ id: "doc-1", $score: 2.5, title: "hello world", price: 42 }],
    });
    expect(
      queryResponse({ rank_by: ["title", "BM25", "hello"], include_attributes: ["price"] }, koshaResp),
    ).toEqual({
      rows: [{ id: "doc-1", $score: 2.5, price: 42 }],
    });
    expect(
      queryResponse({ rank_by: ["vector", "ANN", [0.5, 0.25]], include_vectors: true }, koshaResp),
    ).toEqual({
      rows: [{ id: "doc-1", $score: 2.5, vector: [0.5, 0.25] }],
    });
  });

  it("fails fast on unmapped constructs", () => {
    expect(() =>
      searchBody({ rank_by: ["title", "BM25", "x"], consistency: { level: "strong" } }),
    ).toThrow(UnsupportedError);
    expect(() => searchBody({ aggregate_by: { avg: ["Avg", "price"] } })).toThrow(UnsupportedError);
    expect(() => searchBody({ aggregate_by: { n: ["Count"] }, group_by: ["a", "b"] })).toThrow(
      UnsupportedError,
    );
    expect(() => searchBody({})).toThrow(UnsupportedError);
    expect(() => writeRequests({ copy_from_namespace: "other" })).toThrow(UnsupportedError);
    expect(() => writeRequests({ distance_metric: "euclidean_squared" })).toThrow(UnsupportedError);
    expect(() => condition(["version", "Gt", ["$ref_new", "version"]])).toThrow(UnsupportedError);
    expect(() => document({ id: "1", unknown: "v" }, { title: "Text" })).toThrow(UnsupportedError);
  });

  it("drives write, query, multiQuery, hintCacheWarm, and namespaces over HTTP", async () => {
    const srv = await fakeServer((req, res) => {
      if (req.method === "GET" && req.path === "/v1/namespaces") {
        return json(res, 200, { namespaces: [{ name: "prod-a" }, { name: "staging-b" }] });
      }
      if (req.path.endsWith("/documents") || req.path.endsWith("/replace")) {
        return json(res, 200, { indexed_count: req.body.documents.length });
      }
      if (req.path.endsWith("/delete")) {
        return json(res, 200, { deleted_count: 1 });
      }
      if (req.path.endsWith("/search")) {
        return json(res, 200, {
          results: [
            {
              doc_id: "1",
              score: 1.25,
              fields: [{ name: "title", field_type: "Text", value: "alpha" }],
            },
          ],
          total_hits: 1,
        });
      }
      if (req.path.endsWith("/msearch")) {
        return json(res, 200, {
          responses: [
            { status: 200, result: { results: [{ doc_id: "1", score: 1.0 }], total_hits: 1 } },
            { status: 200, result: { results: [], total_hits: 7 } },
          ],
        });
      }
      if (req.path.endsWith("/hint_cache_warm")) {
        return json(res, 200, { status: "accepted" });
      }
      return json(res, 200, {});
    });

    try {
      const client = new TurbopufferClient({ baseUrl: srv.url, apiKey: "test-key" });
      expect(await client.namespaces({ prefix: "prod-" })).toEqual({
        namespaces: [{ id: "prod-a" }],
      });

      const ns = client.namespace("prod-a", { title: "Text" });
      const w = await ns.write({
        upsert_columns: { id: ["1"], title: ["alpha"] },
        patch_rows: [{ id: "1", title: "alpha-2" }],
        deletes: ["2"],
      });
      expect(w.rows_affected).toBe(3);

      const q = await ns.query({
        rank_by: ["title", "BM25", "alpha"],
        top_k: 5,
        include_attributes: ["title"],
      });
      expect(q).toEqual({ rows: [{ id: "1", $score: 1.25, title: "alpha" }] });

      const mq = await ns.multiQuery([
        { rank_by: ["title", "BM25", "alpha"], top_k: 3 },
        { aggregate_by: { n: ["Count"] } },
      ]);
      expect(mq).toEqual({
        results: [{ rows: [{ id: "1", $score: 1.0 }] }, { aggregations: { n: 7 } }],
      });

      const warm = await ns.hintCacheWarm();
      expect(warm).toEqual({ status: "accepted" });
      expect(srv.requests.some((r) => r.method === "POST" && r.path === "/v1/namespaces/prod-a/hint_cache_warm")).toBe(
        true,
      );
    } finally {
      await srv.close();
    }
  });

  it("passes the existing scripts/turbopuffer_replay fixture suite", async () => {
    const schema = JSON.parse(readFileSync(resolve(FIXTURES_DIR, "schema.json"), "utf8")) as TurbopufferSchema;
    const records = readFileSync(resolve(FIXTURES_DIR, "recording.jsonl"), "utf8")
      .split("\n")
      .filter((l) => l.trim().length > 0)
      .map((l) => JSON.parse(l) as {
        kind: "write" | "query" | "multi_query";
        namespace: string;
        request: Record<string, unknown>;
        response?: Record<string, unknown>;
      });

    // Map each translated Kosha search body back to the fixture's recorded Turbopuffer response.
    const answerByBody = new Map<string, { query: TurbopufferQueryRequest; expected: TurbopufferQueryResponse }>();
    for (const rec of records) {
      if (rec.kind === "query") {
        const q = rec.request as TurbopufferQueryRequest;
        answerByBody.set(JSON.stringify(searchBody(q)), {
          query: q,
          expected: rec.response as TurbopufferQueryResponse,
        });
      } else if (rec.kind === "multi_query") {
        const qs = rec.request.queries as TurbopufferQueryRequest[];
        const rs = (rec.response?.results ?? []) as TurbopufferQueryResponse[];
        qs.forEach((q, i) => {
          answerByBody.set(JSON.stringify(searchBody(q)), {
            query: q,
            expected: rs[i]!,
          });
        });
      }
    }

    const toKoshaResp = (entry: { query: TurbopufferQueryRequest; expected: TurbopufferQueryResponse }) => {
      const { query, expected } = entry;
      if (expected.rows) {
        return {
          results: expected.rows.map((r) => ({ doc_id: r.id, score: r.$score ?? 0 })),
          total_hits: expected.rows.length,
        };
      }
      if (expected.aggregations) {
        const val = Object.values(expected.aggregations)[0] ?? 0;
        return { results: [], total_hits: val };
      }
      const name = Object.keys(query.aggregate_by ?? {})[0] ?? "n";
      const attr = query.group_by?.[0] ?? "";
      return {
        results: [],
        total_hits: 0,
        aggregations: {
          groups: {
            buckets: (expected.aggregation_groups ?? []).map((g) => ({
              key: g[attr],
              doc_count: g[name],
            })),
          },
        },
      };
    };

    const srv = await fakeServer((req, res) => {
      if (req.path.endsWith("/msearch")) {
        const queries = req.body.queries as Array<Record<string, unknown>>;
        return json(res, 200, {
          responses: queries.map((b) => {
            const entry = answerByBody.get(JSON.stringify(b));
            if (!entry) throw new Error(`unexpected msearch body: ${JSON.stringify(b)}`);
            return { status: 200, result: toKoshaResp(entry) };
          }),
        });
      }
      if (req.path.endsWith("/search")) {
        const entry = answerByBody.get(JSON.stringify(req.body));
        if (!entry) throw new Error(`unexpected search body: ${JSON.stringify(req.body)}`);
        return json(res, 200, toKoshaResp(entry));
      }
      if (req.path.endsWith("/documents") && req.body?.condition) {
        const ids = (req.body.documents as Array<{ id: string }>).map((d) => d.id);
        const match = records.find(
          (r) =>
            r.kind === "write" &&
            r.request.upsert_condition !== undefined &&
            JSON.stringify((r.request.upsert_rows as Array<{ id: unknown }>).map((x) => String(x.id))) ===
              JSON.stringify(ids),
        );
        const statuses = (match?.response?.statuses as string[] | undefined) ?? ids.map(() => "applied");
        return json(res, 200, {
          indexed_count: ids.length,
          results: statuses.map((status) => ({ status })),
        });
      }
      return json(res, 200, { indexed_count: req.body?.documents?.length ?? 0 });
    });

    try {
      const client = new TurbopufferClient({ baseUrl: srv.url, apiKey: "test-key" });
      const seenPrimitives = new Set<string>();

      for (const rec of records) {
        const ns = client.namespace(rec.namespace, schema);
        if (rec.kind === "write") {
          seenPrimitives.add("write");
          const out = await ns.write(rec.request as TurbopufferWriteRequest);
          const wantStatuses = rec.response?.statuses as string[] | undefined;
          if (wantStatuses) {
            expect(out.statuses).toEqual(wantStatuses);
          }
        } else if (rec.kind === "query") {
          const q = rec.request as TurbopufferQueryRequest;
          seenPrimitives.add(primitive(q));
          const got = await ns.query(q);
          const expected = rec.response as TurbopufferQueryResponse;
          if (expected.rows) {
            expect(got.rows?.map((r) => r.id)).toEqual(expected.rows.map((r) => r.id));
          } else if (expected.aggregations) {
            expect(got.aggregations).toEqual(expected.aggregations);
          } else if (expected.aggregation_groups) {
            expect(got.aggregation_groups).toEqual(expected.aggregation_groups);
          }
        } else if (rec.kind === "multi_query") {
          seenPrimitives.add("msearch");
          const qs = rec.request.queries as TurbopufferQueryRequest[];
          const expectedResults = (rec.response?.results ?? []) as TurbopufferQueryResponse[];
          const gotAll = await ns.multiQuery(qs);
          expect(gotAll.results.length).toBe(expectedResults.length);
          qs.forEach((q, i) => {
            seenPrimitives.add(primitive(q));
            const exp = expectedResults[i]!;
            const got = gotAll.results[i]!;
            if (exp.rows) {
              expect(got.rows?.map((r) => r.id)).toEqual(exp.rows.map((r) => r.id));
            } else if (exp.aggregations) {
              expect(got.aggregations).toEqual(exp.aggregations);
            } else if (exp.aggregation_groups) {
              expect(got.aggregation_groups).toEqual(exp.aggregation_groups);
            }
          });
        }
      }

      for (const p of [
        "bm25",
        "composite_rank",
        "token_filter",
        "filter_order",
        "knn",
        "count",
        "group_count",
        "msearch",
        "write",
      ]) {
        expect(seenPrimitives.has(p)).toBe(true);
      }
    } finally {
      await srv.close();
    }
  });
});
