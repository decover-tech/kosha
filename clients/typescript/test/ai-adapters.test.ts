import { afterEach, describe, expect, it } from "vitest";
import { F, Kosha, KoshaConfigError } from "../src/index.js";
import { chunkId, chunkText, chunksFor, indexChunks } from "../src/rag.js";
import {
  AGENT_MEMORY_SCHEMA,
  KoshaAgentMemory,
  KoshaMastraStore,
  KoshaRetriever,
  KoshaVectorStore,
  createKoshaTools,
  createMastraKoshaTools,
  createMemoryTools,
} from "../src/ai/index.js";
import { fakeServer, json, type FakeServer } from "./fake-server.js";

let server: FakeServer | undefined;
afterEach(async () => {
  await server?.close();
  server = undefined;
});

async function startMock(handler: (path: string, body: any) => unknown) {
  const calls: { method: string; path: string; body: any }[] = [];
  server = await fakeServer((req, res) => {
    calls.push({ method: req.method, path: req.path, body: req.body });
    json(res, 200, handler(req.path, req.body) ?? {});
  });
  return {
    kosha: new Kosha({ baseUrl: server.url, apiKey: "k", retry: { maxAttempts: 1 } }),
    calls,
  };
}

describe("TypeScript RAG helpers", () => {
  it("chunks paragraphs with overlap and deterministic IDs", () => {
    const paras = Array.from({ length: 6 }, (_, i) => `Paragraph ${i} ${"word ".repeat(30)}`);
    const chunks = chunkText(paras.join("\n\n"), { maxChars: 400, overlap: 60 });
    expect(chunks.length).toBeGreaterThan(1);
    expect(chunks.every((c) => c.length <= 400)).toBe(true);
    expect(() => chunkText("abc", { maxChars: 10, overlap: 10 })).toThrow(KoshaConfigError);

    const docs = chunksFor("handbook", { pages: ["vacation is 20 days", "sick leave is 10 days"], metadata: { team: "hr" } });
    expect(docs.map((d) => [d.page, d.chunk, d.id])).toEqual([
      [1, 0, chunkId("handbook", 0)],
      [2, 1, chunkId("handbook", 1)],
    ]);
    expect(docs[0]!.team).toBe("hr");
  });

  it("indexChunks upserts typed chunks and deletes stale chunks", async () => {
    const { kosha, calls } = await startMock((path) => (path.endsWith("/delete") ? { deleted: 2 } : { indexed_count: 1 }));
    const res = await indexChunks(kosha.namespace("rag"), "doc.md", { text: "short text" });
    expect(res).toEqual({ source: "doc.md", chunks: 1, deleted: 2 });
    expect(calls[0]!.path).toContain("/documents");
    expect(calls[1]!.path).toContain("/delete");
    expect(calls[1]!.body.filter).toEqual({
      bool: { must: [{ term: { source: "doc.md" } }, { range: { chunk: { gte: "1" } } }] },
    });
  });
});

describe("Vercel AI SDK tools & KoshaAgentMemory", () => {
  it("exposes BM25, semantic, and hybrid tools with diagnostics passthrough", async () => {
    const { kosha, calls } = await startMock(() => ({
      results: [
        {
          doc_id: "d1",
          score: 3.2,
          fields: [
            { name: "text", field_type: "Text", value: "Kosha is S3-native" },
            { name: "id", field_type: "Keyword", value: "d1" },
          ],
          highlight: { text: ["<b>Kosha</b> is S3-native"] },
        },
      ],
      total_hits: 1,
      total_hits_relation: "eq",
      knn_mode: "exact",
    }));

    const ns = kosha.namespace("docs");
    const wrappedSchemas: unknown[] = [];
    const tools = createKoshaTools(ns, {
      vectorField: "emb",
      operator: "or",
      baseFilter: F.eq("tenant", "acme"),
      wrapSchema: (s) => {
        wrappedSchemas.push(s);
        return { wrapped: s };
      },
    });

    expect(Object.keys(tools)).toEqual(["koshaSearch", "koshaSemanticSearch", "koshaHybridSearch"]);
    expect(wrappedSchemas).toHaveLength(3);

    const lex = await tools.koshaSearch!.execute({ query: "kosha", highlight: ["text"] });
    expect(lex.hits[0]!.id).toBe("d1");
    expect(lex.diagnostics.knnMode).toBe("exact");
    expect(calls[0]!.body).toMatchObject({ query_text: "kosha", operator: "or", max_results: 5 });

    await tools.koshaSemanticSearch!.execute({ vector: [1, 0, 0, 0], k: 3 });
    expect(calls[1]!.body).toMatchObject({ mode: "semantic", knn: { field: "emb", k: 3, vector: [1, 0, 0, 0] } });

    await tools.koshaHybridSearch!.execute({ query: "kosha", vector: [1, 0, 0, 0], limit: 4 });
    expect(calls[2]!.body).toMatchObject({ mode: "hybrid", query_text: "kosha", max_results: 4 });
  });

  it("KoshaAgentMemory and createMemoryTools scope every operation by user_id", async () => {
    const { kosha, calls } = await startMock((path) => {
      if (path.endsWith("/search")) {
        return {
          results: [
            {
              doc_id: "m1",
              score: 2.0,
              fields: [
                { name: "user_id", field_type: "Keyword", value: "ravi" },
                { name: "kind", field_type: "Keyword", value: "preference" },
                { name: "text", field_type: "Text", value: "I prefer dark mode" },
                { name: "at", field_type: "Date", value: "2026-12-09T00:00:00Z" },
              ],
            },
          ],
          total_hits: 1,
        };
      }
      if (path.endsWith("/delete")) return { deleted: 1 };
      return { indexed_count: 1 };
    });

    const mem = new KoshaAgentMemory(kosha.namespace("mem"));
    await mem.setup();
    expect(calls[0]!.body.schema).toEqual(AGENT_MEMORY_SCHEMA);

    const tools = createMemoryTools(mem, "ravi");
    const { id } = await tools.remember.execute({ text: "I prefer dark mode", kind: "preference" });
    expect(id).toBeTruthy();

    const recalled = await tools.recall.execute({ question: "what theme?" });
    expect(recalled[0]!.text).toBe("I prefer dark mode");
    expect(calls[2]!.body.filter).toEqual({ term: { user_id: "ravi" } });

    const { forgotten } = await tools.forget.execute({ id });
    expect(forgotten).toBe(true);
    expect(calls[3]!.body.filter).toEqual({ bool: { must: [{ term: { id } }, { term: { user_id: "ravi" } }] } });
  });
});

describe("LangChain.js and Mastra adapters", () => {
  it("KoshaRetriever & KoshaVectorStore support bm25, semantic, hybrid, filters, and diagnostics", async () => {
    const { kosha, calls } = await startMock((path) => {
      if (path.endsWith("/search")) {
        return {
          results: [
            {
              doc_id: "doc-1",
              score: 0.91,
              fields: [
                { name: "text", field_type: "Text", value: "Hybrid search combines BM25 and kNN" },
                { name: "category", field_type: "Keyword", value: "search" },
              ],
            },
          ],
          total_hits: 1,
          consistency_fallback: "none",
        };
      }
      if (path.endsWith("/delete")) return { deleted: 1 };
      return { indexed_count: 1 };
    });

    const ns = kosha.namespace("kb");
    const embeddings = {
      embedDocuments: async (texts: string[]) => texts.map(() => [0.1, 0.2, 0.3, 0.4]),
      embedQuery: async () => [0.1, 0.2, 0.3, 0.4],
    };

    const store = new KoshaVectorStore({ namespace: ns, vectorField: "emb", embeddings });
    const ids = await store.addTexts(["Hybrid search combines BM25 and kNN"], [{ category: "search" }], { ids: ["doc-1"] });
    expect(ids).toEqual(["doc-1"]);

    const sem = await store.similaritySearchWithScore("hybrid", 3, F.eq("category", "search"));
    expect(sem).toHaveLength(1);
    expect(sem[0]![0].pageContent).toBe("Hybrid search combines BM25 and kNN");
    expect(sem[0]![0].metadata.kosha_diagnostics).toEqual({ consistencyFallback: "none" });
    expect(store.lastDiagnostics).toEqual({ consistencyFallback: "none" });

    const hybrid = await store.hybridSearch("hybrid", { limit: 3, rankConstant: 60 });
    expect(hybrid[0]!.id).toBe("doc-1");
    expect(calls[2]!.body).toMatchObject({ mode: "hybrid", rank: { rrf: { rank_constant: 60 } } });

    const bm25Retriever = new KoshaRetriever({ namespace: ns, mode: "bm25", operator: "or" });
    const docs = await bm25Retriever.invoke("BM25 search");
    expect(docs[0]!.pageContent).toContain("BM25");

    expect(await store.delete({ ids: ["doc-1"] })).toBe(1);
  });

  it("Mastra tools and KoshaMastraStore delegate to Namespace", async () => {
    const { kosha, calls } = await startMock((path) => {
      if (path.endsWith("/search")) {
        return {
          results: [{ doc_id: "v1", score: 0.99, fields: [{ name: "text", field_type: "Text", value: "hello" }] }],
          total_hits: 1,
        };
      }
      return { indexed_count: 1 };
    });

    const ns = kosha.namespace("mastra");
    const tools = createMastraKoshaTools(ns, { vectorField: "emb" });
    const res = await tools.koshaSearch!.execute({ context: { query: "hello", limit: 2 } });
    expect(res.hits[0]!.id).toBe("v1");

    const store = new KoshaMastraStore({ namespace: ns, vectorField: "emb" });
    await store.upsert({ vectors: [[1, 0, 0, 0]], metadata: [{ text: "hello" }], ids: ["v1"] });
    const hits = await store.query({ queryVector: [1, 0, 0, 0], topK: 2 });
    expect(hits[0]!.id).toBe("v1");
    expect(hits[0]!.document).toBe("hello");
    expect(calls.at(-1)!.body.mode).toBe("semantic");
  });
});
