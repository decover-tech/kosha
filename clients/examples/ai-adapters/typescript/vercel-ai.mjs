// End-to-end TypeScript AI framework adapters example:
//   - Vercel AI SDK retrieval tools & agent-memory tools (@decover/kosha/ai)
//   - LangChain.js KoshaRetriever & KoshaVectorStore (@decover/kosha/ai/langchain)
//   - Mastra retrieval tools & KoshaMastraStore (@decover/kosha/ai/mastra)
//
// Runs directly against a live Kosha server without requiring an LLM API key:
//
//   export KOSHA_HOST=http://localhost:8080 KOSHA_API_KEY=sk-kosha-dev
//   node clients/examples/ai-adapters/typescript/vercel-ai.mjs
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { F, Kosha, NATURAL_LANGUAGE_SCHEMA } from "../../../typescript/dist/index.js";
import {
  KoshaAgentMemory,
  KoshaMastraStore,
  KoshaRetriever,
  KoshaVectorStore,
  createKoshaTools,
  createMastraKoshaTools,
  createMemoryTools,
} from "../../../typescript/dist/ai/index.js";

// Deterministic 8-d toy embedder so semantic + hybrid RRF run without external API keys.
function toyEmbed(text) {
  const lower = text.toLowerCase();
  const terms = ["kosha", "s3", "bm25", "vector", "hybrid", "vacation", "contract", "memory"];
  const vec = terms.map((t) => (lower.includes(t) ? 1.0 : 0.05));
  const norm = Math.hypot(...vec) || 1;
  return vec.map((x) => x / norm);
}

const embeddings = {
  embedDocuments: async (texts) => texts.map(toyEmbed),
  embedQuery: async (text) => toyEmbed(text),
};

const kosha = new Kosha();
const suffix = randomUUID().slice(0, 8);
const kbNs = kosha.namespace(`ai-adapters-ts-kb-${suffix}`, { types: { topic: "keyword", emb: "vector" } });
const memNs = kosha.namespace(`ai-adapters-ts-mem-${suffix}`);

try {
  // 1. Setup knowledge base with BM25 + 8-d vector field
  await kbNs.create({
    schema: {
      ...NATURAL_LANGUAGE_SCHEMA,
      fields: {
        text: { type: "text", stored: true, indexed: true },
        topic: { type: "keyword", stored: true, indexed: true },
        emb: { type: "vector", stored: true, indexed: true },
      },
    },
  });

  // 2. LangChain.js VectorStore + Retriever (lexical, semantic, hybrid RRF + diagnostics)
  const store = new KoshaVectorStore({ namespace: kbNs, vectorField: "emb", embeddings });
  await store.addTexts(
    [
      "Kosha stores immutable segments on S3 and runs BM25 lexical search.",
      "Vector kNN search and hybrid RRF combine lexical and semantic relevance.",
      "Company handbook: employees receive 20 vacation days per year.",
    ],
    [{ topic: "architecture" }, { topic: "search" }, { topic: "hr" }],
    { ids: ["arch-1", "search-1", "hr-1"] },
  );

  const semHits = await store.similaritySearch("vector hybrid relevance", 2);
  assert.ok(semHits.length > 0 && semHits[0].id === "search-1", JSON.stringify(semHits));
  assert.ok("kosha_diagnostics" in semHits[0].metadata);

  const filtered = await store.similaritySearch("kosha s3", 2, F.eq("topic", "architecture"));
  assert.deepEqual(filtered.map((d) => d.id), ["arch-1"]);

  const hybrid = await store.hybridSearch("BM25 vector hybrid", { limit: 2, rankConstant: 60 });
  assert.ok(hybrid.length > 0, JSON.stringify(hybrid));

  const bm25Retriever = new KoshaRetriever({ namespace: kbNs, mode: "bm25", operator: "or", k: 3 });
  const lexDocs = await bm25Retriever.invoke("how many vacation days?");
  assert.equal(lexDocs[0]?.id, "hr-1");

  // 3. Vercel AI SDK retrieval tools & agent-memory tools
  const tools = createKoshaTools(kbNs, { vectorField: "emb", operator: "or" });
  const toolRes = await tools.koshaSearch.execute({ query: "S3 immutable segments", limit: 2 });
  assert.equal(toolRes.hits[0]?.id, "arch-1");
  const hybridToolRes = await tools.koshaHybridSearch.execute({
    query: "hybrid vector",
    vector: toyEmbed("hybrid vector"),
    limit: 2,
  });
  assert.ok(hybridToolRes.hits.length > 0);

  const memory = new KoshaAgentMemory(memNs);
  await memory.setup();
  const memTools = createMemoryTools(memory, "alice");
  const { id: memId } = await memTools.remember.execute({ text: "I prefer TypeScript and dark mode", kind: "preference" });
  const recalled = await memTools.recall.execute({ question: "what editor mode do I prefer?" });
  assert.equal(recalled[0]?.id, memId);
  assert.equal((await memTools.forget.execute({ id: memId })).forgotten, true);

  // 4. Mastra tools + store
  const mastraTools = createMastraKoshaTools(kbNs, { vectorField: "emb" });
  const mastraRes = await mastraTools.koshaSearch.execute({ context: { query: "vacation", limit: 2 } });
  assert.equal(mastraRes.hits[0]?.id, "hr-1");

  const mastraStore = new KoshaMastraStore({ namespace: kbNs, vectorField: "emb" });
  const mastraHits = await mastraStore.query({ queryVector: toyEmbed("vector hybrid"), topK: 2 });
  assert.equal(mastraHits[0]?.id, "search-1");

  console.log("ai-adapters (typescript): ok");
} finally {
  await kbNs.drop().catch(() => {});
  await memNs.drop().catch(() => {});
}
