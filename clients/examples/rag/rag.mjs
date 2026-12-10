// RAG in TypeScript using @decover/kosha/rag.
//
//   export KOSHA_HOST=... KOSHA_API_KEY=...
//   node clients/examples/rag/rag.mjs
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { Kosha, NATURAL_LANGUAGE_SCHEMA } from "../../typescript/dist/index.js";
import { indexChunks } from "../../typescript/dist/rag.js";

const kosha = new Kosha();
const docs = kosha.namespace(`rag-ts-${randomUUID().slice(0, 8)}`);

try {
  await docs.create({ schema: NATURAL_LANGUAGE_SCHEMA });
  const pages = [
    "Every employee gets 20 vacation days a year.\n\nUnused vacation days carry over to March.",
    "Sick leave is 10 days a year and needs no doctor's note for up to 3 days.",
  ];
  const initial = await indexChunks(docs, "handbook.pdf", { pages, maxChars: 60, overlap: 10 });
  assert.ok(initial.chunks >= 3 && initial.deleted === 0, JSON.stringify(initial));

  const res = await docs.search("how many vacation days do I get?", { limit: 3, highlight: ["text"] });
  assert.ok(res.hits.length > 0 && String(res.hits[0].document.text).includes("vacation"), JSON.stringify(res));
  assert.equal(res.hits[0].document.page, 1);

  // Re-ingest shorter handbook; old chunks are pruned automatically.
  const updated = await indexChunks(docs, "handbook.pdf", { pages: ["Vacation is now 25 days."] });
  assert.equal(updated.chunks, 1);
  assert.ok(updated.deleted >= 2);
  assert.equal((await docs.count()).count, 1);
  console.log("rag (typescript): ok");
} finally {
  await docs.drop().catch(() => {});
}
