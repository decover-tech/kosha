// Kosha quickstart: write ordinary documents, then search them.
//
//   npm install @decover/kosha
//   export KOSHA_HOST=... KOSHA_API_KEY=...
//   node quickstart.mjs
import { randomUUID } from "node:crypto";
import assert from "node:assert/strict";
import { F, Kosha } from "@decover/kosha";

const kosha = new Kosha(); // reads KOSHA_HOST and KOSHA_API_KEY
const docs = kosha.namespace(`quickstart-${randomUUID().slice(0, 8)}`, { types: { status: "keyword" } });
await docs.create();
await docs.upsert([
  { id: "1", title: "breach of contract", status: "open", year: 2024 },
  { id: "2", title: "merger antitrust review", status: "closed", year: 2023 },
]);

const { hits } = await docs.search("breach", { filter: F.eq("status", "open"), limit: 5 });
for (const hit of hits) console.log(hit.id, hit.score?.toFixed(3), hit.document.title);
assert.deepEqual(hits.map((h) => h.id), ["1"]);
assert.equal((await docs.get("2"))?.year, 2023);
console.log("count:", (await docs.count()).count);
await kosha.deleteNamespace(docs.name);
