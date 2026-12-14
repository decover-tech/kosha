// Agent memory in TypeScript using @decover/kosha/ai (KoshaAgentMemory).
//
//   export KOSHA_HOST=... KOSHA_API_KEY=...
//   node clients/examples/agent-memory/memory.mjs
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { Kosha } from "../../typescript/dist/index.js";
import { KoshaAgentMemory } from "../../typescript/dist/ai/index.js";

const kosha = new Kosha();
const ns = kosha.namespace(`agent-memory-ts-${randomUUID().slice(0, 8)}`);
const memory = new KoshaAgentMemory(ns);

try {
  await memory.setup();
  const pref = await memory.remember("ravi", "I prefer dark mode in every editor", "preference");
  const pet = await memory.remember("ravi", "Miso the cat is scared of the vacuum cleaner", "fact");
  await memory.remember("asha", "I prefer light mode and large fonts", "preference");

  const themeHits = await memory.recall("ravi", "which editor theme does the user prefer?");
  assert.equal(themeHits[0]?.id, pref);
  assert.ok(themeHits.every((h) => h.user_id === "ravi"));

  const ashaHits = await memory.recall("asha", "cat vacuum");
  assert.equal(ashaHits.length, 0);

  const forgotten = await memory.forget("ravi", pet);
  assert.equal(forgotten, true);
  assert.equal(await memory.forget("asha", pref), false);
  console.log("agent-memory (typescript): ok");
} finally {
  await ns.drop().catch(() => {});
}
