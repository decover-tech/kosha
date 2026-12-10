import { describe, expect, it } from "vitest";
import {
  DualWriter,
  ShadowReader,
  computeTopKOverlap,
  extractHitIds,
  type ShadowComparison,
} from "../src/index.js";

describe("DualWriter", () => {
  it("writes to primary and mirrors to Kosha in shadow mode, then flips to primary_kosha", async () => {
    const primaryDocs: Array<Record<string, unknown>> = [];
    const koshaDocs: Array<Record<string, unknown>> = [];
    const deletedPrimary: string[] = [];
    const deletedKosha: string[] = [];

    const writer = new DualWriter({
      primaryUpsert: async (docs) => {
        primaryDocs.push(...docs);
        return "primary-ok";
      },
      koshaUpsert: async (docs) => {
        koshaDocs.push(...docs);
        return "kosha-ok";
      },
      primaryDelete: async (ids) => {
        deletedPrimary.push(...ids);
        return "primary-del";
      },
      koshaDelete: async (ids) => {
        deletedKosha.push(...ids);
        return "kosha-del";
      },
      mode: "shadow",
    });

    expect(await writer.upsert([{ id: "1" }])).toBe("primary-ok");
    expect(await writer.delete(["1"])).toBe("primary-del");
    expect(primaryDocs).toHaveLength(1);
    expect(koshaDocs).toHaveLength(1);
    expect(deletedPrimary).toEqual(["1"]);
    expect(deletedKosha).toEqual(["1"]);

    writer.mode = "primary_kosha";
    expect(await writer.upsert([{ id: "2" }])).toBe("kosha-ok");
    expect(writer.stats()).toEqual({
      primaryWrites: 2,
      secondaryWrites: 2,
      secondaryErrors: 0,
      primaryDeletes: 1,
      secondaryDeletes: 1,
    });
  });

  it("isolates async secondary errors without failing primary writes", async () => {
    const errors: string[] = [];
    const writer = new DualWriter({
      primaryUpsert: async (docs) => `ok:${docs.length}`,
      koshaUpsert: async () => {
        throw new Error("kosha down");
      },
      asyncSecondary: true,
      onError: (op) => errors.push(op),
    });

    const res = await writer.upsert([{ id: "1" }]);
    await writer.flushPending();
    expect(res).toBe("ok:1");
    expect(errors).toEqual(["upsert"]);
    expect(writer.stats().secondaryErrors).toBe(1);
  });
});

describe("ShadowReader", () => {
  it("runs async shadow reads, computes overlap, and isolates shadow errors", async () => {
    const comparisons: ShadowComparison[] = [];
    const errors: string[] = [];

    const reader = new ShadowReader<[string], { hits: { hits: Array<{ _id: string }> } }>({
      primaryRead: async () => ({
        hits: { hits: [{ _id: "d1" }, { _id: "d2" }, { _id: "d3" }] },
      }),
      koshaRead: async (q) => {
        if (q === "fail") throw new Error("shadow timeout");
        return { hits: [{ id: "d1" }, { id: "d3" }, { id: "d4" }] };
      },
      sampleRate: 1.0,
      topK: 3,
      onComparison: (c) => comparisons.push(c),
      onError: (op) => errors.push(op),
    });

    const r1 = await reader.read("bm25", "hello");
    expect(r1.hits.hits[0]?._id).toBe("d1");
    const r2 = await reader.read("bm25_err", "fail");
    expect(r2.hits.hits[0]?._id).toBe("d1");
    await reader.flushPending();

    const stats = reader.stats();
    expect(stats.totalReads).toBe(2);
    expect(stats.shadowedReads).toBe(2);
    expect(stats.shadowErrors).toBe(1);
    expect(stats.comparisons).toBe(1);
    expect(stats.meanOverlap).toBeCloseTo(2 / 3);
    expect(errors).toEqual(["bm25_err"]);
    expect(comparisons).toHaveLength(2);
  });

  it("extracts IDs across response formats and computes top-k overlap", () => {
    expect(extractHitIds({ hits: { hits: [{ _id: "1" }, { _id: "2" }] } })).toEqual(["1", "2"]);
    expect(extractHitIds({ hits: [{ id: "a" }, { id: "b" }] })).toEqual(["a", "b"]);
    expect(extractHitIds({ results: [{ doc_id: "x" }] })).toEqual(["x"]);
    expect(extractHitIds({ rows: [{ id: 42 }] })).toEqual(["42"]);
    expect(computeTopKOverlap(["a", "b"], ["b", "c"], 2)).toBeCloseTo(0.5);
    expect(computeTopKOverlap([], [], 5)).toBe(1.0);
  });
});
