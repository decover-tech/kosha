/**
 * Zero-downtime cutover helpers: dual-write & async shadow-read (#966).
 *
 * Lightweight primitives for moving production search traffic from a legacy
 * engine (Elasticsearch, OpenSearch, Turbopuffer, LanceDB, etc.) to Kosha:
 *
 * - `DualWriter`: runs primary writes synchronously and mirrors writes/deletes
 *   to the secondary engine (blocking or fire-and-forget), isolating secondary
 *   errors so shadow traffic never disrupts production writes.
 * - `ShadowReader`: returns the primary read response immediately while running
 *   sampled shadow reads asynchronously against Kosha, reporting top-k overlap
 *   and latency deltas via `onComparison` and live `stats()`.
 */

export type CutoverMode = "shadow" | "primary_kosha";

export interface DualWriteStats {
  primaryWrites: number;
  secondaryWrites: number;
  secondaryErrors: number;
  primaryDeletes: number;
  secondaryDeletes: number;
}

export interface DualWriterOptions<TDoc = Record<string, unknown>, TWriteRes = unknown, TDeleteRes = unknown> {
  primaryUpsert: (docs: readonly TDoc[]) => Promise<TWriteRes>;
  koshaUpsert: (docs: readonly TDoc[]) => Promise<TWriteRes>;
  primaryDelete?: (ids: readonly string[]) => Promise<TDeleteRes>;
  koshaDelete?: (ids: readonly string[]) => Promise<TDeleteRes>;
  mode?: CutoverMode;
  /** When true, secondary writes run in the background without adding latency to primary writes. */
  asyncSecondary?: boolean;
  onError?: (operation: "upsert" | "delete", error: unknown) => void;
}

export class DualWriter<TDoc = Record<string, unknown>, TWriteRes = unknown, TDeleteRes = unknown> {
  mode: CutoverMode;
  private readonly opts: DualWriterOptions<TDoc, TWriteRes, TDeleteRes>;
  private readonly pending = new Set<Promise<void>>();
  private readonly _stats: DualWriteStats = {
    primaryWrites: 0,
    secondaryWrites: 0,
    secondaryErrors: 0,
    primaryDeletes: 0,
    secondaryDeletes: 0,
  };

  constructor(opts: DualWriterOptions<TDoc, TWriteRes, TDeleteRes>) {
    this.opts = opts;
    this.mode = opts.mode ?? "shadow";
  }

  stats(): DualWriteStats {
    return { ...this._stats };
  }

  private runSecondary(op: "upsert" | "delete", fn: () => Promise<unknown>): Promise<void> {
    const task = (async () => {
      try {
        await fn();
        if (op === "delete") {
          this._stats.secondaryDeletes += 1;
        } else {
          this._stats.secondaryWrites += 1;
        }
      } catch (err) {
        this._stats.secondaryErrors += 1;
        this.opts.onError?.(op, err);
      }
    })();

    if (this.opts.asyncSecondary) {
      this.pending.add(task);
      void task.finally(() => this.pending.delete(task));
      return Promise.resolve();
    }
    return task;
  }

  async upsert(docs: readonly TDoc[]): Promise<TWriteRes> {
    const isShadow = this.mode === "shadow";
    const result = isShadow
      ? await this.opts.primaryUpsert(docs)
      : await this.opts.koshaUpsert(docs);
    this._stats.primaryWrites += 1;
    await this.runSecondary("upsert", () =>
      isShadow ? this.opts.koshaUpsert(docs) : this.opts.primaryUpsert(docs),
    );
    return result;
  }

  async delete(ids: readonly string[]): Promise<TDeleteRes> {
    const isShadow = this.mode === "shadow";
    if (isShadow) {
      if (!this.opts.primaryDelete) {
        throw new Error("primaryDelete callback is not configured");
      }
      const result = await this.opts.primaryDelete(ids);
      this._stats.primaryDeletes += 1;
      if (this.opts.koshaDelete) {
        const kd = this.opts.koshaDelete;
        await this.runSecondary("delete", () => kd(ids));
      }
      return result;
    }
    if (!this.opts.koshaDelete) {
      throw new Error("koshaDelete callback is not configured");
    }
    const result = await this.opts.koshaDelete(ids);
    this._stats.primaryDeletes += 1;
    if (this.opts.primaryDelete) {
      const pd = this.opts.primaryDelete;
      await this.runSecondary("delete", () => pd(ids));
    }
    return result;
  }

  /** Wait for all fire-and-forget secondary writes when `asyncSecondary: true`. */
  async flushPending(): Promise<void> {
    if (this.pending.size > 0) {
      await Promise.allSettled([...this.pending]);
    }
  }
}

export interface ShadowComparison {
  operation: string;
  primaryIds: string[];
  shadowIds: string[];
  topKOverlap: number;
  primaryLatencyMs: number;
  shadowLatencyMs: number;
  error?: unknown;
}

export interface ShadowStats {
  totalReads: number;
  shadowedReads: number;
  shadowErrors: number;
  comparisons: number;
  meanOverlap: number | null;
}

export interface ShadowReaderOptions<TArgs extends unknown[], TRes> {
  primaryRead: (...args: TArgs) => Promise<TRes>;
  koshaRead: (...args: TArgs) => Promise<unknown>;
  mode?: CutoverMode;
  /** Fraction of reads to shadow in [0, 1] (default: 1.0). */
  sampleRate?: number;
  /** Top-k cutoff for overlap calculation (default: 10). */
  topK?: number;
  idExtractor?: (result: unknown, k: number) => string[];
  onComparison?: (comparison: ShadowComparison) => void;
  onError?: (operation: string, error: unknown) => void;
  random?: () => number;
}

/** Extract top-k doc IDs from Kosha SDK, ES/OpenSearch, Turbopuffer, or raw array responses. */
export function extractHitIds(result: unknown, k = 10): string[] {
  if (!result || typeof result !== "object") {
    return [];
  }
  let items: unknown[] | undefined;
  if (Array.isArray(result)) {
    items = result;
  } else {
    const rec = result as Record<string, unknown>;
    if (Array.isArray(rec.hits)) {
      items = rec.hits;
    } else if (rec.hits && typeof rec.hits === "object" && Array.isArray((rec.hits as Record<string, unknown>).hits)) {
      items = (rec.hits as Record<string, unknown>).hits as unknown[];
    } else if (Array.isArray(rec.results)) {
      items = rec.results;
    } else if (Array.isArray(rec.rows)) {
      items = rec.rows;
    }
  }
  if (!items) return [];
  const out: string[] = [];
  for (const item of items.slice(0, k)) {
    if (typeof item === "string") {
      out.push(item);
    } else if (item && typeof item === "object") {
      const obj = item as Record<string, unknown>;
      const id = obj.id ?? obj._id ?? obj.doc_id;
      if (id !== undefined && id !== null) {
        out.push(String(id));
      }
    }
  }
  return out;
}

export function computeTopKOverlap(primaryIds: readonly string[], shadowIds: readonly string[], k = 10): number {
  const p = primaryIds.slice(0, k);
  if (p.length === 0) {
    return shadowIds.length === 0 ? 1.0 : 0.0;
  }
  const pSet = new Set(p);
  let hits = 0;
  for (const id of shadowIds.slice(0, k)) {
    if (pSet.has(id)) hits += 1;
  }
  return Math.min(hits / p.length, 1.0);
}

export class ShadowReader<TArgs extends unknown[], TRes> {
  mode: CutoverMode;
  private readonly opts: ShadowReaderOptions<TArgs, TRes>;
  private readonly sampleRate: number;
  private readonly topK: number;
  private readonly idExtractor: (result: unknown, k: number) => string[];
  private readonly random: () => number;
  private readonly pending = new Set<Promise<void>>();
  private totalReads = 0;
  private shadowedReads = 0;
  private shadowErrors = 0;
  private comparisons = 0;
  private overlapSum = 0;

  constructor(opts: ShadowReaderOptions<TArgs, TRes>) {
    const sampleRate = opts.sampleRate ?? 1.0;
    if (sampleRate < 0 || sampleRate > 1 || Number.isNaN(sampleRate)) {
      throw new RangeError(`sampleRate must be in [0, 1], got ${sampleRate}`);
    }
    this.opts = opts;
    this.mode = opts.mode ?? "shadow";
    this.sampleRate = sampleRate;
    this.topK = opts.topK ?? 10;
    this.idExtractor = opts.idExtractor ?? extractHitIds;
    this.random = opts.random ?? Math.random;
  }

  stats(): ShadowStats {
    return {
      totalReads: this.totalReads,
      shadowedReads: this.shadowedReads,
      shadowErrors: this.shadowErrors,
      comparisons: this.comparisons,
      meanOverlap: this.comparisons === 0 ? null : this.overlapSum / this.comparisons,
    };
  }

  async read(operation: string, ...args: TArgs): Promise<TRes> {
    const isShadow = this.mode === "shadow";
    const t0 = performance.now();
    const primaryResult = (isShadow
      ? await this.opts.primaryRead(...args)
      : await this.opts.koshaRead(...args)) as TRes;
    const primaryLatencyMs = performance.now() - t0;

    this.totalReads += 1;
    const shouldShadow =
      this.sampleRate >= 1.0 || (this.sampleRate > 0.0 && this.random() < this.sampleRate);
    if (shouldShadow) {
      this.shadowedReads += 1;
      const primaryIds = this.idExtractor(primaryResult, this.topK);
      const task = (async () => {
        const st0 = performance.now();
        try {
          const shadowResult = isShadow
            ? await this.opts.koshaRead(...args)
            : await this.opts.primaryRead(...args);
          const shadowLatencyMs = performance.now() - st0;
          const shadowIds = this.idExtractor(shadowResult, this.topK);
          const topKOverlap = computeTopKOverlap(primaryIds, shadowIds, this.topK);
          this.overlapSum += topKOverlap;
          this.comparisons += 1;
          this.opts.onComparison?.({
            operation,
            primaryIds,
            shadowIds,
            topKOverlap,
            primaryLatencyMs,
            shadowLatencyMs,
          });
        } catch (err) {
          const shadowLatencyMs = performance.now() - st0;
          this.shadowErrors += 1;
          this.opts.onError?.(operation, err);
          this.opts.onComparison?.({
            operation,
            primaryIds,
            shadowIds: [],
            topKOverlap: 0,
            primaryLatencyMs,
            shadowLatencyMs,
            error: err,
          });
        }
      })();
      this.pending.add(task);
      void task.finally(() => this.pending.delete(task));
    }

    return primaryResult;
  }

  async flushPending(): Promise<void> {
    if (this.pending.size > 0) {
      await Promise.allSettled([...this.pending]);
    }
  }
}
