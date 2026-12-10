// Thin Mastra-compatible retrieval tool and vector-store adapter layered
// strictly over @decover/kosha's public Namespace contract.
import { randomUUID } from "node:crypto";
import { KoshaConfigError } from "../errors.js";
import type { SearchDiagnostics } from "../documents.js";
import type { Filter } from "../filters.js";
import type { Consistency, Namespace } from "../sdk.js";
import { createKoshaTools, type JsonSchema, type KoshaToolsOptions, type ToolSearchResult } from "./vercel.js";

/** Mastra-compatible tool descriptor (`id`, `description`, `inputSchema`, `execute`). */
export interface MastraKoshaTool<TInput = Record<string, unknown>, TOutput = unknown> {
  readonly id: string;
  readonly description: string;
  readonly inputSchema: unknown;
  execute(ctx: { context: TInput } | TInput): Promise<TOutput>;
}

/**
 * Wraps Kosha's retrieval tools in Mastra's `{ id, description, inputSchema, execute({ context }) }`
 * convention while also accepting plain input objects for direct invocation.
 */
export function createMastraKoshaTools(
  namespace: Namespace,
  opts: KoshaToolsOptions & { wrapSchema?: (schema: JsonSchema) => unknown } = {},
): Record<string, MastraKoshaTool<any, ToolSearchResult>> {
  const base = createKoshaTools(namespace, opts);
  const out: Record<string, MastraKoshaTool<any, ToolSearchResult>> = {};
  for (const [id, tool] of Object.entries(base)) {
    out[id] = {
      id,
      description: tool.description,
      inputSchema: tool.inputSchema,
      execute: (arg: { context: Record<string, unknown> } | Record<string, unknown>) => {
        const input =
          typeof arg === "object" && arg !== null && "context" in arg && typeof arg.context === "object" && arg.context !== null
            ? (arg.context as Record<string, unknown>)
            : (arg as Record<string, unknown>);
        return tool.execute(input);
      },
    };
  }
  return out;
}

export interface MastraQueryResult {
  id: string;
  score: number;
  metadata: Record<string, unknown>;
  document?: string;
}

/**
 * Lightweight Mastra-style vector/hybrid store backed by a Kosha `Namespace`.
 */
export class KoshaMastraStore {
  readonly namespace: Namespace;
  readonly vectorField: string;
  readonly contentField: string;
  readonly consistency: Consistency | undefined;
  lastDiagnostics: SearchDiagnostics = {};

  constructor(opts: {
    namespace: Namespace;
    vectorField?: string;
    contentField?: string;
    consistency?: Consistency;
  }) {
    this.namespace = opts.namespace;
    this.vectorField = opts.vectorField ?? "embedding";
    this.contentField = opts.contentField ?? "text";
    this.consistency = opts.consistency;
  }

  async upsert(params: {
    vectors: number[][];
    metadata?: Record<string, unknown>[];
    ids?: string[];
  }): Promise<string[]> {
    if (!Array.isArray(params.vectors) || params.vectors.length === 0) {
      throw new KoshaConfigError("KoshaMastraStore.upsert requires a non-empty vectors array");
    }
    const ids = params.vectors.map((_, i) => params.ids?.[i] ?? randomUUID());
    const docs = params.vectors.map((vec, i) => ({
      ...(params.metadata?.[i] ?? {}),
      id: ids[i]!,
      [this.vectorField]: vec,
    }));
    await this.namespace.withOptions({ types: { [this.vectorField]: "vector" } }).upsert(docs);
    return ids;
  }

  async query(params: {
    queryVector?: number[];
    queryText?: string;
    topK?: number;
    filter?: Filter;
    mode?: "bm25" | "semantic" | "hybrid";
  }): Promise<MastraQueryResult[]> {
    const topK = params.topK ?? 10;
    const mode = params.mode ?? (params.queryVector && params.queryText ? "hybrid" : params.queryVector ? "semantic" : "bm25");
    const res =
      mode === "bm25"
        ? await this.namespace.search(params.queryText ?? "", {
            limit: topK,
            ...(params.filter ? { filter: params.filter } : {}),
            ...(this.consistency ? { consistency: this.consistency } : {}),
          })
        : mode === "semantic"
          ? await this.namespace.semanticSearch(this.vectorField, {
              ...(params.queryVector ? { vector: params.queryVector } : { text: params.queryText }),
              k: topK,
              ...(params.filter ? { filter: params.filter } : {}),
              ...(this.consistency ? { consistency: this.consistency } : {}),
            })
          : await this.namespace.hybridSearch(params.queryText ?? "", this.vectorField, {
              limit: topK,
              ...(params.queryVector ? { vector: params.queryVector } : {}),
              ...(params.filter ? { filter: params.filter } : {}),
              ...(this.consistency ? { consistency: this.consistency } : {}),
            });

    this.lastDiagnostics = res.diagnostics;
    return res.hits.map((h) => {
      const content = h.document[this.contentField];
      return {
        id: h.id,
        score: h.score ?? 0,
        metadata: { ...h.document, kosha_diagnostics: res.diagnostics },
        ...(typeof content === "string" ? { document: content } : {}),
      };
    });
  }

  async deleteVectors(params: { ids?: string[]; filter?: Filter }): Promise<number> {
    if (params.ids && params.ids.length > 0) return (await this.namespace.delete(params.ids)).deleted;
    if (params.filter) return (await this.namespace.deleteWhere(params.filter)).deleted;
    throw new KoshaConfigError("deleteVectors requires ids or filter");
  }
}
