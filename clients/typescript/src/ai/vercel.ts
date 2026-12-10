// Vercel AI SDK retrieval tools and agent-memory helpers layered strictly over
// @decover/kosha's public Namespace contract (no duplicated HTTP or wire logic).
import { randomUUID } from "node:crypto";
import { KoshaConfigError } from "../errors.js";
import type { SearchDiagnostics, SearchResult } from "../documents.js";
import { F, type Filter } from "../filters.js";
import { NATURAL_LANGUAGE_SCHEMA, type Consistency, type Namespace, type QueryOperator } from "../sdk.js";

/** JSON Schema object used for tool parameter descriptions. */
export type JsonSchema = Record<string, unknown>;

/**
 * Vercel AI SDK-compatible tool definition (`description`, `inputSchema` /
 * `parameters`, and async `execute`). Pass `wrapSchema: jsonSchema` (from the
 * `ai` package) to wrap the raw JSON Schema for Vercel AI SDK v4/v5 `generateText`
 * / `streamText`, or invoke `.execute(...)` directly in tests and custom loops.
 */
export interface KoshaAITool<TInput = Record<string, unknown>, TOutput = unknown> {
  readonly description: string;
  /** Vercel AI SDK v5 schema key (or wrapped schema via `wrapSchema`). */
  readonly inputSchema: unknown;
  /** Vercel AI SDK v4 schema key (alias of `inputSchema`). */
  readonly parameters: unknown;
  execute(input: TInput): Promise<TOutput>;
}

export interface KoshaToolsOptions {
  /** Default hit limit per search tool call (default: 5). */
  defaultLimit?: number;
  /** Maximum hit limit allowed per tool call (default: 25). */
  maxLimit?: number;
  /** Optional vector field name enabling semantic and hybrid search tools. */
  vectorField?: string;
  /** Default lexical query operator (`"or"` recommended for natural-language queries). */
  operator?: QueryOperator;
  /** Optional default metadata filter ANDed with any per-call filter. */
  baseFilter?: Filter;
  /** Optional stored fields projection. */
  select?: string[];
  /** Optional read consistency override. */
  consistency?: Consistency;
  /** Optional schema wrapper (e.g. `jsonSchema` from `"ai"`). */
  wrapSchema?: (schema: JsonSchema) => unknown;
}

export interface ToolSearchResult {
  hits: Array<{
    id: string;
    score: number | undefined;
    document: Record<string, unknown>;
    highlight?: Record<string, string[]>;
  }>;
  total: number;
  totalExact: boolean;
  diagnostics: SearchDiagnostics;
}

function clampLimit(requested: number | undefined, defaultLimit: number, maxLimit: number): number {
  const n = requested ?? defaultLimit;
  if (typeof n !== "number" || !Number.isInteger(n) || n < 1) {
    throw new KoshaConfigError(`limit must be a positive integer, got ${JSON.stringify(n)}`);
  }
  return Math.min(n, maxLimit);
}

function combineFilters(base: Filter | undefined, extra: Filter | undefined): Filter | undefined {
  if (base && extra) return F.allOf(base, extra);
  return extra ?? base;
}

function formatSearchResult(res: SearchResult): ToolSearchResult {
  return {
    hits: res.hits.map((h) => ({
      id: h.id,
      score: h.score,
      document: h.document,
      ...(h.highlight ? { highlight: h.highlight } : {}),
    })),
    total: res.total,
    totalExact: res.totalExact,
    diagnostics: res.diagnostics,
  };
}

function makeTool<TInput, TOutput>(
  description: string,
  rawSchema: JsonSchema,
  execute: (input: TInput) => Promise<TOutput>,
  wrapSchema?: (schema: JsonSchema) => unknown,
): KoshaAITool<TInput, TOutput> {
  const schema = wrapSchema ? wrapSchema(rawSchema) : rawSchema;
  return {
    description,
    inputSchema: schema,
    parameters: schema,
    execute,
  };
}

const SEARCH_SCHEMA: JsonSchema = {
  type: "object",
  properties: {
    query: { type: "string", description: "Natural-language or keyword search query." },
    limit: { type: "integer", minimum: 1, description: "Maximum number of hits to return." },
    filter: { type: "object", description: "Optional native Kosha filter clause." },
    highlight: {
      type: "array",
      items: { type: "string" },
      description: "Optional field names to highlight.",
    },
  },
  required: ["query"],
  additionalProperties: false,
};

const SEMANTIC_SCHEMA: JsonSchema = {
  type: "object",
  properties: {
    query: { type: "string", description: "Query text to embed server-side." },
    vector: {
      type: "array",
      items: { type: "number" },
      description: "Pre-computed query vector (mutually exclusive with query).",
    },
    k: { type: "integer", minimum: 1, description: "Number of nearest neighbours." },
    filter: { type: "object", description: "Optional native Kosha filter clause." },
  },
  additionalProperties: false,
};

const HYBRID_SCHEMA: JsonSchema = {
  type: "object",
  properties: {
    query: { type: "string", description: "Lexical and semantic query text." },
    vector: {
      type: "array",
      items: { type: "number" },
      description: "Optional pre-computed vector for the kNN leg.",
    },
    limit: { type: "integer", minimum: 1, description: "Maximum fused hits to return." },
    k: { type: "integer", minimum: 1, description: "kNN candidate pool size (default 50)." },
    filter: { type: "object", description: "Optional native Kosha filter clause." },
  },
  required: ["query"],
  additionalProperties: false,
};

/** Creates a Vercel AI SDK-compatible lexical BM25 retrieval tool over `namespace`. */
export function koshaSearchTool(namespace: Namespace, opts: KoshaToolsOptions = {}) {
  const defaultLimit = opts.defaultLimit ?? 5;
  const maxLimit = opts.maxLimit ?? 25;
  return makeTool<
    { query: string; limit?: number; filter?: Filter; highlight?: string[] },
    ToolSearchResult
  >(
    `Search documents in Kosha namespace "${namespace.name}" using BM25 lexical search.`,
    SEARCH_SCHEMA,
    async (input) => {
      const limit = clampLimit(input.limit, defaultLimit, maxLimit);
      const filter = combineFilters(opts.baseFilter, input.filter);
      const res = await namespace.search(input.query, {
        limit,
        ...(filter ? { filter } : {}),
        ...(opts.operator ? { operator: opts.operator } : {}),
        ...(opts.select ? { select: opts.select } : {}),
        ...(opts.consistency ? { consistency: opts.consistency } : {}),
        ...(input.highlight && input.highlight.length > 0 ? { highlight: input.highlight } : {}),
      });
      return formatSearchResult(res);
    },
    opts.wrapSchema,
  );
}

/** Creates a Vercel AI SDK-compatible vector kNN semantic retrieval tool over `namespace`. */
export function koshaSemanticSearchTool(
  namespace: Namespace,
  vectorField: string,
  opts: KoshaToolsOptions = {},
) {
  if (!vectorField) throw new KoshaConfigError("koshaSemanticSearchTool needs a non-empty vectorField");
  const defaultLimit = opts.defaultLimit ?? 5;
  const maxLimit = opts.maxLimit ?? 25;
  return makeTool<
    { query?: string; vector?: number[]; k?: number; filter?: Filter },
    ToolSearchResult
  >(
    `Search documents in Kosha namespace "${namespace.name}" by vector similarity on "${vectorField}".`,
    SEMANTIC_SCHEMA,
    async (input) => {
      const k = clampLimit(input.k, defaultLimit, maxLimit);
      const filter = combineFilters(opts.baseFilter, input.filter);
      const res = await namespace.semanticSearch(vectorField, {
        ...(input.query !== undefined ? { text: input.query } : {}),
        ...(input.vector !== undefined ? { vector: input.vector } : {}),
        k,
        ...(filter ? { filter } : {}),
        ...(opts.select ? { select: opts.select } : {}),
        ...(opts.consistency ? { consistency: opts.consistency } : {}),
      });
      return formatSearchResult(res);
    },
    opts.wrapSchema,
  );
}

/** Creates a Vercel AI SDK-compatible hybrid BM25 + kNN (RRF) retrieval tool over `namespace`. */
export function koshaHybridSearchTool(
  namespace: Namespace,
  vectorField: string,
  opts: KoshaToolsOptions = {},
) {
  if (!vectorField) throw new KoshaConfigError("koshaHybridSearchTool needs a non-empty vectorField");
  const defaultLimit = opts.defaultLimit ?? 5;
  const maxLimit = opts.maxLimit ?? 25;
  return makeTool<
    { query: string; vector?: number[]; limit?: number; k?: number; filter?: Filter },
    ToolSearchResult
  >(
    `Hybrid lexical + vector (RRF) search in Kosha namespace "${namespace.name}" using vector field "${vectorField}".`,
    HYBRID_SCHEMA,
    async (input) => {
      const limit = clampLimit(input.limit, defaultLimit, maxLimit);
      const filter = combineFilters(opts.baseFilter, input.filter);
      const res = await namespace.hybridSearch(input.query, vectorField, {
        limit,
        ...(input.k !== undefined ? { k: input.k } : {}),
        ...(input.vector !== undefined ? { vector: input.vector } : {}),
        ...(filter ? { filter } : {}),
        ...(opts.select ? { select: opts.select } : {}),
        ...(opts.consistency ? { consistency: opts.consistency } : {}),
      });
      return formatSearchResult(res);
    },
    opts.wrapSchema,
  );
}

/**
 * Bundles ready-to-use Vercel AI SDK retrieval tools for `namespace`.
 * Includes `koshaSearch` always, plus `koshaSemanticSearch` and `koshaHybridSearch`
 * when `opts.vectorField` is configured.
 */
export function createKoshaTools(namespace: Namespace, opts: KoshaToolsOptions = {}) {
  const tools: Record<string, KoshaAITool<any, ToolSearchResult>> = {
    koshaSearch: koshaSearchTool(namespace, opts),
  };
  if (opts.vectorField) {
    tools.koshaSemanticSearch = koshaSemanticSearchTool(namespace, opts.vectorField, opts);
    tools.koshaHybridSearch = koshaHybridSearchTool(namespace, opts.vectorField, opts);
  }
  return tools;
}

/** Namespace schema matching `clients/examples/agent-memory/memory.py`. */
export const AGENT_MEMORY_SCHEMA: Record<string, unknown> = Object.freeze({
  ...NATURAL_LANGUAGE_SCHEMA,
  fields: {
    user_id: { type: "keyword", stored: true, indexed: true },
    kind: { type: "keyword", stored: true, indexed: true },
    at: { type: "date", stored: true, indexed: true },
  },
});

export interface MemoryEntry {
  id: string;
  user_id: string;
  kind: string;
  text: string;
  at: string;
  score?: number;
  [key: string]: unknown;
}

/**
 * Per-user long-term agent memory backed by one Kosha namespace.
 * Mirrors `clients/examples/agent-memory/memory.py` with strong read visibility.
 */
export class KoshaAgentMemory {
  readonly namespace: Namespace;

  constructor(namespace: Namespace) {
    this.namespace = namespace.withOptions({
      types: { user_id: "keyword", kind: "keyword", at: "date" },
    });
  }

  /** Repeatable namespace setup with the natural-language preset schema. */
  setup(): Promise<{ created: boolean }> {
    return this.namespace.create({ schema: AGENT_MEMORY_SCHEMA, existOk: true });
  }

  /** Stores one durable memory for `userId` and returns its generated id. */
  async remember(
    userId: string,
    text: string,
    kind: "fact" | "preference" | "event" | (string & {}) = "fact",
    metadata?: Record<string, unknown>,
  ): Promise<string> {
    if (!userId) throw new KoshaConfigError("remember: userId must be non-empty");
    if (!text) throw new KoshaConfigError("remember: text must be non-empty");
    const id = randomUUID().replace(/-/g, "");
    const at = new Date().toISOString();
    await this.namespace.upsert([{ ...(metadata ?? {}), id, user_id: userId, kind, text, at }]);
    return id;
  }

  /** Searches `userId`'s memories with a natural-language question. */
  async recall(userId: string, question: string, limit = 5): Promise<MemoryEntry[]> {
    if (!userId) throw new KoshaConfigError("recall: userId must be non-empty");
    const res = await this.namespace.search(question, {
      filter: F.eq("user_id", userId),
      limit,
    });
    return res.hits.map((h) => ({
      ...(h.document as MemoryEntry),
      ...(h.score !== undefined ? { score: h.score } : {}),
    }));
  }

  /** Returns `userId`'s most recent memories first. */
  async recent(userId: string, limit = 10): Promise<MemoryEntry[]> {
    if (!userId) throw new KoshaConfigError("recent: userId must be non-empty");
    const res = await this.namespace.search("", {
      filter: F.eq("user_id", userId),
      sort: "-at",
      limit,
    });
    return res.hits.map((h) => h.document as MemoryEntry);
  }

  /** Deletes a single memory owned by `userId`. Returns true if removed. */
  async forget(userId: string, memoryId: string): Promise<boolean> {
    if (!userId || !memoryId) throw new KoshaConfigError("forget: userId and memoryId must be non-empty");
    const res = await this.namespace.deleteWhere(F.allOf(F.eq("id", memoryId), F.eq("user_id", userId)));
    return res.deleted > 0;
  }
}

/**
 * Builds Vercel AI SDK-compatible `remember`, `recall`, and `forget` tools
 * scoped to a single `userId` on `memory`.
 */
export function createMemoryTools(
  memory: KoshaAgentMemory,
  userId: string,
  opts: { wrapSchema?: (schema: JsonSchema) => unknown } = {},
) {
  if (!userId) throw new KoshaConfigError("createMemoryTools: userId must be non-empty");
  return {
    remember: makeTool<{ text: string; kind?: string }, { id: string }>(
      "Store one durable fact, preference, or event about the user.",
      {
        type: "object",
        properties: {
          text: { type: "string", description: "The fact or preference to remember." },
          kind: { type: "string", enum: ["fact", "preference", "event"] },
        },
        required: ["text"],
        additionalProperties: false,
      },
      async (input) => ({ id: await memory.remember(userId, input.text, input.kind ?? "fact") }),
      opts.wrapSchema,
    ),
    recall: makeTool<{ question: string; limit?: number }, MemoryEntry[]>(
      "Search the user's long-term memories using a natural-language question.",
      {
        type: "object",
        properties: {
          question: { type: "string", description: "Natural-language question to recall memories for." },
          limit: { type: "integer", minimum: 1 },
        },
        required: ["question"],
        additionalProperties: false,
      },
      async (input) => memory.recall(userId, input.question, input.limit ?? 5),
      opts.wrapSchema,
    ),
    forget: makeTool<{ id: string }, { forgotten: boolean }>(
      "Delete one memory by its id (obtained from recall).",
      {
        type: "object",
        properties: { id: { type: "string", description: "Memory id to delete." } },
        required: ["id"],
        additionalProperties: false,
      },
      async (input) => ({ forgotten: await memory.forget(userId, input.id) }),
      opts.wrapSchema,
    ),
  };
}
