// Thin LangChain.js-compatible retriever and vector store adapters layered
// strictly over @decover/kosha's public Namespace contract.
import { randomUUID } from "node:crypto";
import { KoshaConfigError } from "../errors.js";
import type { SearchDiagnostics, SearchHit, SearchResult } from "../documents.js";
import { F, type Filter } from "../filters.js";
import type { Consistency, Namespace, QueryOperator } from "../sdk.js";

/** Standard LangChain.js Document shape (`@langchain/core/documents`). */
export interface LangChainDocument<TMetadata extends Record<string, unknown> = Record<string, unknown>> {
  pageContent: string;
  metadata: TMetadata;
  id?: string;
}

/** Minimal LangChain.js Embeddings interface (`@langchain/core/embeddings`). */
export interface EmbeddingsLike {
  embedDocuments(texts: string[]): Promise<number[][]>;
  embedQuery(text: string): Promise<number[]>;
}

export type RetrievalMode = "bm25" | "semantic" | "hybrid";

export interface KoshaRetrieverOptions {
  namespace: Namespace;
  /** Retrieval strategy: lexical `"bm25"`, kNN `"semantic"`, or `"hybrid"` RRF (default `"bm25"`). */
  mode?: RetrievalMode;
  /** Stored document field mapped to `pageContent` (default `"text"`). */
  contentField?: string;
  /** Vector field name (required for `"semantic"` and `"hybrid"`). */
  vectorField?: string;
  /** Optional client-side embedder; omitted when Kosha embeds server-side. */
  embeddings?: EmbeddingsLike;
  /** Maximum results returned per query (default 5). */
  k?: number;
  /** Candidate pool for hybrid kNN leg (default 50). */
  hybridK?: number;
  /** RRF rank constant for hybrid search. */
  rankConstant?: number;
  /** Optional metadata filter applied to every retrieval. */
  filter?: Filter;
  /** Lexical operator (`"and"` or `"or"`). */
  operator?: QueryOperator;
  /** Optional read consistency override. */
  consistency?: Consistency;
  /** Optional stored fields projection. */
  select?: string[];
  /** Attach `kosha_diagnostics` to each returned Document's metadata (default true). */
  includeDiagnostics?: boolean;
}

function hitToDocument(
  hit: SearchHit,
  contentField: string,
  diagnostics: SearchDiagnostics,
  includeDiagnostics: boolean,
): LangChainDocument {
  const { [contentField]: rawContent, ...rest } = hit.document;
  const pageContent = typeof rawContent === "string" ? rawContent : rawContent === undefined ? "" : String(rawContent);
  const metadata: Record<string, unknown> = {
    ...rest,
    id: hit.id,
    ...(hit.score !== undefined ? { score: hit.score } : {}),
    ...(hit.highlight ? { highlight: hit.highlight } : {}),
    ...(hit.rankDetails ? { rank_details: hit.rankDetails } : {}),
    ...(hit.fusedScore !== undefined ? { fused_score: hit.fusedScore } : {}),
    ...(includeDiagnostics ? { kosha_diagnostics: diagnostics } : {}),
  };
  return { id: hit.id, pageContent, metadata };
}

/**
 * LangChain.js-compatible retriever backed by a Kosha `Namespace`.
 * Supports BM25 lexical search, vector kNN, hybrid RRF, metadata filters,
 * and full server diagnostics passthrough (`lastDiagnostics` and document metadata).
 */
export class KoshaRetriever {
  readonly namespace: Namespace;
  readonly mode: RetrievalMode;
  readonly contentField: string;
  readonly vectorField: string | undefined;
  readonly embeddings: EmbeddingsLike | undefined;
  readonly k: number;
  readonly hybridK: number;
  readonly rankConstant: number | undefined;
  readonly filter: Filter | undefined;
  readonly operator: QueryOperator | undefined;
  readonly consistency: Consistency | undefined;
  readonly select: string[] | undefined;
  readonly includeDiagnostics: boolean;
  lastDiagnostics: SearchDiagnostics = {};

  constructor(opts: KoshaRetrieverOptions) {
    this.namespace = opts.namespace;
    this.mode = opts.mode ?? "bm25";
    this.contentField = opts.contentField ?? "text";
    this.vectorField = opts.vectorField;
    this.embeddings = opts.embeddings;
    this.k = opts.k ?? 5;
    this.hybridK = opts.hybridK ?? 50;
    this.rankConstant = opts.rankConstant;
    this.filter = opts.filter;
    this.operator = opts.operator;
    this.consistency = opts.consistency;
    this.select = opts.select;
    this.includeDiagnostics = opts.includeDiagnostics ?? true;
    if ((this.mode === "semantic" || this.mode === "hybrid") && !this.vectorField) {
      throw new KoshaConfigError(`KoshaRetriever mode "${this.mode}" requires vectorField`);
    }
  }

  /** LangChain.js Runnable `invoke(query)` entrypoint. */
  invoke(query: string, opts?: { filter?: Filter; k?: number }): Promise<LangChainDocument[]> {
    return this.getRelevantDocuments(query, opts);
  }

  async getRelevantDocuments(query: string, opts?: { filter?: Filter; k?: number }): Promise<LangChainDocument[]> {
    const res = await this.searchRaw(query, opts);
    this.lastDiagnostics = res.diagnostics;
    return res.hits.map((h) => hitToDocument(h, this.contentField, res.diagnostics, this.includeDiagnostics));
  }

  private async searchRaw(query: string, opts?: { filter?: Filter; k?: number }): Promise<SearchResult> {
    const k = opts?.k ?? this.k;
    const filter = this.filter && opts?.filter ? F.allOf(this.filter, opts.filter) : (opts?.filter ?? this.filter);
    if (this.mode === "bm25") {
      return this.namespace.search(query, {
        limit: k,
        ...(filter ? { filter } : {}),
        ...(this.operator ? { operator: this.operator } : {}),
        ...(this.select ? { select: this.select } : {}),
        ...(this.consistency ? { consistency: this.consistency } : {}),
      });
    }
    const vector = this.embeddings ? await this.embeddings.embedQuery(query) : undefined;
    if (this.mode === "semantic") {
      return this.namespace.semanticSearch(this.vectorField!, {
        ...(vector ? { vector } : { text: query }),
        k,
        ...(filter ? { filter } : {}),
        ...(this.select ? { select: this.select } : {}),
        ...(this.consistency ? { consistency: this.consistency } : {}),
      });
    }
    return this.namespace.hybridSearch(query, this.vectorField!, {
      limit: k,
      k: this.hybridK,
      ...(vector ? { vector } : {}),
      ...(filter ? { filter } : {}),
      ...(this.rankConstant !== undefined ? { rankConstant: this.rankConstant } : {}),
      ...(this.select ? { select: this.select } : {}),
      ...(this.consistency ? { consistency: this.consistency } : {}),
    });
  }
}

export interface KoshaVectorStoreOptions {
  namespace: Namespace;
  /** Vector field name (default `"embedding"`). */
  vectorField?: string;
  /** Text content field name (default `"text"`). */
  contentField?: string;
  /** Optional client-side embedder; if omitted, Kosha embeds text server-side. */
  embeddings?: EmbeddingsLike;
  /** Optional read consistency override. */
  consistency?: Consistency;
  /** Attach `kosha_diagnostics` to returned document metadata (default true). */
  includeDiagnostics?: boolean;
}

/**
 * LangChain.js-compatible VectorStore backed by a Kosha `Namespace`.
 * Supports dense vector kNN, lexical BM25, hybrid RRF, metadata filters,
 * and diagnostics passthrough without duplicating any HTTP transport logic.
 */
export class KoshaVectorStore {
  readonly namespace: Namespace;
  readonly vectorField: string;
  readonly contentField: string;
  readonly embeddings: EmbeddingsLike | undefined;
  readonly consistency: Consistency | undefined;
  readonly includeDiagnostics: boolean;
  lastDiagnostics: SearchDiagnostics = {};

  constructor(opts: KoshaVectorStoreOptions) {
    this.namespace = opts.namespace;
    this.vectorField = opts.vectorField ?? "embedding";
    this.contentField = opts.contentField ?? "text";
    this.embeddings = opts.embeddings;
    this.consistency = opts.consistency;
    this.includeDiagnostics = opts.includeDiagnostics ?? true;
  }

  async addDocuments(documents: LangChainDocument[], opts?: { ids?: string[] }): Promise<string[]> {
    const texts = documents.map((d) => d.pageContent);
    const vectors = this.embeddings ? await this.embeddings.embedDocuments(texts) : undefined;
    const ids = documents.map((d, i) => opts?.ids?.[i] ?? d.id ?? randomUUID());
    const rows = documents.map((d, i) => ({
      ...d.metadata,
      id: ids[i]!,
      [this.contentField]: d.pageContent,
      [this.vectorField]: vectors ? vectors[i]! : d.pageContent,
    }));
    const ns = vectors ? this.namespace.withOptions({ types: { [this.vectorField]: "vector" } }) : this.namespace;
    await ns.upsert(rows);
    return ids;
  }

  addTexts(texts: string[], metadatas?: Record<string, unknown>[], opts?: { ids?: string[] }): Promise<string[]> {
    const docs: LangChainDocument[] = texts.map((text, i) => ({
      pageContent: text,
      metadata: metadatas?.[i] ?? {},
    }));
    return this.addDocuments(docs, opts);
  }

  async similaritySearchVectorWithScore(
    vector: number[],
    k = 5,
    filter?: Filter,
  ): Promise<[LangChainDocument, number][]> {
    const res = await this.namespace.semanticSearch(this.vectorField, {
      vector,
      k,
      ...(filter ? { filter } : {}),
      ...(this.consistency ? { consistency: this.consistency } : {}),
    });
    this.lastDiagnostics = res.diagnostics;
    return res.hits.map((h) => [
      hitToDocument(h, this.contentField, res.diagnostics, this.includeDiagnostics),
      h.score ?? 0,
    ]);
  }

  async similaritySearchWithScore(query: string, k = 5, filter?: Filter): Promise<[LangChainDocument, number][]> {
    if (this.embeddings) {
      const vec = await this.embeddings.embedQuery(query);
      return this.similaritySearchVectorWithScore(vec, k, filter);
    }
    const res = await this.namespace.semanticSearch(this.vectorField, {
      text: query,
      k,
      ...(filter ? { filter } : {}),
      ...(this.consistency ? { consistency: this.consistency } : {}),
    });
    this.lastDiagnostics = res.diagnostics;
    return res.hits.map((h) => [
      hitToDocument(h, this.contentField, res.diagnostics, this.includeDiagnostics),
      h.score ?? 0,
    ]);
  }

  async similaritySearch(query: string, k = 5, filter?: Filter): Promise<LangChainDocument[]> {
    return (await this.similaritySearchWithScore(query, k, filter)).map(([doc]) => doc);
  }

  async hybridSearch(
    query: string,
    opts: { k?: number; limit?: number; filter?: Filter; rankConstant?: number } = {},
  ): Promise<LangChainDocument[]> {
    const vector = this.embeddings ? await this.embeddings.embedQuery(query) : undefined;
    const res = await this.namespace.hybridSearch(query, this.vectorField, {
      limit: opts.limit ?? 5,
      k: opts.k ?? 50,
      ...(vector ? { vector } : {}),
      ...(opts.filter ? { filter: opts.filter } : {}),
      ...(opts.rankConstant !== undefined ? { rankConstant: opts.rankConstant } : {}),
      ...(this.consistency ? { consistency: this.consistency } : {}),
    });
    this.lastDiagnostics = res.diagnostics;
    return res.hits.map((h) => hitToDocument(h, this.contentField, res.diagnostics, this.includeDiagnostics));
  }

  async delete(params: { ids?: string[]; filter?: Filter }): Promise<number> {
    if (params.ids && params.ids.length > 0) {
      return (await this.namespace.delete(params.ids)).deleted;
    }
    if (params.filter) {
      return (await this.namespace.deleteWhere(params.filter)).deleted;
    }
    throw new KoshaConfigError("delete requires either ids or filter");
  }

  asRetriever(opts: Omit<KoshaRetrieverOptions, "namespace" | "vectorField" | "contentField" | "embeddings"> = {}) {
    return new KoshaRetriever({
      namespace: this.namespace,
      vectorField: this.vectorField,
      contentField: this.contentField,
      ...(this.embeddings ? { embeddings: this.embeddings } : {}),
      ...(this.consistency ? { consistency: this.consistency } : {}),
      includeDiagnostics: this.includeDiagnostics,
      mode: opts.mode ?? "semantic",
      ...opts,
    });
  }
}
