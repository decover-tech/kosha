import { bulkIndex, type BulkOptions, type BulkResult } from "./bulk.js";
import { KoshaConfigError } from "./errors.js";
import { searchAll, type SearchAllOptions } from "./paginate.js";
import { Namespace, type NamespaceOptions } from "./sdk.js";
import type { RetryOptions } from "./retry.js";
import { Transport, type CallOptions } from "./transport.js";
import type {
  CreateNamespaceResponse,
  DeleteByQueryRequest,
  DeleteByQueryResponse,
  DeleteNamespaceResponse,
  Document,
  ExistsResponse,
  FlushResponse,
  GetSchemaResponse,
  Hit,
  IndexDocumentsResponse,
  ListEmbeddingModelsResponse,
  ListNamespacesResponse,
  NamespaceSchema,
  PutSchemaResponse,
  PutShardsResponse,
  ReplaceDocumentsResponse,
  SearchRequest,
  SearchResponse,
  StatsResponse,
  WhoAmIResponse,
} from "./types.js";

const KOSHA_OPTIONS = new Set(["apiKey", "baseUrl", "retry", "timeoutMs", "fetch", "headers"]);
const RETRY_OPTION_KEYS = new Set(["maxAttempts", "baseDelayMs", "maxDelayMs", "maxRetryAfterMs", "totalBudgetMs"]);

function validatePositiveNumber(name: string, v: unknown, integer = false): void {
  if (typeof v !== "number" || !Number.isFinite(v) || v <= 0 || (integer && !Number.isInteger(v))) {
    throw new KoshaConfigError(`${name} must be a positive ${integer ? "integer" : "number"}, got ${JSON.stringify(v)}`);
  }
}

function validateNamespaceName(name: unknown): string {
  if (typeof name !== "string" || !name.trim()) throw new KoshaConfigError("namespace name is empty");
  return name;
}

export interface KoshaOptions {
  /** Tenant API key; defaults to the KOSHA_API_KEY environment variable. */
  apiKey?: string;
  /** Server URL, e.g. https://kosha.example.com; defaults to KOSHA_HOST. */
  baseUrl?: string;
  /** Retry policy (clients/conformance/RETRY.md). */
  retry?: RetryOptions;
  /** Per-attempt timeout (default 30000 ms). */
  timeoutMs?: number;
  /** A fetch implementation, e.g. one with a proxy agent. */
  fetch?: typeof globalThis.fetch;
  /** Headers sent with every request. */
  headers?: Record<string, string>;
}

function env(name: string): string | undefined {
  const p = (globalThis as { process?: { env?: Record<string, string | undefined> } }).process;
  const v = p?.env?.[name];
  return v === undefined || v === "" ? undefined : v;
}

/**
 * A Kosha client for the /v1 API.
 *
 * ```ts
 * const kosha = new Kosha({ baseUrl: "https://kosha.example.com", apiKey });
 * const docs = kosha.namespace("docs");
 * await docs.upsert([{ id: "1", title: "Hello world" }]);
 * const { hits } = await docs.search("hello", { limit: 10 });
 * ```
 */
export class Kosha {
  private readonly transport: Transport;

  constructor(opts: KoshaOptions = {}) {
    const unknown = Object.keys(opts).filter((k) => !KOSHA_OPTIONS.has(k));
    if (unknown.length > 0) throw new KoshaConfigError(`unknown option(s) ${unknown.join(", ")}`);
    const apiKey = opts.apiKey ?? env("KOSHA_API_KEY");
    const baseUrl = opts.baseUrl ?? env("KOSHA_HOST");
    if (!apiKey) throw new KoshaConfigError("no API key: pass apiKey or set KOSHA_API_KEY");
    if (!baseUrl) throw new KoshaConfigError("no server URL: pass baseUrl or set KOSHA_HOST");
    if (!/^https?:\/\//.test(baseUrl)) throw new KoshaConfigError(`server URL must start with http:// or https://, got ${baseUrl}`);
    if (opts.timeoutMs !== undefined) validatePositiveNumber("timeoutMs", opts.timeoutMs);
    if (opts.retry !== undefined) {
      if (typeof opts.retry !== "object" || opts.retry === null || Array.isArray(opts.retry)) {
        throw new KoshaConfigError("retry must be an object");
      }
      const badRetry = Object.keys(opts.retry).filter((k) => !RETRY_OPTION_KEYS.has(k));
      if (badRetry.length > 0) throw new KoshaConfigError(`retry: unknown option(s) ${badRetry.join(", ")}`);
      if (opts.retry.maxAttempts !== undefined) validatePositiveNumber("retry.maxAttempts", opts.retry.maxAttempts, true);
      if (opts.retry.baseDelayMs !== undefined) validatePositiveNumber("retry.baseDelayMs", opts.retry.baseDelayMs);
      if (opts.retry.maxDelayMs !== undefined) validatePositiveNumber("retry.maxDelayMs", opts.retry.maxDelayMs);
      if (opts.retry.maxRetryAfterMs !== undefined) validatePositiveNumber("retry.maxRetryAfterMs", opts.retry.maxRetryAfterMs);
      if (opts.retry.totalBudgetMs !== undefined) validatePositiveNumber("retry.totalBudgetMs", opts.retry.totalBudgetMs);
    }
    this.transport = new Transport({
      baseUrl,
      apiKey,
      ...(opts.retry ? { retry: opts.retry } : {}),
      ...(opts.timeoutMs !== undefined ? { timeoutMs: opts.timeoutMs } : {}),
      ...(opts.fetch ? { fetch: opts.fetch } : {}),
      ...(opts.headers ? { headers: opts.headers } : {}),
    });
  }

  /** An immutable handle on one namespace that reads and writes ordinary documents. Sends nothing. */
  namespace<T extends Record<string, unknown> = Record<string, unknown>>(name: string, opts?: NamespaceOptions): Namespace<T> {
    validateNamespaceName(name);
    return new Namespace<T>(this.transport, new NativeNamespace(this.transport, name), opts);
  }

  /** Lists namespace names. */
  async namespaceNames(opts?: CallOptions): Promise<string[]> {
    return ((await this.listNamespaces(opts)).namespaces ?? []).map((n) => n.name ?? "");
  }

  createNamespace(name: string, schema?: NamespaceSchema, opts?: CallOptions): Promise<CreateNamespaceResponse> {
    validateNamespaceName(name);
    const body: Record<string, unknown> = { namespace: name };
    if (schema !== undefined) body.schema = schema;
    return this.transport.request("POST", "/v1/namespaces", body, opts);
  }

  /** Configures the shard count (1..=256) on an empty namespace before its first write. */
  setShards(name: string, shards: number, opts?: CallOptions): Promise<PutShardsResponse> {
    validateNamespaceName(name);
    return new NativeNamespace(this.transport, name).setShards(shards, opts);
  }

  listNamespaces(opts?: CallOptions): Promise<ListNamespacesResponse> {
    return this.transport.request("GET", "/v1/namespaces", undefined, opts);
  }

  /** The tenant, key (masked), scopes, plan and account state this client authenticates as. */
  whoami(opts?: CallOptions): Promise<WhoAmIResponse> {
    return this.transport.request("GET", "/v1/whoami", undefined, opts);
  }

  /** The embedding models a schema's `embedding` may name on this deployment. */
  listEmbeddingModels(opts?: CallOptions): Promise<ListEmbeddingModelsResponse> {
    return this.transport.request("GET", "/v1/embedding-models", undefined, opts);
  }

  deleteNamespace(name: string, opts?: CallOptions): Promise<DeleteNamespaceResponse> {
    validateNamespaceName(name);
    return this.transport.request("DELETE", `/v1/namespaces/${encodeURIComponent(name)}`, undefined, opts);
  }

  /**
   * Any route without a typed method, through the same retry and error
   * handling. `path` starts with `/v1/`.
   */
  request<T = unknown>(method: string, path: string, body?: unknown, opts?: CallOptions): Promise<T> {
    return this.transport.request<T>(method, path, body, opts);
  }
}

/** Wire-level operations on one namespace (field arrays); `Namespace.native`. */
export class NativeNamespace {
  constructor(
    private readonly transport: Transport,
    readonly name: string,
  ) {}

  private path(action?: string): string {
    const base = `/v1/namespaces/${encodeURIComponent(this.name)}`;
    return action ? `${base}/${action}` : base;
  }

  putSchema(schema: NamespaceSchema, opts?: CallOptions): Promise<PutSchemaResponse> {
    return this.transport.request("POST", this.path("schema"), schema, opts);
  }

  getSchema(opts?: CallOptions): Promise<GetSchemaResponse> {
    return this.transport.request("GET", this.path("schema"), undefined, opts);
  }

  /** Configures the shard count (1..=256) before the first write. */
  setShards(shards: number, opts?: CallOptions): Promise<PutShardsResponse> {
    if (typeof shards !== "number" || !Number.isInteger(shards) || shards < 1 || shards > 256) {
      throw new KoshaConfigError(`shards must be an integer between 1 and 256, got ${JSON.stringify(shards)}`);
    }
    return this.transport.request("POST", this.path("shards"), { shards }, opts);
  }

  /** Inserts each document, or replaces the stored one with the same id in full. */
  upsert(documents: Document[], opts?: CallOptions): Promise<IndexDocumentsResponse> {
    return this.transport.request("POST", this.path("documents"), { documents }, opts);
  }

  /** Merges partial documents onto the stored copies by id; unknown ids are inserted. */
  merge(documents: Document[], opts?: CallOptions): Promise<ReplaceDocumentsResponse> {
    return this.transport.request("POST", this.path("replace"), { documents }, opts);
  }

  search(request: SearchRequest, opts?: CallOptions): Promise<SearchResponse> {
    return this.transport.request("POST", this.path("search"), request, opts);
  }

  /** Every hit of `request`, page by page with `search_after`. See README. */
  searchAll(request: SearchRequest, opts?: SearchAllOptions): AsyncIterable<Hit> {
    return searchAll(this, request, opts);
  }

  /** Indexes many documents in batches, with bounded concurrency. See README. */
  bulkIndex(documents: Iterable<Document> | AsyncIterable<Document>, opts?: BulkOptions): Promise<BulkResult> {
    return bulkIndex(this, documents, opts);
  }

  exists(ids: string[], opts?: CallOptions): Promise<ExistsResponse> {
    return this.transport.request("POST", this.path("exists"), { ids }, opts);
  }

  deleteByQuery(request: DeleteByQueryRequest, opts?: CallOptions): Promise<DeleteByQueryResponse> {
    return this.transport.request("POST", this.path("delete"), request, opts);
  }

  flush(opts?: CallOptions): Promise<FlushResponse> {
    return this.transport.request("POST", this.path("flush"), {}, opts);
  }

  stats(opts?: CallOptions): Promise<StatsResponse> {
    return this.transport.request("GET", this.path("stats"), undefined, opts);
  }
}
