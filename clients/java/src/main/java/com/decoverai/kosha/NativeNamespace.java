package com.decoverai.kosha;

import com.decoverai.kosha.generated.WireModels;
import java.util.List;
import java.util.Map;
import org.jspecify.annotations.Nullable;

/**
 * Wire-level handle on one Kosha namespace (field arrays and raw {@code /v1} bodies).
 *
 * <p>Obtain via {@link Kosha#nativeNamespace(String)} or {@link Namespace#nativeHandle()}.
 * Thread-safe and immutable; creating one sends no network requests.
 */
public final class NativeNamespace {
    private final Kosha client;
    private final Transport transport;
    private final String name;

    NativeNamespace(Kosha client, Transport transport, String name) {
        this.client = client;
        this.transport = transport;
        this.name = name;
    }

    /** Returns the namespace name. */
    public String name() {
        return name;
    }

    /** Returns the parent {@link Kosha} client. */
    public Kosha client() {
        return client;
    }

    String path(@Nullable String action) {
        String base = "/v1/namespaces/" + Transport.encodePathSegment(name);
        return (action == null || action.isEmpty()) ? base : base + "/" + action;
    }

    <T> T doRequest(
            String method,
            @Nullable String action,
            @Nullable Object body,
            @Nullable CallOptions opts,
            Class<T> responseType) {
        requireName();
        return transport.request(method, path(action), body, opts, responseType);
    }

    byte[] doBytes(
            String method,
            @Nullable String action,
            @Nullable Object body,
            @Nullable CallOptions opts) {
        requireName();
        return transport.requestBytes(method, path(action), body, opts);
    }

    void doEmpty(
            String method,
            @Nullable String action,
            @Nullable Object body,
            @Nullable CallOptions opts) {
        requireName();
        transport.requestEmpty(method, path(action), body, opts);
    }

    private void requireName() {
        if (name == null || name.isEmpty()) {
            throw new KoshaConfigException("namespace name is empty");
        }
    }

    /** Adds or updates field schemas ({@code POST /v1/namespaces/{ns}/schema}). */
    public WireModels.V1PutNamespaceSchemaResponse putSchema(WireModels.V1NamespaceSchema schema) {
        return putSchema(schema, null);
    }

    public WireModels.V1PutNamespaceSchemaResponse putSchema(
            WireModels.V1NamespaceSchema schema,
            @Nullable CallOptions opts) {
        return doRequest("POST", "schema", schema, opts, WireModels.V1PutNamespaceSchemaResponse.class);
    }

    /** Returns the namespace's schema ({@code GET /v1/namespaces/{ns}/schema}). */
    public WireModels.V1GetNamespaceSchemaResponse getSchema() {
        return getSchema(null);
    }

    public WireModels.V1GetNamespaceSchemaResponse getSchema(@Nullable CallOptions opts) {
        return doRequest("GET", "schema", null, opts, WireModels.V1GetNamespaceSchemaResponse.class);
    }

    /**
     * Configures the shard count ({@code 1..256}) before the first write
     * ({@code POST /v1/namespaces/{ns}/shards}).
     */
    public WireModels.V1PutShardsResponse setShards(int shards) {
        return setShards(shards, null);
    }

    public WireModels.V1PutShardsResponse setShards(int shards, @Nullable CallOptions opts) {
        if (shards < 1 || shards > 256) {
            throw new KoshaConfigException("shards must be between 1 and 256, got " + shards);
        }
        WireModels.KoshaServicePutShardsBody body = new WireModels.KoshaServicePutShardsBody()
                .withShards((long) shards);
        return doRequest("POST", "shards", body, opts, WireModels.V1PutShardsResponse.class);
    }

    /** Inserts or replaces wire documents in full ({@code POST /v1/namespaces/{ns}/documents}). */
    public WireModels.V1IndexDocumentsResponse upsert(List<WireModels.V1Document> docs) {
        return upsert(docs, null);
    }

    public WireModels.V1IndexDocumentsResponse upsert(
            List<WireModels.V1Document> docs,
            @Nullable CallOptions opts) {
        WireModels.KoshaServiceIndexDocumentsBody body = new WireModels.KoshaServiceIndexDocumentsBody()
                .withDocuments(docs);
        return doRequest("POST", "documents", body, opts, WireModels.V1IndexDocumentsResponse.class);
    }

    /** Merges partial wire documents onto stored copies ({@code POST /v1/namespaces/{ns}/replace}). */
    public WireModels.V1ReplaceDocumentsResponse merge(List<WireModels.V1Document> docs) {
        return merge(docs, null);
    }

    public WireModels.V1ReplaceDocumentsResponse merge(
            List<WireModels.V1Document> docs,
            @Nullable CallOptions opts) {
        WireModels.KoshaServiceReplaceDocumentsBody body = new WireModels.KoshaServiceReplaceDocumentsBody()
                .withDocuments(docs);
        return doRequest("POST", "replace", body, opts, WireModels.V1ReplaceDocumentsResponse.class);
    }

    /** Runs one native search ({@code POST /v1/namespaces/{ns}/search}). */
    public WireModels.V1SearchResponse search(WireModels.KoshaServiceSearchBody req) {
        return search(req, null);
    }

    public WireModels.V1SearchResponse search(
            WireModels.KoshaServiceSearchBody req,
            @Nullable CallOptions opts) {
        return doRequest("POST", "search", req, opts, WireModels.V1SearchResponse.class);
    }

    /** Reports which of {@code ids} are stored ({@code POST /v1/namespaces/{ns}/exists}). */
    public WireModels.V1ExistsResponse exists(List<String> ids) {
        return exists(ids, null);
    }

    public WireModels.V1ExistsResponse exists(List<String> ids, @Nullable CallOptions opts) {
        WireModels.KoshaServiceExistsBody body = new WireModels.KoshaServiceExistsBody()
                .withIds(ids);
        return doRequest("POST", "exists", body, opts, WireModels.V1ExistsResponse.class);
    }

    /** Deletes documents matching {@code req.filter} ({@code POST /v1/namespaces/{ns}/delete}). */
    public WireModels.V1DeleteByQueryResponse deleteByQuery(WireModels.KoshaServiceDeleteByQueryBody req) {
        return deleteByQuery(req, null);
    }

    public WireModels.V1DeleteByQueryResponse deleteByQuery(
            WireModels.KoshaServiceDeleteByQueryBody req,
            @Nullable CallOptions opts) {
        return doRequest("POST", "delete", req, opts, WireModels.V1DeleteByQueryResponse.class);
    }

    /** Persists buffered writes into a segment ({@code POST /v1/namespaces/{ns}/flush}). */
    public WireModels.V1FlushResponse flush() {
        return flush(null);
    }

    public WireModels.V1FlushResponse flush(@Nullable CallOptions opts) {
        return doRequest("POST", "flush", Map.of(), opts, WireModels.V1FlushResponse.class);
    }

    /** Returns document and segment counts ({@code GET /v1/namespaces/{ns}/stats}). */
    public WireModels.V1GetStatsResponse stats() {
        return stats(null);
    }

    public WireModels.V1GetStatsResponse stats(@Nullable CallOptions opts) {
        return doRequest("GET", "stats", null, opts, WireModels.V1GetStatsResponse.class);
    }

    /**
     * Upserts any number of wire documents in count- and byte-capped batches with bounded
     * concurrency and duplicate-ID ordering barriers. Never flushes.
     */
    public BulkResult bulkIndex(Iterable<WireModels.V1Document> docs) {
        return bulkIndex(docs, BulkOptions.defaults(), null);
    }

    public BulkResult bulkIndex(
            Iterable<WireModels.V1Document> docs,
            @Nullable BulkOptions opts) {
        return bulkIndex(docs, opts, null);
    }

    public BulkResult bulkIndex(
            Iterable<WireModels.V1Document> docs,
            @Nullable BulkOptions opts,
            @Nullable CallOptions callOpts) {
        requireName();
        return BulkIndexer.execute(this, docs, opts, callOpts);
    }

    /**
     * Lazily iterates every matching wire hit via {@code search_after} cursor pagination.
     */
    public Iterable<WireModels.V1ScoredDocument> searchAll(WireModels.KoshaServiceSearchBody req) {
        return searchAll(req, 0, null);
    }

    public Iterable<WireModels.V1ScoredDocument> searchAll(
            WireModels.KoshaServiceSearchBody req,
            int pageSize) {
        return searchAll(req, pageSize, null);
    }

    public Iterable<WireModels.V1ScoredDocument> searchAll(
            WireModels.KoshaServiceSearchBody req,
            int pageSize,
            @Nullable CallOptions callOpts) {
        requireName();
        SearchAllIterator.PagedPlan plan = SearchAllIterator.plan(req, pageSize);
        return () -> new SearchAllIterator(this, plan, callOpts);
    }
}
