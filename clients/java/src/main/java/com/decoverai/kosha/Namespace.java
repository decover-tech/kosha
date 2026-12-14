package com.decoverai.kosha;

import com.decoverai.kosha.generated.WireModels;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import org.jspecify.annotations.Nullable;

/**
 * Immutable, thread-safe ordinary-document handle on one Kosha namespace ({@code clients/SDK.md}).
 *
 * <p>Creating one sends no network requests; share freely across threads.
 */
public final class Namespace {
    /** Maximum concurrency permitted for {@link #searchMany}. */
    public static final int MAX_SEARCH_MANY_CONCURRENCY = 32;

    private static final Set<String> RERANK_KEYS = Set.of(
            "provider", "model", "field", "query", "top_n", "timeout_ms");
    private static final TypeReference<List<Map<String, Object>>> LIST_OF_MAPS = new TypeReference<>() {};

    private final NativeNamespace nativeHandle;
    private final NamespaceOptions options;
    private final Map<String, FieldType> types;

    Namespace(NativeNamespace nativeHandle, NamespaceOptions options) {
        if (nativeHandle.name() == null || nativeHandle.name().isEmpty()) {
            throw new KoshaConfigException("namespace name is empty");
        }
        NamespaceOptions opts = options == null ? NamespaceOptions.defaults() : options;
        this.types = Documents.normalizeTypes(opts.types());
        this.nativeHandle = nativeHandle;
        this.options = opts;
    }

    /** Returns the namespace name. */
    public String name() {
        return nativeHandle.name();
    }

    /** Returns the wire-level handle for field arrays and raw {@code /v1} bodies. */
    public NativeNamespace nativeHandle() {
        return nativeHandle;
    }

    /** Returns a new immutable handle merging {@code extra} onto this handle's options. */
    public Namespace withOptions(NamespaceOptions extra) {
        return new Namespace(nativeHandle, options.merge(extra));
    }

    // ── Setup ────────────────────────────────────────────────────────────

    /** Creates the namespace; returns {@code true} if created, {@code false} if it already exists. */
    public boolean create() {
        return create(null, true, null);
    }

    public boolean create(WireModels.@Nullable V1NamespaceSchema schema, boolean existOk) {
        return create(schema, existOk, null);
    }

    public boolean create(
            WireModels.@Nullable V1NamespaceSchema schema,
            boolean existOk,
            @Nullable CallOptions opts) {
        try {
            nativeHandle.client().createNamespace(name(), schema, opts);
            return true;
        } catch (KoshaException e) {
            if (existOk && e.isConflict()) {
                return false;
            }
            throw e;
        }
    }

    /** Returns the namespace's schema. */
    public WireModels.V1GetNamespaceSchemaResponse getSchema() {
        return getSchema(null);
    }

    public WireModels.V1GetNamespaceSchemaResponse getSchema(@Nullable CallOptions opts) {
        return nativeHandle.getSchema(opts);
    }

    /** Declares field types and embedding configuration; repeatable. */
    public WireModels.V1PutNamespaceSchemaResponse putSchema(WireModels.V1NamespaceSchema schema) {
        return putSchema(schema, null);
    }

    public WireModels.V1PutNamespaceSchemaResponse putSchema(
            WireModels.V1NamespaceSchema schema,
            @Nullable CallOptions opts) {
        return nativeHandle.putSchema(schema, opts);
    }

    /** Configures the shard count ({@code 1..256}) before the first write. */
    public WireModels.V1PutShardsResponse setShards(int shards) {
        return setShards(shards, null);
    }

    public WireModels.V1PutShardsResponse setShards(int shards, @Nullable CallOptions opts) {
        return nativeHandle.setShards(shards, opts);
    }

    /** Deletes this namespace and all of its documents. */
    public WireModels.V1DeleteNamespaceResponse drop() {
        return drop(null);
    }

    public WireModels.V1DeleteNamespaceResponse drop(@Nullable CallOptions opts) {
        return nativeHandle.client().deleteNamespace(name(), opts);
    }

    // ── Writes ───────────────────────────────────────────────────────────

    /** Writes whole documents: each replaces any stored document with its id. */
    public long upsert(Map<String, ?> doc) {
        return upsert(List.of(doc), null);
    }

    public long upsert(List<? extends Map<String, ?>> docs) {
        return upsert(docs, null);
    }

    public long upsert(List<? extends Map<String, ?>> docs, @Nullable CallOptions opts) {
        return write("documents", docs, false, opts);
    }

    /** Merges the given fields into stored documents; omitted fields are kept. */
    public long update(Map<String, ?> doc) {
        return update(List.of(doc), null);
    }

    public long update(List<? extends Map<String, ?>> docs) {
        return update(docs, null);
    }

    public long update(List<? extends Map<String, ?>> docs, @Nullable CallOptions opts) {
        return write("replace", docs, true, opts);
    }

    private long write(
            String action,
            List<? extends Map<String, ?>> docs,
            boolean partial,
            @Nullable CallOptions opts) {
        if (docs == null) {
            throw new KoshaConfigException("documents list must not be null");
        }
        List<WireModels.V1Document> wire = new ArrayList<>(docs.size());
        for (Map<String, ?> doc : docs) {
            wire.add(Documents.encodeDocument(doc, types, partial));
        }
        Map<String, Object> body = Map.of("documents", wire);
        WireModels.V1IndexDocumentsResponse resp =
                nativeHandle.doRequest("POST", action, body, opts, WireModels.V1IndexDocumentsResponse.class);
        return resp.indexedCount != null ? resp.indexedCount : wire.size();
    }

    /** Upserts any number of ordinary documents in count- and byte-capped batches. */
    public BulkResult bulkUpsert(Iterable<? extends Map<String, ?>> docs) {
        return bulkUpsert(docs, BulkOptions.defaults(), null);
    }

    public BulkResult bulkUpsert(Iterable<? extends Map<String, ?>> docs, @Nullable BulkOptions bulkOpts) {
        return bulkUpsert(docs, bulkOpts, null);
    }

    public BulkResult bulkUpsert(
            Iterable<? extends Map<String, ?>> docs,
            @Nullable BulkOptions bulkOpts,
            @Nullable CallOptions callOpts) {
        if (docs == null) {
            throw new KoshaConfigException("documents iterable must not be null");
        }
        Iterable<WireModels.V1Document> encoded = () -> {
            Iterator<? extends Map<String, ?>> it = docs.iterator();
            return new Iterator<>() {
                @Override
                public boolean hasNext() {
                    return it.hasNext();
                }

                @Override
                public WireModels.V1Document next() {
                    return Documents.encodeDocument(it.next(), types, false);
                }
            };
        };
        return nativeHandle.bulkIndex(encoded, bulkOpts, callOpts);
    }

    /** Deletes documents by id. */
    public long delete(String... ids) {
        return delete(ids == null ? List.of() : Arrays.asList(ids), null);
    }

    public long delete(List<String> ids) {
        return delete(ids, null);
    }

    public long delete(List<String> ids, @Nullable CallOptions opts) {
        validateIdList(ids);
        return deleteWhere(Map.of("terms", Map.of("id", ids)), opts);
    }

    /** Deletes every document matching {@code filter}. */
    public long deleteWhere(Map<String, Object> filter) {
        return deleteWhere(filter, null);
    }

    public long deleteWhere(Map<String, Object> filter, @Nullable CallOptions opts) {
        if (filter == null || filter.isEmpty()) {
            throw new KoshaConfigException("deleteWhere needs a non-empty filter");
        }
        Map<String, Object> body = Map.of("filter", F.normalizeFilter(filter));
        WireModels.V1DeleteByQueryResponse resp =
                nativeHandle.doRequest("POST", "delete", body, opts, WireModels.V1DeleteByQueryResponse.class);
        return resp.deleted != null ? resp.deleted : 0L;
    }

    /** Persists buffered writes now. Never needed before a strong read. */
    public WireModels.V1FlushResponse flush() {
        return flush(null);
    }

    public WireModels.V1FlushResponse flush(@Nullable CallOptions opts) {
        return nativeHandle.flush(opts);
    }

    /** Reports document and segment counts. */
    public WireModels.V1GetStatsResponse stats() {
        return stats(null);
    }

    public WireModels.V1GetStatsResponse stats(@Nullable CallOptions opts) {
        return nativeHandle.stats(opts);
    }

    // ── Reads ────────────────────────────────────────────────────────────

    /** Fetches a single stored document by id, or {@link Optional#empty()} if absent. */
    public Optional<Map<String, Object>> get(String id) {
        return get(id, null, null, null);
    }

    public Optional<Map<String, Object>> get(String id, @Nullable CallOptions opts) {
        return get(id, null, null, opts);
    }

    public Optional<Map<String, Object>> get(
            String id,
            @Nullable List<String> select,
            @Nullable Consistency consistency,
            @Nullable CallOptions opts) {
        if (id == null || id.isEmpty()) {
            throw new KoshaConfigException("id is empty");
        }
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("query_text", "");
        body.put("filter", Map.of("match_all", Map.of()));
        body.put("max_results", 1);
        body.put("sort", List.of(Map.of("_id", Map.of("order", "desc"))));
        body.put("search_after", List.of(id + "\u0000"));
        if (select != null) {
            List<String> inc = new ArrayList<>(select);
            if (!inc.contains("id")) {
                inc.add("id");
            }
            body.put("source_includes", inc);
        }
        if (consistency != null) {
            body.put("consistency", consistency.wireValue());
        }
        SearchResult res = runSearch(body, opts);
        for (SearchHit hit : res.hits()) {
            if (id.equals(hit.id())) {
                return Optional.of(hit.document());
            }
        }
        return Optional.empty();
    }

    /** Reports which of {@code ids} are stored. */
    public WireModels.V1ExistsResponse exists(String... ids) {
        return exists(ids == null ? List.of() : Arrays.asList(ids), null);
    }

    public WireModels.V1ExistsResponse exists(List<String> ids) {
        return exists(ids, null);
    }

    public WireModels.V1ExistsResponse exists(List<String> ids, @Nullable CallOptions opts) {
        validateIdList(ids);
        return nativeHandle.exists(ids, opts);
    }

    /** Runs a lexical (BM25) search; no embeddings needed. */
    public SearchResult search(String text) {
        return search(text, SearchOptions.defaults(), null);
    }

    public SearchResult search(String text, @Nullable SearchOptions searchOpts) {
        return search(text, searchOpts, null);
    }

    public SearchResult search(
            String text,
            @Nullable SearchOptions searchOpts,
            @Nullable CallOptions opts) {
        Map<String, Object> body = searchBody(text, searchOpts);
        return runSearch(body, opts);
    }

    /** Runs a kNN semantic search on {@code field}. */
    public SearchResult semanticSearch(String field, SemanticOptions semanticOpts) {
        return semanticSearch(field, semanticOpts, null);
    }

    public SearchResult semanticSearch(
            String field,
            SemanticOptions semanticOpts,
            @Nullable CallOptions opts) {
        if (semanticOpts == null) {
            throw new KoshaConfigException("semanticOpts must not be null");
        }
        int k = semanticOpts.k() == 0 ? 10 : semanticOpts.k();
        SearchOptions.Builder baseOpts = SearchOptions.builder().limit(k);
        if (semanticOpts.select() != null) {
            baseOpts.select(semanticOpts.select());
        }
        if (semanticOpts.rerank() != null) {
            baseOpts.rerank(semanticOpts.rerank());
        }
        if (semanticOpts.consistency() != null) {
            baseOpts.consistency(semanticOpts.consistency());
        }
        Map<String, Object> body = searchBody("", baseOpts.build());
        body.remove("filter");
        body.put("knn", knnClause(
                field,
                semanticOpts.text(),
                semanticOpts.vector(),
                k,
                semanticOpts.numCandidates(),
                semanticOpts.filter()));
        body.put("mode", WireModels.KOSHA_SERVICE_SEARCH_BODY_MODE_SEMANTIC);
        return runSearch(body, opts);
    }

    /** Fuses lexical and kNN search results with RRF. */
    public SearchResult hybridSearch(String text, String field) {
        return hybridSearch(text, field, HybridOptions.defaults(), null);
    }

    public SearchResult hybridSearch(String text, String field, @Nullable HybridOptions hybridOpts) {
        return hybridSearch(text, field, hybridOpts, null);
    }

    public SearchResult hybridSearch(
            String text,
            String field,
            @Nullable HybridOptions hybridOpts,
            @Nullable CallOptions opts) {
        if (text == null || text.isEmpty()) {
            throw new KoshaConfigException("hybrid search needs the lexical text");
        }
        HybridOptions ho = hybridOpts == null ? HybridOptions.defaults() : hybridOpts;
        if (ho.vector() != null && ho.semanticText() != null && !ho.semanticText().isEmpty()) {
            throw new KoshaConfigException("hybridSearch accepts at most one of vector and semanticText");
        }
        SearchOptions.Builder baseOpts = SearchOptions.builder();
        if (ho.limit() != null) {
            baseOpts.limit(ho.limit());
        }
        if (ho.filter() != null) {
            baseOpts.filter(ho.filter());
        }
        if (ho.select() != null) {
            baseOpts.select(ho.select());
        }
        if (ho.rerank() != null) {
            baseOpts.rerank(ho.rerank());
        }
        if (ho.consistency() != null) {
            baseOpts.consistency(ho.consistency());
        }
        Map<String, Object> body = searchBody(text, baseOpts.build());
        String semanticText = ho.vector() == null
                ? ((ho.semanticText() != null && !ho.semanticText().isEmpty()) ? ho.semanticText() : text)
                : null;
        int k = ho.k() == 0 ? 50 : ho.k();
        body.put("knn", knnClause(field, semanticText, ho.vector(), k, null, ho.filter()));
        body.put("mode", WireModels.KOSHA_SERVICE_SEARCH_BODY_MODE_HYBRID);
        if (ho.rankConstant() != null) {
            if (ho.rankConstant() < 1) {
                throw new KoshaConfigException("rankConstant must be >= 1");
            }
            body.put("rank", Map.of("rrf", Map.of("rank_constant", ho.rankConstant())));
        }
        return runSearch(body, opts);
    }

    /** Counts documents matching {@code filter} ({@code null} counts all documents). */
    public CountResult count() {
        return count(null, true, null);
    }

    public CountResult count(@Nullable Map<String, Object> filter, boolean exact) {
        return count(filter, exact, null);
    }

    public CountResult count(
            @Nullable Map<String, Object> filter,
            boolean exact,
            @Nullable CallOptions opts) {
        SearchOptions.Builder so = SearchOptions.builder().limit(0);
        if (filter != null) {
            so.filter(filter);
        }
        Map<String, Object> body = searchBody("", so.build());
        body.put("exact_total_hits", exact);
        SearchResult res = runSearch(body, opts);
        return new CountResult(res.total(), res.totalExact(), res.diagnostics());
    }

    /** Runs named aggregations over documents matching {@code filter} ({@code null}: all). */
    public SearchResult aggregate(
            Map<String, Map<String, Object>> aggs,
            @Nullable Map<String, Object> filter) {
        return aggregate(aggs, filter, null);
    }

    public SearchResult aggregate(
            Map<String, Map<String, Object>> aggs,
            @Nullable Map<String, Object> filter,
            @Nullable CallOptions opts) {
        if (aggs == null || aggs.isEmpty()) {
            throw new KoshaConfigException("aggregate needs named aggregations");
        }
        SearchOptions.Builder so = SearchOptions.builder().limit(0);
        if (filter != null) {
            so.filter(filter);
        }
        Map<String, Object> body = searchBody("", so.build());
        body.put("aggs", aggs);
        return runSearch(body, opts);
    }

    /**
     * Lazily iterates every matching hit using a stable {@code search_after} cursor.
     * Rejects {@code offset}, {@code rerank}, and {@code highlight}.
     */
    public Iterable<SearchHit> iterate(String text) {
        return iterate(text, SearchOptions.defaults(), SearchAllIterator.DEFAULT_PAGE_SIZE, null);
    }

    public Iterable<SearchHit> iterate(
            String text,
            @Nullable SearchOptions searchOpts,
            int pageSize) {
        return iterate(text, searchOpts, pageSize, null);
    }

    public Iterable<SearchHit> iterate(
            String text,
            @Nullable SearchOptions searchOpts,
            int pageSize,
            @Nullable CallOptions callOpts) {
        SearchOptions so = searchOpts == null ? SearchOptions.defaults() : searchOpts;
        if ((so.offset() != null && so.offset() != 0)
                || so.rerank() != null
                || !so.highlight().isEmpty()
                || so.hasHighlightTags()) {
            throw new KoshaConfigException(
                    "iterate pages with a cursor; offset, rerank and highlight are not supported (use search)");
        }
        if (pageSize < 0) {
            throw new KoshaConfigException("pageSize must be positive");
        }
        int ps = pageSize == 0 ? SearchAllIterator.DEFAULT_PAGE_SIZE : pageSize;
        SearchOptions.Builder merged = so.toBuilder().limit(ps);
        if (so.consistency() == null && options.consistency() != null) {
            merged.consistency(options.consistency());
        }
        Map<String, Object> bodyMap = searchBody(text, merged.build());
        WireModels.KoshaServiceSearchBody req;
        try {
            req = Json.MAPPER.convertValue(bodyMap, WireModels.KoshaServiceSearchBody.class);
        } catch (IllegalArgumentException e) {
            throw new KoshaConfigException("building iterate request: " + e.getMessage(), e);
        }
        Iterable<WireModels.V1ScoredDocument> wireIterable = nativeHandle.searchAll(req, ps, callOpts);
        return () -> {
            Iterator<WireModels.V1ScoredDocument> wireIt = wireIterable.iterator();
            return new Iterator<>() {
                @Override
                public boolean hasNext() {
                    return wireIt.hasNext();
                }

                @Override
                public SearchHit next() {
                    return Documents.decodeHit(wireIt.next());
                }
            };
        };
    }

    /**
     * Runs independent searches concurrently with bounded client-side fan-out
     * (at most {@link #MAX_SEARCH_MANY_CONCURRENCY}). Outcomes return in input order
     * with per-query error isolation.
     */
    public List<SearchOutcome> searchMany(List<SearchQuery> queries, int concurrency) {
        return searchMany(queries, concurrency, null);
    }

    public List<SearchOutcome> searchMany(
            List<SearchQuery> queries,
            int concurrency,
            @Nullable CallOptions callOpts) {
        if (queries == null) {
            throw new KoshaConfigException("queries must not be null");
        }
        int conc = concurrency == 0 ? 4 : concurrency;
        if (conc < 1 || conc > MAX_SEARCH_MANY_CONCURRENCY) {
            throw new KoshaConfigException(
                    "concurrency must be between 1 and " + MAX_SEARCH_MANY_CONCURRENCY + ", got " + concurrency);
        }
        List<Map<String, Object>> bodies = new ArrayList<>(queries.size());
        for (SearchQuery q : queries) {
            if (q == null) {
                throw new KoshaConfigException("searchMany query entry must not be null");
            }
            bodies.add(searchBody(q.text(), q.options()));
        }
        if (bodies.isEmpty()) {
            return List.of();
        }

        int poolSize = Math.min(conc, bodies.size());
        ExecutorService executor = Executors.newFixedThreadPool(poolSize, r -> {
            Thread t = new Thread(r, "kosha-search-many");
            t.setDaemon(true);
            return t;
        });
        Semaphore sem = new Semaphore(conc);
        List<CompletableFuture<SearchOutcome>> futures = new ArrayList<>(bodies.size());

        try {
            for (int i = 0; i < bodies.size(); i++) {
                final int idx = i;
                final Map<String, Object> body = bodies.get(i);
                futures.add(CompletableFuture.supplyAsync(() -> {
                    boolean acquired = false;
                    try {
                        sem.acquire();
                        acquired = true;
                        SearchResult res = runSearch(body, callOpts);
                        return SearchOutcome.ok(idx, res);
                    } catch (KoshaException ke) {
                        return SearchOutcome.failed(idx, ke);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        return SearchOutcome.failed(idx, new KoshaConnectionException(
                                "POST", nativeHandle.path("search"), "interrupted", 0, ie));
                    } catch (RuntimeException re) {
                        return SearchOutcome.failed(idx, new KoshaConnectionException(
                                "POST", nativeHandle.path("search"), re.toString(), 1, re));
                    } finally {
                        if (acquired) {
                            sem.release();
                        }
                    }
                }, executor));
            }
            List<SearchOutcome> outcomes = new ArrayList<>(futures.size());
            for (CompletableFuture<SearchOutcome> f : futures) {
                outcomes.add(f.join());
            }
            return outcomes;
        } finally {
            executor.shutdown();
        }
    }

    // ── Branches ─────────────────────────────────────────────────────────

    /** Creates a copy-on-write branch and returns an immutable handle to it. */
    public Namespace createBranch(String branchName) {
        return createBranch(branchName, null);
    }

    public Namespace createBranch(String branchName, @Nullable CallOptions opts) {
        if (branchName == null || branchName.isEmpty()) {
            throw new KoshaConfigException("branch name is empty");
        }
        nativeHandle.doBytes("POST", "branch", Map.of("name", branchName), opts);
        return new Namespace(nativeHandle.client().nativeNamespace(branchName), options);
    }

    /** Lists the namespace's branches. */
    public List<Map<String, Object>> listBranches() {
        return listBranches(null);
    }

    public List<Map<String, Object>> listBranches(@Nullable CallOptions opts) {
        byte[] raw = nativeHandle.doBytes("GET", "branches", null, opts);
        try {
            JsonNode root = Json.MAPPER.readTree(raw);
            JsonNode branches = root == null ? null : root.get("branches");
            if (branches != null && branches.isArray()) {
                return Json.MAPPER.convertValue(branches, LIST_OF_MAPS);
            }
            return List.of();
        } catch (IOException e) {
            throw new KoshaConfigException("decoding branches response: " + e.getMessage(), e);
        }
    }

    /** Deletes this namespace, which must be a branch. */
    public void deleteBranch() {
        deleteBranch(null);
    }

    public void deleteBranch(@Nullable CallOptions opts) {
        nativeHandle.doEmpty("DELETE", "branch", null, opts);
    }

    // ── Helpers ──────────────────────────────────────────────────────────

    private SearchResult runSearch(Map<String, Object> body, @Nullable CallOptions opts) {
        if (options.consistency() != null && !body.containsKey("consistency")) {
            body.put("consistency", options.consistency().wireValue());
        }
        byte[] raw = nativeHandle.doBytes("POST", "search", body, opts);
        return Documents.decodeSearch(raw);
    }

    /** Builds the native {@code /v1} search request body map for {@code text} and {@code options}. */
    public static Map<String, Object> searchBody(@Nullable String text, @Nullable SearchOptions options) {
        String q = text == null ? "" : text;
        SearchOptions o = options == null ? SearchOptions.defaults() : options;
        int limit = o.limit() != null ? o.limit() : 10;
        if (limit < 0) {
            throw new KoshaConfigException("limit must be >= 0");
        }

        Map<String, Object> b = new LinkedHashMap<>();
        b.put("query_text", q);
        b.put("max_results", limit);

        if (o.filter() != null) {
            b.put("filter", F.normalizeFilter(o.filter()));
        } else if (q.isEmpty()) {
            b.put("filter", Map.of("match_all", Map.of()));
        }

        if (o.fields() != null) {
            b.put("fields", o.fields());
        }
        if (o.select() != null) {
            b.put("source_includes", o.select());
        }
        if (o.offset() != null) {
            if (o.offset() < 0) {
                throw new KoshaConfigException("offset must be >= 0");
            }
            if (o.offset() > 0) {
                b.put("from", o.offset());
            }
        }
        if (!o.sort().isEmpty()) {
            List<Map<String, Object>> sorts = new ArrayList<>(o.sort().size());
            for (String s : o.sort()) {
                if (s == null || s.isEmpty() || s.equals("-")) {
                    throw new KoshaConfigException("empty sort field");
                }
                String field;
                String order;
                if (s.startsWith("-")) {
                    field = s.substring(1);
                    order = "desc";
                } else {
                    field = s;
                    order = "asc";
                }
                sorts.add(Map.of(field, Map.of("order", order)));
            }
            b.put("sort", sorts);
        }
        if (!o.highlight().isEmpty()) {
            Map<String, Object> hlFields = new LinkedHashMap<>();
            for (String h : o.highlight()) {
                hlFields.put(h, Map.of());
            }
            Map<String, Object> hl = new LinkedHashMap<>();
            hl.put("fields", hlFields);
            if (o.hasHighlightTags()) {
                hl.put("pre_tags", List.of(o.highlightPreTag() == null ? "" : o.highlightPreTag()));
                hl.put("post_tags", List.of(o.highlightPostTag() == null ? "" : o.highlightPostTag()));
            }
            b.put("highlight", hl);
        } else if (o.hasHighlightTags()) {
            throw new KoshaConfigException("highlightTags needs highlight (the fields to highlight)");
        }
        if (o.operator() != null) {
            b.put("operator", o.operator().wireValue());
        }
        if (o.rerank() != null) {
            for (String k : o.rerank().keySet()) {
                if (!RERANK_KEYS.contains(k)) {
                    throw new KoshaConfigException("rerank: unsupported option \"" + k + "\"");
                }
            }
            b.put("rerank", o.rerank());
        }
        if (o.consistency() != null) {
            b.put("consistency", o.consistency().wireValue());
        }
        if (o.exactTotal()) {
            b.put("exact_total_hits", true);
        }
        if (o.timings()) {
            b.put("timings", true);
        }
        return b;
    }

    private static Map<String, Object> knnClause(
            @Nullable String field,
            @Nullable String text,
            @Nullable List<Double> vector,
            int k,
            @Nullable Integer numCandidates,
            @Nullable Map<String, Object> filter) {
        if (field == null || field.isEmpty()) {
            throw new KoshaConfigException("semantic search needs the vector field name");
        }
        boolean hasText = text != null && !text.isEmpty();
        boolean hasVec = vector != null;
        if (hasText == hasVec) {
            throw new KoshaConfigException(
                    "semantic search needs exactly one of text (embedded by the namespace's configured model) and vector");
        }
        if (k < 1) {
            throw new KoshaConfigException("k must be >= 1");
        }
        Map<String, Object> c = new LinkedHashMap<>();
        c.put("field", field);
        c.put("k", k);
        if (hasText) {
            c.put("query_text", text);
        } else if (vector != null) {
            if (vector.isEmpty()) {
                throw new KoshaConfigException("vector must not be empty");
            }
            for (Double d : vector) {
                if (d == null || !Double.isFinite(d)) {
                    throw new KoshaConfigException("vector elements must be finite numbers");
                }
            }
            c.put("vector", vector);
        }
        if (numCandidates != null && numCandidates > 0) {
            c.put("num_candidates", numCandidates);
        }
        if (filter != null) {
            c.put("filter", F.normalizeFilter(filter));
        }
        return c;
    }

    private static void validateIdList(@Nullable List<String> ids) {
        if (ids == null || ids.isEmpty()) {
            throw new KoshaConfigException("pass at least one id");
        }
        for (String id : ids) {
            if (id == null || id.isEmpty()) {
                throw new KoshaConfigException("ids must be non-empty");
            }
        }
    }
}
