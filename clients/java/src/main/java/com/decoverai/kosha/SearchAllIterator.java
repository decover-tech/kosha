package com.decoverai.kosha;

import com.decoverai.kosha.generated.WireModels;
import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import org.jspecify.annotations.Nullable;

/**
 * Lazy {@code search_after} cursor paginator yielding wire {@link WireModels.V1ScoredDocument}
 * hits ({@code clients/SDK.md}).
 */
public final class SearchAllIterator implements Iterator<WireModels.V1ScoredDocument> {
    /** Default page size when neither {@code pageSize} nor {@code req.maxResults} sets one. */
    public static final int DEFAULT_PAGE_SIZE = 500;

    private final NativeNamespace ns;
    private final WireModels.KoshaServiceSearchBody body;
    private final List<String> keys;
    private final List<Boolean> descending;
    private final int pageSize;
    private final @Nullable CallOptions callOpts;
    private final Deque<WireModels.V1ScoredDocument> buffer = new ArrayDeque<>();
    private @Nullable List<String> cursor;
    private boolean done = false;

    SearchAllIterator(
            NativeNamespace ns,
            PagedPlan plan,
            @Nullable CallOptions callOpts) {
        this.ns = ns;
        this.body = cloneRequest(plan.body);
        this.keys = plan.keys;
        this.descending = plan.descending;
        this.pageSize = plan.pageSize;
        this.callOpts = callOpts;
    }

    static final class PagedPlan {
        final WireModels.KoshaServiceSearchBody body;
        final List<String> keys;
        final List<Boolean> descending;
        final int pageSize;

        PagedPlan(
                WireModels.KoshaServiceSearchBody body,
                List<String> keys,
                List<Boolean> descending,
                int pageSize) {
            this.body = body;
            this.keys = keys;
            this.descending = descending;
            this.pageSize = pageSize;
        }
    }

    /**
     * Validates a {@code search_all} request and computes the normalized page request,
     * sort keys, and sort directions with an {@code _id: asc} tie-break.
     */
    static PagedPlan plan(WireModels.KoshaServiceSearchBody req, int requestedPageSize) {
        if (req == null) {
            throw new KoshaConfigException("search_all request must not be null");
        }
        if (req.from != null) {
            throw new KoshaConfigException("search_all pages with search_after; do not set from");
        }
        if (req.searchAfter != null) {
            throw new KoshaConfigException("search_all sets search_after itself");
        }
        if (req.rerank != null) {
            throw new KoshaConfigException("search_all cannot page a reranked search");
        }
        if (req.knn != null
                || req.rank != null
                || WireModels.KOSHA_SERVICE_SEARCH_BODY_MODE_SEMANTIC.equals(req.mode)
                || WireModels.KOSHA_SERVICE_SEARCH_BODY_MODE_HYBRID.equals(req.mode)) {
            throw new KoshaConfigException("search_all cannot page a kNN or hybrid search");
        }

        int effectivePageSize;
        if (requestedPageSize > 0) {
            effectivePageSize = requestedPageSize;
        } else if (req.maxResults != null && req.maxResults > 0) {
            effectivePageSize = req.maxResults.intValue();
        } else if (requestedPageSize < 0) {
            throw new KoshaConfigException("page size must be positive");
        } else {
            effectivePageSize = DEFAULT_PAGE_SIZE;
        }
        if (effectivePageSize < 1) {
            throw new KoshaConfigException("page size must be positive");
        }

        List<Map<String, Object>> sort = new ArrayList<>();
        if (req.sort != null) {
            for (Map<String, Object> entry : req.sort) {
                sort.add(entry);
            }
        }
        List<String> keys = new ArrayList<>(sort.size() + 1);
        List<Boolean> descending = new ArrayList<>(sort.size() + 1);

        for (Map<String, Object> entry : sort) {
            String key = sortKey(entry);
            keys.add(key);
            descending.add(isDescending(entry, key));
        }

        if (keys.isEmpty() || !"_id".equals(keys.get(keys.size() - 1))) {
            Map<String, Object> idSort = new LinkedHashMap<>();
            idSort.put("_id", Map.of("order", "asc"));
            sort.add(idSort);
            keys.add("_id");
            descending.add(false);
        }

        WireModels.KoshaServiceSearchBody copy = cloneRequest(req);
        if (copy.queryText == null) {
            copy.queryText = "";
        }
        copy.sort = sort;
        copy.maxResults = (long) effectivePageSize;

        if (copy.sourceIncludes != null) {
            List<String> includes = new ArrayList<>(copy.sourceIncludes);
            for (String k : keys) {
                if (!"_id".equals(k) && !"_score".equals(k) && !includes.contains(k)) {
                    includes.add(k);
                }
            }
            copy.sourceIncludes = includes;
        }
        if (copy.sourceExcludes != null) {
            List<String> excludes = new ArrayList<>(copy.sourceExcludes.size());
            for (String f : copy.sourceExcludes) {
                if (!keys.contains(f)) {
                    excludes.add(f);
                }
            }
            copy.sourceExcludes = excludes;
        }

        return new PagedPlan(copy, List.copyOf(keys), List.copyOf(descending), effectivePageSize);
    }

    @Override
    public boolean hasNext() {
        if (!buffer.isEmpty()) {
            return true;
        }
        if (done) {
            return false;
        }
        fetchNextPage();
        return !buffer.isEmpty();
    }

    @Override
    public WireModels.V1ScoredDocument next() {
        if (!hasNext()) {
            throw new NoSuchElementException();
        }
        return buffer.removeFirst();
    }

    private void fetchNextPage() {
        if (cursor != null) {
            body.searchAfter = cursor;
        }
        WireModels.V1SearchResponse page;
        try {
            page = ns.search(body, callOpts);
        } catch (RuntimeException err) {
            done = true;
            throw err;
        }

        List<WireModels.V1ScoredDocument> hits = page.results != null ? page.results : List.of();
        if (hits.isEmpty()) {
            done = true;
            return;
        }

        if (hits.size() < pageSize) {
            done = true;
        } else {
            WireModels.V1ScoredDocument last = hits.get(hits.size() - 1);
            List<String> nextCursor = cursorFor(last, keys, descending);
            if (cursor != null && cursor.equals(nextCursor)) {
                done = true;
                throw new KoshaConfigException(
                        "search_all: the cursor did not advance (is a sort field stored and returned?)");
            }
            cursor = nextCursor;
        }

        buffer.addAll(hits);
    }

    /**
     * Extracts the sort value the server sorted a stored field by: a JSON list sorts by
     * its smallest element ascending and largest descending, and an empty list as {@code ""}.
     */
    public static String sortValueOf(String value, boolean descending) {
        String trimmed = value.trim();
        if (!value.startsWith("[") || !trimmed.endsWith("]")) {
            return value;
        }
        JsonNode parsed;
        try {
            parsed = Json.MAPPER.readTree(trimmed);
        } catch (IOException e) {
            return value;
        }
        if (parsed == null || !parsed.isArray()) {
            return value;
        }
        List<String> elements = new ArrayList<>(parsed.size());
        for (JsonNode item : parsed) {
            if (item.isTextual()) {
                elements.add(item.asText());
            } else if (item.isNumber()) {
                if (item.isIntegralNumber()) {
                    elements.add(Long.toString(item.asLong()));
                } else {
                    elements.add(Documents.formatDouble("sort", item.asDouble()));
                }
            } else if (item.isBoolean()) {
                elements.add(Boolean.toString(item.asBoolean()));
            }
        }
        if (elements.isEmpty()) {
            return "";
        }
        return descending ? Collections.max(elements) : Collections.min(elements);
    }

    /**
     * Builds the {@code search_after} cursor from {@code hit}, preferring {@code hit.sort}
     * when present and matching the number of sort keys, else deriving values from stored fields.
     */
    public static List<String> cursorFor(
            WireModels.V1ScoredDocument hit,
            List<String> keys,
            List<Boolean> descending) {
        if (hit.sort != null && hit.sort.size() == keys.size()) {
            List<String> fromSort = new ArrayList<>(keys.size());
            for (Object v : hit.sort) {
                if (v == null) {
                    fromSort.add("");
                } else if (v instanceof Number n) {
                    fromSort.add(Documents.formatNumber("sort", n));
                } else {
                    fromSort.add(v.toString());
                }
            }
            return fromSort;
        }

        List<String> out = new ArrayList<>(keys.size());
        for (int i = 0; i < keys.size(); i++) {
            String k = keys.get(i);
            if ("_id".equals(k)) {
                out.add(hit.docId == null ? "" : hit.docId);
            } else if ("_score".equals(k)) {
                double s = hit.score == null ? 0.0 : hit.score;
                out.add(Documents.formatDouble("_score", s));
            } else {
                String found = "";
                if (hit.fields != null) {
                    for (WireModels.V1Field f : hit.fields) {
                        if (f != null && k.equals(f.name)) {
                            boolean desc = i < descending.size() && Boolean.TRUE.equals(descending.get(i));
                            found = sortValueOf(f.value == null ? "" : f.value, desc);
                            break;
                        }
                    }
                }
                out.add(found);
            }
        }
        return out;
    }

    private static String sortKey(@Nullable Map<String, Object> entry) {
        if (entry == null || entry.size() != 1) {
            throw new KoshaConfigException(
                    "search_all: a sort entry must name exactly one field, got " + entry);
        }
        return entry.keySet().iterator().next();
    }

    private static boolean isDescending(Map<String, Object> entry, String key) {
        Object spec = entry.get(key);
        if (spec instanceof Map<?, ?> map) {
            return "desc".equals(map.get("order"));
        }
        return false;
    }

    private static WireModels.KoshaServiceSearchBody cloneRequest(WireModels.KoshaServiceSearchBody req) {
        try {
            byte[] bytes = Json.MAPPER.writeValueAsBytes(req);
            return Json.MAPPER.readValue(bytes, WireModels.KoshaServiceSearchBody.class);
        } catch (IOException e) {
            throw new KoshaConfigException("cloning search_all request: " + e.getMessage(), e);
        }
    }
}
