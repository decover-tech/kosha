package com.decoverai.kosha;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.jspecify.annotations.Nullable;

/**
 * Normalized search response ({@code clients/SDK.md}).
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public final class SearchResult {
    @JsonProperty("hits")
    private final List<SearchHit> hits;

    @JsonProperty("total")
    private final long total;

    @JsonProperty("total_exact")
    private final boolean totalExact;

    @JsonProperty("aggregations")
    private final @Nullable Map<String, Object> aggregations;

    @JsonProperty("diagnostics")
    private final SearchDiagnostics diagnostics;

    public SearchResult(
            List<SearchHit> hits,
            long total,
            boolean totalExact,
            @Nullable Map<String, Object> aggregations,
            SearchDiagnostics diagnostics) {
        this.hits = List.copyOf(hits);
        this.total = total;
        this.totalExact = totalExact;
        this.aggregations = aggregations == null ? null : Collections.unmodifiableMap(aggregations);
        this.diagnostics = diagnostics;
    }

    public List<SearchHit> hits() {
        return hits;
    }

    public long total() {
        return total;
    }

    /** {@code false} when {@link #total()} is a lower bound (capped by the server). */
    public boolean totalExact() {
        return totalExact;
    }

    public @Nullable Map<String, Object> aggregations() {
        return aggregations;
    }

    public SearchDiagnostics diagnostics() {
        return diagnostics;
    }

    @Override
    public boolean equals(@Nullable Object o) {
        if (this == o) return true;
        if (!(o instanceof SearchResult that)) return false;
        return total == that.total
                && totalExact == that.totalExact
                && Objects.equals(hits, that.hits)
                && Objects.equals(aggregations, that.aggregations)
                && Objects.equals(diagnostics, that.diagnostics);
    }

    @Override
    public int hashCode() {
        return Objects.hash(hits, total, totalExact, aggregations, diagnostics);
    }
}
