package com.decoverai.kosha;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import org.jspecify.annotations.Nullable;

/**
 * Correctness and degradation signals surfaced by a Kosha search request ({@code clients/SDK.md}).
 */
@JsonIgnoreProperties(ignoreUnknown = true)
@JsonInclude(JsonInclude.Include.NON_NULL)
public final class SearchDiagnostics {
    @JsonProperty("consistency_fallback")
    private final @Nullable String consistencyFallback;

    @JsonProperty("exhaustive_search_count")
    private final @Nullable Long exhaustiveSearchCount;

    @JsonProperty("knn_degraded_segments")
    private final @Nullable Long knnDegradedSegments;

    @JsonProperty("knn_filtered_candidates")
    private final @Nullable Long knnFilteredCandidates;

    @JsonProperty("knn_mode")
    private final @Nullable String knnMode;

    @JsonProperty("prefix_expansions_truncated")
    private final @Nullable Boolean prefixExpansionsTruncated;

    @JsonProperty("rerank_degraded")
    private final @Nullable Boolean rerankDegraded;

    @JsonProperty("rerank_degraded_reason")
    private final @Nullable String rerankDegradedReason;

    @JsonProperty("timings")
    private final @Nullable Map<String, Object> timings;

    public SearchDiagnostics(
            @Nullable String consistencyFallback,
            @Nullable Long exhaustiveSearchCount,
            @Nullable Long knnDegradedSegments,
            @Nullable Long knnFilteredCandidates,
            @Nullable String knnMode,
            @Nullable Boolean prefixExpansionsTruncated,
            @Nullable Boolean rerankDegraded,
            @Nullable String rerankDegradedReason,
            @Nullable Map<String, Object> timings) {
        this.consistencyFallback = consistencyFallback;
        this.exhaustiveSearchCount = exhaustiveSearchCount;
        this.knnDegradedSegments = knnDegradedSegments;
        this.knnFilteredCandidates = knnFilteredCandidates;
        this.knnMode = knnMode;
        this.prefixExpansionsTruncated = prefixExpansionsTruncated;
        this.rerankDegraded = rerankDegraded;
        this.rerankDegradedReason = rerankDegradedReason;
        this.timings = timings == null ? null : Collections.unmodifiableMap(timings);
    }

    public static SearchDiagnostics empty() {
        return new SearchDiagnostics(null, null, null, null, null, null, null, null, null);
    }

    public @Nullable String consistencyFallback() {
        return consistencyFallback;
    }

    public @Nullable Long exhaustiveSearchCount() {
        return exhaustiveSearchCount;
    }

    public @Nullable Long knnDegradedSegments() {
        return knnDegradedSegments;
    }

    public @Nullable Long knnFilteredCandidates() {
        return knnFilteredCandidates;
    }

    public @Nullable String knnMode() {
        return knnMode;
    }

    public @Nullable Boolean prefixExpansionsTruncated() {
        return prefixExpansionsTruncated;
    }

    public @Nullable Boolean rerankDegraded() {
        return rerankDegraded;
    }

    public @Nullable String rerankDegradedReason() {
        return rerankDegradedReason;
    }

    public @Nullable Map<String, Object> timings() {
        return timings;
    }

    @Override
    public boolean equals(@Nullable Object o) {
        if (this == o) return true;
        if (!(o instanceof SearchDiagnostics that)) return false;
        return Objects.equals(consistencyFallback, that.consistencyFallback)
                && Objects.equals(exhaustiveSearchCount, that.exhaustiveSearchCount)
                && Objects.equals(knnDegradedSegments, that.knnDegradedSegments)
                && Objects.equals(knnFilteredCandidates, that.knnFilteredCandidates)
                && Objects.equals(knnMode, that.knnMode)
                && Objects.equals(prefixExpansionsTruncated, that.prefixExpansionsTruncated)
                && Objects.equals(rerankDegraded, that.rerankDegraded)
                && Objects.equals(rerankDegradedReason, that.rerankDegradedReason)
                && Objects.equals(timings, that.timings);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                consistencyFallback,
                exhaustiveSearchCount,
                knnDegradedSegments,
                knnFilteredCandidates,
                knnMode,
                prefixExpansionsTruncated,
                rerankDegraded,
                rerankDegradedReason,
                timings);
    }
}
