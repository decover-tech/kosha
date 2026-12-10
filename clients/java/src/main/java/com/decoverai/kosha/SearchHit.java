package com.decoverai.kosha;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.jspecify.annotations.Nullable;

/**
 * One normalized search hit ({@code clients/SDK.md}): user fields live in
 * {@link #document()}, while scores and metadata remain separate.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public final class SearchHit {
    @JsonProperty("id")
    private final String id;

    @JsonProperty("score")
    private final @Nullable Double score;

    @JsonProperty("document")
    private final Map<String, Object> document;

    @JsonProperty("highlight")
    private final @Nullable Map<String, List<String>> highlight;

    @JsonProperty("rank_details")
    private final @Nullable Map<String, Object> rankDetails;

    @JsonProperty("fused_score")
    private final @Nullable Double fusedScore;

    @JsonProperty("rerank_score")
    private final @Nullable Double rerankScore;

    @JsonProperty("sort")
    private final @Nullable List<Object> sort;

    public SearchHit(
            String id,
            @Nullable Double score,
            Map<String, Object> document,
            @Nullable Map<String, List<String>> highlight,
            @Nullable Map<String, Object> rankDetails,
            @Nullable Double fusedScore,
            @Nullable Double rerankScore,
            @Nullable List<Object> sort) {
        this.id = id;
        this.score = score;
        this.document = Collections.unmodifiableMap(document);
        this.highlight = highlight == null ? null : Collections.unmodifiableMap(highlight);
        this.rankDetails = rankDetails == null ? null : Collections.unmodifiableMap(rankDetails);
        this.fusedScore = fusedScore;
        this.rerankScore = rerankScore;
        this.sort = sort == null ? null : Collections.unmodifiableList(sort);
    }

    public String id() {
        return id;
    }

    public @Nullable Double score() {
        return score;
    }

    public Map<String, Object> document() {
        return document;
    }

    public @Nullable Map<String, List<String>> highlight() {
        return highlight;
    }

    public @Nullable Map<String, Object> rankDetails() {
        return rankDetails;
    }

    public @Nullable Double fusedScore() {
        return fusedScore;
    }

    public @Nullable Double rerankScore() {
        return rerankScore;
    }

    public @Nullable List<Object> sort() {
        return sort;
    }

    @Override
    public boolean equals(@Nullable Object o) {
        if (this == o) return true;
        if (!(o instanceof SearchHit that)) return false;
        return Objects.equals(id, that.id)
                && Objects.equals(score, that.score)
                && Objects.equals(document, that.document)
                && Objects.equals(highlight, that.highlight)
                && Objects.equals(rankDetails, that.rankDetails)
                && Objects.equals(fusedScore, that.fusedScore)
                && Objects.equals(rerankScore, that.rerankScore)
                && Objects.equals(sort, that.sort);
    }

    @Override
    public int hashCode() {
        return Objects.hash(id, score, document, highlight, rankDetails, fusedScore, rerankScore, sort);
    }
}
