package com.decoverai.kosha;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.jspecify.annotations.Nullable;

/**
 * Options shaping a kNN semantic search ({@link Namespace#semanticSearch}).
 * Provide exactly one of {@code text} or {@code vector}.
 */
public final class SemanticOptions {
    private final @Nullable String text;
    private final @Nullable List<Double> vector;
    private final int k;
    private final @Nullable Integer numCandidates;
    private final @Nullable Map<String, Object> filter;
    private final @Nullable List<String> select;
    private final @Nullable Map<String, Object> rerank;
    private final @Nullable Consistency consistency;

    private SemanticOptions(Builder builder) {
        this.text = builder.text;
        this.vector = builder.vector == null ? null : List.copyOf(builder.vector);
        this.k = builder.k;
        this.numCandidates = builder.numCandidates;
        this.filter = builder.filter == null ? null : Collections.unmodifiableMap(new LinkedHashMap<>(builder.filter));
        this.select = builder.select == null ? null : List.copyOf(builder.select);
        this.rerank = builder.rerank == null ? null : Collections.unmodifiableMap(new LinkedHashMap<>(builder.rerank));
        this.consistency = builder.consistency;
    }

    public static Builder builder() {
        return new Builder();
    }

    public @Nullable String text() {
        return text;
    }

    public @Nullable List<Double> vector() {
        return vector;
    }

    public int k() {
        return k;
    }

    public @Nullable Integer numCandidates() {
        return numCandidates;
    }

    public @Nullable Map<String, Object> filter() {
        return filter;
    }

    public @Nullable List<String> select() {
        return select;
    }

    public @Nullable Map<String, Object> rerank() {
        return rerank;
    }

    public @Nullable Consistency consistency() {
        return consistency;
    }

    public static final class Builder {
        private @Nullable String text;
        private @Nullable List<Double> vector;
        private int k = 10;
        private @Nullable Integer numCandidates;
        private @Nullable Map<String, Object> filter;
        private @Nullable List<String> select;
        private @Nullable Map<String, Object> rerank;
        private @Nullable Consistency consistency;

        private Builder() {}

        public Builder text(@Nullable String text) {
            this.text = text;
            return this;
        }

        public Builder vector(@Nullable List<Double> vector) {
            this.vector = vector;
            return this;
        }

        public Builder vector(double... vector) {
            List<Double> list = new ArrayList<>(vector.length);
            for (double v : vector) {
                list.add(v);
            }
            this.vector = list;
            return this;
        }

        public Builder k(int k) {
            this.k = k;
            return this;
        }

        public Builder numCandidates(int numCandidates) {
            this.numCandidates = numCandidates;
            return this;
        }

        public Builder filter(@Nullable Map<String, Object> filter) {
            this.filter = filter;
            return this;
        }

        public Builder select(@Nullable List<String> select) {
            this.select = select;
            return this;
        }

        public Builder rerank(@Nullable Map<String, Object> rerank) {
            this.rerank = rerank;
            return this;
        }

        public Builder consistency(@Nullable Consistency consistency) {
            this.consistency = consistency;
            return this;
        }

        public SemanticOptions build() {
            return new SemanticOptions(this);
        }
    }
}
