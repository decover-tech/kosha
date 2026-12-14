package com.decoverai.kosha;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.jspecify.annotations.Nullable;

/**
 * Options shaping a hybrid lexical + kNN search ({@link Namespace#hybridSearch}).
 */
public final class HybridOptions {
    private static final HybridOptions EMPTY = builder().build();

    private final @Nullable List<Double> vector;
    private final @Nullable String semanticText;
    private final int k;
    private final @Nullable Integer limit;
    private final @Nullable Map<String, Object> filter;
    private final @Nullable List<String> select;
    private final @Nullable Map<String, Object> rerank;
    private final @Nullable Integer rankConstant;
    private final @Nullable Consistency consistency;

    private HybridOptions(Builder builder) {
        this.vector = builder.vector == null ? null : List.copyOf(builder.vector);
        this.semanticText = builder.semanticText;
        this.k = builder.k;
        this.limit = builder.limit;
        this.filter = builder.filter == null ? null : Collections.unmodifiableMap(new LinkedHashMap<>(builder.filter));
        this.select = builder.select == null ? null : List.copyOf(builder.select);
        this.rerank = builder.rerank == null ? null : Collections.unmodifiableMap(new LinkedHashMap<>(builder.rerank));
        this.rankConstant = builder.rankConstant;
        this.consistency = builder.consistency;
    }

    public static HybridOptions defaults() {
        return EMPTY;
    }

    public static Builder builder() {
        return new Builder();
    }

    public @Nullable List<Double> vector() {
        return vector;
    }

    public @Nullable String semanticText() {
        return semanticText;
    }

    public int k() {
        return k;
    }

    public @Nullable Integer limit() {
        return limit;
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

    public @Nullable Integer rankConstant() {
        return rankConstant;
    }

    public @Nullable Consistency consistency() {
        return consistency;
    }

    public static final class Builder {
        private @Nullable List<Double> vector;
        private @Nullable String semanticText;
        private int k = 50;
        private @Nullable Integer limit;
        private @Nullable Map<String, Object> filter;
        private @Nullable List<String> select;
        private @Nullable Map<String, Object> rerank;
        private @Nullable Integer rankConstant;
        private @Nullable Consistency consistency;

        private Builder() {}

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

        public Builder semanticText(@Nullable String semanticText) {
            this.semanticText = semanticText;
            return this;
        }

        public Builder k(int k) {
            this.k = k;
            return this;
        }

        public Builder limit(int limit) {
            this.limit = limit;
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

        public Builder rankConstant(int rankConstant) {
            this.rankConstant = rankConstant;
            return this;
        }

        public Builder consistency(@Nullable Consistency consistency) {
            this.consistency = consistency;
            return this;
        }

        public HybridOptions build() {
            return new HybridOptions(this);
        }
    }
}
