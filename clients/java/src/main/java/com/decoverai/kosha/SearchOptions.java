package com.decoverai.kosha;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.jspecify.annotations.Nullable;

/**
 * Options shaping a lexical search ({@link Namespace#search}) or cursor iteration
 * ({@link Namespace#iterate}).
 */
public final class SearchOptions {
    private static final SearchOptions EMPTY = builder().build();

    private final @Nullable Map<String, Object> filter;
    private final @Nullable List<String> fields;
    private final @Nullable List<String> select;
    private final @Nullable Integer limit;
    private final @Nullable Integer offset;
    private final List<String> sort;
    private final List<String> highlight;
    private final @Nullable String highlightPreTag;
    private final @Nullable String highlightPostTag;
    private final @Nullable QueryOperator operator;
    private final @Nullable Map<String, Object> rerank;
    private final @Nullable Consistency consistency;
    private final boolean exactTotal;
    private final boolean timings;

    private SearchOptions(Builder builder) {
        this.filter = builder.filter == null ? null : Collections.unmodifiableMap(new LinkedHashMap<>(builder.filter));
        this.fields = builder.fields == null ? null : List.copyOf(builder.fields);
        this.select = builder.select == null ? null : List.copyOf(builder.select);
        this.limit = builder.limit;
        this.offset = builder.offset;
        this.sort = List.copyOf(builder.sort);
        this.highlight = List.copyOf(builder.highlight);
        this.highlightPreTag = builder.highlightPreTag;
        this.highlightPostTag = builder.highlightPostTag;
        this.operator = builder.operator;
        this.rerank = builder.rerank == null ? null : Collections.unmodifiableMap(new LinkedHashMap<>(builder.rerank));
        this.consistency = builder.consistency;
        this.exactTotal = builder.exactTotal;
        this.timings = builder.timings;
    }

    public static SearchOptions defaults() {
        return EMPTY;
    }

    public static Builder builder() {
        return new Builder();
    }

    public Builder toBuilder() {
        Builder b = new Builder();
        b.filter = this.filter;
        b.fields = this.fields;
        b.select = this.select;
        b.limit = this.limit;
        b.offset = this.offset;
        b.sort = this.sort;
        b.highlight = this.highlight;
        b.highlightPreTag = this.highlightPreTag;
        b.highlightPostTag = this.highlightPostTag;
        b.operator = this.operator;
        b.rerank = this.rerank;
        b.consistency = this.consistency;
        b.exactTotal = this.exactTotal;
        b.timings = this.timings;
        return b;
    }

    public @Nullable Map<String, Object> filter() {
        return filter;
    }

    public @Nullable List<String> fields() {
        return fields;
    }

    public @Nullable List<String> select() {
        return select;
    }

    public @Nullable Integer limit() {
        return limit;
    }

    public @Nullable Integer offset() {
        return offset;
    }

    public List<String> sort() {
        return sort;
    }

    public List<String> highlight() {
        return highlight;
    }

    public @Nullable String highlightPreTag() {
        return highlightPreTag;
    }

    public @Nullable String highlightPostTag() {
        return highlightPostTag;
    }

    public boolean hasHighlightTags() {
        return highlightPreTag != null || highlightPostTag != null;
    }

    public @Nullable QueryOperator operator() {
        return operator;
    }

    public @Nullable Map<String, Object> rerank() {
        return rerank;
    }

    public @Nullable Consistency consistency() {
        return consistency;
    }

    public boolean exactTotal() {
        return exactTotal;
    }

    public boolean timings() {
        return timings;
    }

    public static final class Builder {
        private @Nullable Map<String, Object> filter;
        private @Nullable List<String> fields;
        private @Nullable List<String> select;
        private @Nullable Integer limit;
        private @Nullable Integer offset;
        private List<String> sort = List.of();
        private List<String> highlight = List.of();
        private @Nullable String highlightPreTag;
        private @Nullable String highlightPostTag;
        private @Nullable QueryOperator operator;
        private @Nullable Map<String, Object> rerank;
        private @Nullable Consistency consistency;
        private boolean exactTotal;
        private boolean timings;

        private Builder() {}

        public Builder filter(@Nullable Map<String, Object> filter) {
            this.filter = filter;
            return this;
        }

        public Builder fields(@Nullable List<String> fields) {
            this.fields = fields;
            return this;
        }

        public Builder fields(String... fields) {
            this.fields = List.of(fields);
            return this;
        }

        public Builder select(@Nullable List<String> select) {
            this.select = select;
            return this;
        }

        public Builder select(String... select) {
            this.select = List.of(select);
            return this;
        }

        public Builder limit(int limit) {
            this.limit = limit;
            return this;
        }

        public Builder offset(int offset) {
            this.offset = offset;
            return this;
        }

        public Builder sort(List<String> sort) {
            this.sort = sort;
            return this;
        }

        public Builder sort(String... sort) {
            this.sort = List.of(sort);
            return this;
        }

        public Builder highlight(List<String> highlight) {
            this.highlight = highlight;
            return this;
        }

        public Builder highlight(String... highlight) {
            this.highlight = List.of(highlight);
            return this;
        }

        public Builder highlightTags(String preTag, String postTag) {
            this.highlightPreTag = preTag;
            this.highlightPostTag = postTag;
            return this;
        }

        public Builder operator(@Nullable QueryOperator operator) {
            this.operator = operator;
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

        public Builder exactTotal(boolean exactTotal) {
            this.exactTotal = exactTotal;
            return this;
        }

        public Builder timings(boolean timings) {
            this.timings = timings;
            return this;
        }

        public SearchOptions build() {
            return new SearchOptions(this);
        }
    }
}
