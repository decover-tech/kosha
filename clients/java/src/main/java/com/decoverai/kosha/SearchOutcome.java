package com.decoverai.kosha;

import org.jspecify.annotations.Nullable;

/**
 * Outcome of one query in {@link Namespace#searchMany}, returned in input order
 * with per-query error isolation.
 */
public final class SearchOutcome {
    private final int index;
    private final @Nullable SearchResult result;
    private final @Nullable KoshaException error;

    private SearchOutcome(int index, @Nullable SearchResult result, @Nullable KoshaException error) {
        this.index = index;
        this.result = result;
        this.error = error;
    }

    static SearchOutcome ok(int index, SearchResult result) {
        return new SearchOutcome(index, result, null);
    }

    static SearchOutcome failed(int index, KoshaException error) {
        return new SearchOutcome(index, null, error);
    }

    public int index() {
        return index;
    }

    public boolean isOk() {
        return error == null;
    }

    public boolean isError() {
        return error != null;
    }

    public @Nullable SearchResult result() {
        return result;
    }

    public @Nullable KoshaException error() {
        return error;
    }

    /** Returns the {@link SearchResult}, or throws {@link #error()} if this query failed. */
    public SearchResult getOrThrow() {
        if (error != null) {
            throw error;
        }
        if (result == null) {
            throw new IllegalStateException("SearchOutcome has neither result nor error");
        }
        return result;
    }
}
