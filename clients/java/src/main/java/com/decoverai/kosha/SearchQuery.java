package com.decoverai.kosha;

import org.jspecify.annotations.Nullable;

/**
 * One search query submitted to {@link Namespace#searchMany}.
 */
public final class SearchQuery {
    private final String text;
    private final SearchOptions options;

    public SearchQuery(String text, @Nullable SearchOptions options) {
        this.text = text == null ? "" : text;
        this.options = options == null ? SearchOptions.defaults() : options;
    }

    public static SearchQuery of(String text) {
        return new SearchQuery(text, SearchOptions.defaults());
    }

    public static SearchQuery of(String text, SearchOptions options) {
        return new SearchQuery(text, options);
    }

    public String text() {
        return text;
    }

    public SearchOptions options() {
        return options;
    }
}
