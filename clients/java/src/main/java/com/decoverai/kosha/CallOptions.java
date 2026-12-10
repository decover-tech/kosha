package com.decoverai.kosha;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import org.jspecify.annotations.Nullable;

/**
 * Per-call overrides for retries, timeout, and extra HTTP headers.
 */
public final class CallOptions {
    private static final CallOptions EMPTY = builder().build();

    private final @Nullable Integer maxAttempts;
    private final @Nullable Duration timeout;
    private final boolean retryNonIdempotent;
    private final List<Map.Entry<String, String>> headers;

    private CallOptions(Builder builder) {
        this.maxAttempts = builder.maxAttempts;
        this.timeout = builder.timeout;
        this.retryNonIdempotent = builder.retryNonIdempotent;
        this.headers = Collections.unmodifiableList(new ArrayList<>(builder.headers));
    }

    public static CallOptions defaults() {
        return EMPTY;
    }

    public static Builder builder() {
        return new Builder();
    }

    public @Nullable Integer maxAttempts() {
        return maxAttempts;
    }

    public @Nullable Duration timeout() {
        return timeout;
    }

    public boolean retryNonIdempotent() {
        return retryNonIdempotent;
    }

    public List<Map.Entry<String, String>> headers() {
        return headers;
    }

    public static final class Builder {
        private @Nullable Integer maxAttempts;
        private @Nullable Duration timeout;
        private boolean retryNonIdempotent;
        private final List<Map.Entry<String, String>> headers = new ArrayList<>();

        private Builder() {}

        public Builder maxAttempts(int maxAttempts) {
            this.maxAttempts = maxAttempts;
            return this;
        }

        public Builder timeout(Duration timeout) {
            this.timeout = timeout;
            return this;
        }

        public Builder retryNonIdempotent(boolean retryNonIdempotent) {
            this.retryNonIdempotent = retryNonIdempotent;
            return this;
        }

        public Builder header(String name, String value) {
            this.headers.add(Map.entry(name, value));
            return this;
        }

        public CallOptions build() {
            return new CallOptions(this);
        }
    }
}
