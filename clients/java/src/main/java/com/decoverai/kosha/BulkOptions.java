package com.decoverai.kosha;

/**
 * Configuration for {@link NativeNamespace#bulkIndex} and {@link Namespace#bulkUpsert}.
 */
public final class BulkOptions {
    public static final int DEFAULT_MAX_DOCS_PER_BATCH = 500;
    public static final int DEFAULT_MAX_BYTES_PER_BATCH = 8 << 20;
    public static final int DEFAULT_CONCURRENCY = 2;

    /** Behavior when a batch fails. */
    public enum OnError {
        /** Stop dispatching new batches on first failure and throw {@link BulkException}. */
        STOP,
        /** Record failed batches in {@link BulkResult#failures()} and keep dispatching. */
        CONTINUE
    }

    private final int maxDocsPerBatch;
    private final int maxBytesPerBatch;
    private final int concurrency;
    private final OnError onError;

    private BulkOptions(Builder builder) {
        this.maxDocsPerBatch = builder.maxDocsPerBatch > 0 ? builder.maxDocsPerBatch : DEFAULT_MAX_DOCS_PER_BATCH;
        this.maxBytesPerBatch = builder.maxBytesPerBatch > 0 ? builder.maxBytesPerBatch : DEFAULT_MAX_BYTES_PER_BATCH;
        this.concurrency = builder.concurrency > 0 ? builder.concurrency : DEFAULT_CONCURRENCY;
        this.onError = builder.onError != null ? builder.onError : OnError.STOP;
    }

    public static BulkOptions defaults() {
        return builder().build();
    }

    public static Builder builder() {
        return new Builder();
    }

    public int maxDocsPerBatch() {
        return maxDocsPerBatch;
    }

    public int maxBytesPerBatch() {
        return maxBytesPerBatch;
    }

    public int concurrency() {
        return concurrency;
    }

    public OnError onError() {
        return onError;
    }

    public boolean continueOnError() {
        return onError == OnError.CONTINUE;
    }

    public static final class Builder {
        private int maxDocsPerBatch = DEFAULT_MAX_DOCS_PER_BATCH;
        private int maxBytesPerBatch = DEFAULT_MAX_BYTES_PER_BATCH;
        private int concurrency = DEFAULT_CONCURRENCY;
        private OnError onError = OnError.STOP;

        private Builder() {}

        public Builder maxDocsPerBatch(int maxDocsPerBatch) {
            this.maxDocsPerBatch = maxDocsPerBatch;
            return this;
        }

        public Builder maxBytesPerBatch(int maxBytesPerBatch) {
            this.maxBytesPerBatch = maxBytesPerBatch;
            return this;
        }

        public Builder concurrency(int concurrency) {
            this.concurrency = concurrency;
            return this;
        }

        public Builder onError(OnError onError) {
            this.onError = onError;
            return this;
        }

        public Builder continueOnError(boolean continueOnError) {
            this.onError = continueOnError ? OnError.CONTINUE : OnError.STOP;
            return this;
        }

        public BulkOptions build() {
            return new BulkOptions(this);
        }
    }
}
