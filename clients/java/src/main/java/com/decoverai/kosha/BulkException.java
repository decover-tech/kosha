package com.decoverai.kosha;

import org.jspecify.annotations.Nullable;

/**
 * Thrown when a bulk upsert/index stops on the first failed batch
 * ({@link BulkOptions.OnError#STOP}). Carries partial progress in {@link #result()}.
 */
public class BulkException extends KoshaException {
    private final BulkResult result;

    public BulkException(BulkResult result) {
        super(
                formatMessage(result),
                firstError(result) != null ? firstError(result).status() : 0,
                firstError(result) != null ? firstError(result).code() : "unknown",
                firstError(result) != null && firstError(result).retryable(),
                firstError(result) != null ? firstError(result).retryAfterMs() : null,
                firstError(result) != null ? firstError(result).requestId() : "",
                firstError(result) != null ? firstError(result).details() : null,
                firstError(result) != null ? firstError(result).attempts() : 0,
                firstError(result) != null ? firstError(result).rawBody() : null,
                firstError(result));
        this.result = result;
    }

    private static @Nullable KoshaException firstError(BulkResult result) {
        return result.failures().isEmpty() ? null : result.failures().get(0).error();
    }

    private static String formatMessage(BulkResult result) {
        if (result.failures().isEmpty()) {
            return "kosha: bulk index stopped";
        }
        BulkFailure first = result.failures().get(0);
        return "kosha: bulk index stopped: batch " + first.batchIndex() + " failed: " + first.error().getMessage();
    }

    public BulkResult result() {
        return result;
    }

    @Override
    public String kind() {
        KoshaException first = firstError(result);
        return first != null ? first.kind() : "http";
    }
}
