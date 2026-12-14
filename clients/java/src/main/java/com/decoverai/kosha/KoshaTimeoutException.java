package com.decoverai.kosha;

import org.jspecify.annotations.Nullable;

/**
 * Thrown when a request exceeds its per-attempt timeout.
 */
public class KoshaTimeoutException extends KoshaException {
    private final String method;
    private final String path;

    public KoshaTimeoutException(
            String method,
            String path,
            String message,
            int attempts,
            @Nullable Throwable cause) {
        super(
                "kosha: " + method + " " + path + " timed out: " + message,
                0,
                "timeout",
                false,
                null,
                "",
                null,
                attempts,
                null,
                cause);
        this.method = method;
        this.path = path;
    }

    public String method() {
        return method;
    }

    public String path() {
        return path;
    }

    @Override
    public String kind() {
        return "transport";
    }
}
