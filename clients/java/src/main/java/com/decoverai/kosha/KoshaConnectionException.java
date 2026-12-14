package com.decoverai.kosha;

import org.jspecify.annotations.Nullable;

/**
 * Thrown when a request fails at the transport layer (DNS failure, connection
 * refused, TLS handshake error, connection reset, or interrupted call).
 */
public class KoshaConnectionException extends KoshaException {
    private final String method;
    private final String path;

    public KoshaConnectionException(
            String method,
            String path,
            String message,
            int attempts,
            @Nullable Throwable cause) {
        super(
                "kosha: " + method + " " + path + " failed: " + message,
                0,
                "connection",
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
