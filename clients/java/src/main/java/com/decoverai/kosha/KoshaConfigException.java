package com.decoverai.kosha;

import org.jspecify.annotations.Nullable;

/**
 * Thrown for invalid client configuration or invalid method arguments before
 * any HTTP request is sent.
 */
public class KoshaConfigException extends KoshaException {
    public KoshaConfigException(String message) {
        this(message, null);
    }

    public KoshaConfigException(String message, @Nullable Throwable cause) {
        super("kosha: " + message, 0, "config", false, null, "", null, 0, null, cause);
    }

    @Override
    public String kind() {
        return "config";
    }
}
