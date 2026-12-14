package com.decoverai.kosha;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.Map;
import org.jspecify.annotations.Nullable;

/**
 * Base unchecked exception for all Kosha SDK errors ({@code clients/SDK.md}).
 *
 * <p>Carries structured server error metadata when a call reached the server
 * (HTTP status, stable {@code code}, {@code retryable}, {@code retryAfterMs},
 * {@code requestId}, {@code details}, {@code attempts}, and {@code rawBody}).
 */
public class KoshaException extends RuntimeException {
    private static final TypeReference<Map<String, Object>> MAP_TYPE = new TypeReference<>() {};

    private final int status;
    private final String code;
    private final boolean retryable;
    private final @Nullable Long retryAfterMs;
    private final String requestId;
    private final @Nullable Map<String, Object> details;
    private final int attempts;
    private final byte[] rawBody;

    public KoshaException(
            String message,
            int status,
            String code,
            boolean retryable,
            @Nullable Long retryAfterMs,
            String requestId,
            @Nullable Map<String, Object> details,
            int attempts,
            byte @Nullable [] rawBody,
            @Nullable Throwable cause) {
        super(message, cause);
        this.status = status;
        this.code = code;
        this.retryable = retryable;
        this.retryAfterMs = retryAfterMs;
        this.requestId = requestId;
        this.details = details == null ? null : Collections.unmodifiableMap(details);
        this.attempts = attempts;
        this.rawBody = rawBody == null ? new byte[0] : Arrays.copyOf(rawBody, rawBody.length);
    }

    /**
     * Parses a non-2xx HTTP response into a {@link KoshaException}.
     */
    public static KoshaException fromResponse(
            int status,
            @Nullable String requestIdHeader,
            byte[] body,
            @Nullable Duration retryAfter,
            int attempts) {
        String code = "unknown";
        String serverMsg = "HTTP " + status;
        boolean retryable = false;
        String requestId = "";
        Map<String, Object> details = null;

        if (body.length > 0) {
            try {
                JsonNode root = Json.MAPPER.readTree(body);
                if (root != null && root.isObject()) {
                    JsonNode codeNode = root.get("code");
                    JsonNode reasonNode = root.get("reason");
                    if (codeNode != null && codeNode.isTextual() && !codeNode.asText().isEmpty()) {
                        code = codeNode.asText();
                    } else if (reasonNode != null && reasonNode.isTextual() && !reasonNode.asText().isEmpty()) {
                        code = reasonNode.asText();
                    }
                    JsonNode errorNode = root.get("error");
                    if (errorNode != null && errorNode.isTextual() && !errorNode.asText().isEmpty()) {
                        serverMsg = errorNode.asText();
                    }
                    JsonNode retryableNode = root.get("retryable");
                    if (retryableNode != null && retryableNode.isBoolean()) {
                        retryable = retryableNode.asBoolean();
                    }
                    JsonNode ridNode = root.get("request_id");
                    if (ridNode != null && ridNode.isTextual() && !ridNode.asText().isEmpty()) {
                        requestId = ridNode.asText();
                    }
                    JsonNode detailsNode = root.get("details");
                    if (detailsNode != null && detailsNode.isObject()) {
                        details = Json.MAPPER.convertValue(detailsNode, MAP_TYPE);
                    }
                }
            } catch (Exception ignored) {
                // Non-JSON error body; keep fallback fields.
            }
        }
        if (requestId.isEmpty() && requestIdHeader != null && !requestIdHeader.isEmpty()) {
            requestId = requestIdHeader;
        }
        Long retryAfterMs = retryAfter == null ? null : retryAfter.toMillis();
        String formatted = "kosha: HTTP " + status + " " + code + ": " + serverMsg;
        return new KoshaException(
                formatted,
                status,
                code,
                retryable,
                retryAfterMs,
                requestId,
                details,
                attempts,
                body,
                null);
    }

    /** Conformance error kind: {@code "http"}, {@code "transport"}, or {@code "config"}. */
    public String kind() {
        return "http";
    }

    /** HTTP status code, or {@code 0} when no HTTP response was received. */
    public int status() {
        return status;
    }

    /** Stable machine-readable server error code, or {@code "unknown"}. */
    public String code() {
        return code;
    }

    /** Whether the server marked this error retryable. */
    public boolean retryable() {
        return retryable;
    }

    /** Server-requested retry delay in milliseconds, if any. */
    public @Nullable Long retryAfterMs() {
        return retryAfterMs;
    }

    /** Request ID from the response body or {@code X-Request-Id} header, or empty string. */
    public String requestId() {
        return requestId;
    }

    /** Structured server error details map, if present. */
    public @Nullable Map<String, Object> details() {
        return details;
    }

    /** Total number of HTTP attempts made before giving up. */
    public int attempts() {
        return attempts;
    }

    /** Raw HTTP response body bytes (empty if none). */
    public byte[] rawBody() {
        return Arrays.copyOf(rawBody, rawBody.length);
    }

    public boolean isInvalidArgument() {
        return status == 400 || status == 422;
    }

    public boolean isUnauthenticated() {
        return status == 401;
    }

    public boolean isPermissionDenied() {
        return status == 403;
    }

    public boolean isNotFound() {
        return status == 404;
    }

    public boolean isConflict() {
        return status == 409;
    }

    public boolean isGone() {
        return status == 410;
    }

    public boolean isPayloadTooLarge() {
        return status == 413;
    }

    public boolean isRateLimited() {
        return status == 429;
    }

    public boolean isUnavailable() {
        return status == 503 || status == 504;
    }

    public boolean isInternal() {
        return status == 500 || status == 502;
    }
}
