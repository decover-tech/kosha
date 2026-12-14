package com.decoverai.kosha;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import org.jspecify.annotations.Nullable;

/**
 * Normative Kosha SDK retry policy ({@code clients/conformance/RETRY.md}).
 */
public final class RetryPolicy {
    public static final int DEFAULT_MAX_ATTEMPTS = 3;
    public static final Duration DEFAULT_BASE_DELAY = Duration.ofMillis(250);
    public static final Duration DEFAULT_MAX_DELAY = Duration.ofSeconds(8);
    public static final Duration DEFAULT_MAX_RETRY_AFTER = Duration.ofSeconds(30);
    public static final Duration DEFAULT_TOTAL_BUDGET = Duration.ofSeconds(60);

    private static final Set<String> IDEMPOTENT_NS_POST_ACTIONS = Set.of(
            "search", "exists", "documents", "replace", "delete", "flush");

    private static final DateTimeFormatter RFC_850_FORMATTER = new DateTimeFormatterBuilder()
            .parseCaseInsensitive()
            .appendPattern("EEEE, dd-MMM-yy HH:mm:ss zzz")
            .toFormatter(Locale.US);

    private static final DateTimeFormatter ASCTIME_FORMATTER = new DateTimeFormatterBuilder()
            .parseCaseInsensitive()
            .appendPattern("EEE MMM ")
            .padNext(2)
            .appendPattern("d HH:mm:ss yyyy")
            .toFormatter(Locale.US)
            .withZone(ZoneOffset.UTC);

    private final int maxAttempts;
    private final Duration baseDelay;
    private final Duration maxDelay;
    private final Duration maxRetryAfter;
    private final Duration totalBudget;

    private RetryPolicy(Builder builder) {
        if (builder.maxAttempts < 1) {
            throw new KoshaConfigException("retry maxAttempts must be >= 1");
        }
        this.maxAttempts = builder.maxAttempts;
        this.baseDelay = builder.baseDelay;
        this.maxDelay = builder.maxDelay;
        this.maxRetryAfter = builder.maxRetryAfter;
        this.totalBudget = builder.totalBudget;
    }

    public static RetryPolicy defaults() {
        return builder().build();
    }

    public static Builder builder() {
        return new Builder();
    }

    /** Total attempts including the first ({@code 1} disables retries). Default: 3. */
    public int maxAttempts() {
        return maxAttempts;
    }

    /** Full-jitter exponential backoff base delay. Default: 250 ms. */
    public Duration baseDelay() {
        return baseDelay;
    }

    /** Full-jitter exponential backoff cap. Default: 8 s. */
    public Duration maxDelay() {
        return maxDelay;
    }

    /** Longest server-requested retry delay honoured before immediate abort. Default: 30 s. */
    public Duration maxRetryAfter() {
        return maxRetryAfter;
    }

    /** Wall-clock budget across attempts before giving up prior to sleeping. Default: 60 s. */
    public Duration totalBudget() {
        return totalBudget;
    }

    /**
     * Reports whether replaying {@code method} + {@code path} cannot apply a write twice
     * ({@code clients/conformance/RETRY.md}).
     */
    public static boolean isIdempotent(String method, String path) {
        String m = method.toUpperCase(Locale.ROOT);
        if (m.equals("GET") || m.equals("HEAD")) {
            return true;
        }
        int q = path.indexOf('?');
        String clean = q >= 0 ? path.substring(0, q) : path;
        List<String> parts = new ArrayList<>();
        for (String p : clean.split("/")) {
            if (!p.isEmpty()) {
                parts.add(p);
            }
        }
        if (parts.size() < 2 || !parts.get(0).equals("v1") || !parts.get(1).equals("namespaces")) {
            return false;
        }
        if (m.equals("DELETE")) {
            return parts.size() == 3;
        }
        if (m.equals("POST") && parts.size() == 4) {
            return IDEMPOTENT_NS_POST_ACTIONS.contains(parts.get(3));
        }
        return false;
    }

    /**
     * Applies {@code RETRY.md} rules 1 and 2 to an HTTP error response.
     *
     * @param replaySafe {@code idempotent || retryNonIdempotent}
     */
    static boolean shouldRetryResponse(int status, byte[] body, boolean idempotent, boolean replaySafe) {
        if (body.length > 0) {
            try {
                JsonNode root = Json.MAPPER.readTree(body);
                if (root != null && root.isObject()) {
                    JsonNode details = root.get("details");
                    if (details != null && details.isObject()) {
                        JsonNode outcome = details.get("outcome");
                        if (outcome != null && outcome.isTextual() && "unknown".equals(outcome.asText())) {
                            return replaySafe;
                        }
                    }
                    JsonNode retryable = root.get("retryable");
                    if (retryable != null && retryable.isBoolean()) {
                        return retryable.asBoolean();
                    }
                }
            } catch (Exception ignored) {
                // Non-JSON body; fall through to HTTP status rules.
            }
        }
        return switch (status) {
            case 429, 503 -> true;
            case 502, 504 -> idempotent;
            default -> false;
        };
    }

    /**
     * Extracts the server-requested delay: body {@code retry_after_ms} first, else the
     * {@code Retry-After} header (delta-seconds or HTTP-date).
     */
    static @Nullable Duration serverDelay(byte[] body, @Nullable String retryAfterHeader, Instant now) {
        if (body.length > 0) {
            try {
                JsonNode root = Json.MAPPER.readTree(body);
                if (root != null && root.isObject()) {
                    JsonNode ra = root.get("retry_after_ms");
                    if (ra != null && ra.isNumber()) {
                        if (ra.isIntegralNumber()) {
                            long ms = ra.asLong();
                            if (ms >= 0) {
                                return Duration.ofMillis(ms);
                            }
                        } else {
                            double ms = ra.asDouble();
                            if (Double.isFinite(ms) && ms >= 0.0) {
                                return Duration.ofNanos(Math.round(ms * 1_000_000.0));
                            }
                        }
                    }
                }
            } catch (Exception ignored) {
                // Non-JSON body; fall back to Retry-After header.
            }
        }
        if (retryAfterHeader != null) {
            return parseRetryAfter(retryAfterHeader, now);
        }
        return null;
    }

    /**
     * Parses an HTTP {@code Retry-After} header as delta-seconds or HTTP-date.
     */
    public static @Nullable Duration parseRetryAfter(String value, Instant now) {
        String trimmed = value.trim();
        if (trimmed.isEmpty()) {
            return null;
        }
        boolean allDigits = true;
        for (int i = 0; i < trimmed.length(); i++) {
            if (!Character.isDigit(trimmed.charAt(i))) {
                allDigits = false;
                break;
            }
        }
        if (allDigits) {
            try {
                long secs = Long.parseLong(trimmed);
                return Duration.ofSeconds(secs);
            } catch (NumberFormatException ignored) {
                return null;
            }
        }
        Instant parsed = parseHttpDate(trimmed);
        if (parsed != null) {
            Duration diff = Duration.between(now, parsed);
            return diff.isNegative() ? Duration.ZERO : diff;
        }
        return null;
    }

    private static @Nullable Instant parseHttpDate(String text) {
        try {
            return ZonedDateTime.parse(text, DateTimeFormatter.RFC_1123_DATE_TIME).toInstant();
        } catch (DateTimeParseException ignored) {
            // Try RFC 850.
        }
        try {
            return ZonedDateTime.parse(text, RFC_850_FORMATTER).toInstant();
        } catch (DateTimeParseException ignored) {
            // Try ANSI C asctime.
        }
        try {
            return ZonedDateTime.parse(text, ASCTIME_FORMATTER).toInstant();
        } catch (DateTimeParseException ignored) {
            return null;
        }
    }

    /** Adds 0..100 ms of uniform jitter to a server-specified delay ({@code RETRY.md}). */
    static Duration withServerJitter(Duration delay) {
        long jitterMs = ThreadLocalRandom.current().nextInt(100);
        return delay.plusMillis(jitterMs);
    }

    /** Computes full-jitter backoff: {@code rand(0, min(maxDelay, baseDelay * 2^retry))}. */
    Duration backoff(int retryIndex) {
        int shift = Math.min(Math.max(retryIndex, 0), 30);
        long baseNanos = Math.max(0L, baseDelay.toNanos());
        long maxNanos = Math.max(0L, maxDelay.toNanos());
        long factor = 1L << shift;
        long scaled;
        if (baseNanos == 0L) {
            scaled = 0L;
        } else if (baseNanos > maxNanos / factor) {
            scaled = maxNanos;
        } else {
            scaled = Math.min(maxNanos, baseNanos * factor);
        }
        if (scaled <= 0L) {
            return Duration.ZERO;
        }
        return Duration.ofNanos(ThreadLocalRandom.current().nextLong(scaled));
    }

    public static final class Builder {
        private int maxAttempts = DEFAULT_MAX_ATTEMPTS;
        private Duration baseDelay = DEFAULT_BASE_DELAY;
        private Duration maxDelay = DEFAULT_MAX_DELAY;
        private Duration maxRetryAfter = DEFAULT_MAX_RETRY_AFTER;
        private Duration totalBudget = DEFAULT_TOTAL_BUDGET;

        private Builder() {}

        public Builder maxAttempts(int maxAttempts) {
            this.maxAttempts = maxAttempts;
            return this;
        }

        public Builder baseDelay(Duration baseDelay) {
            this.baseDelay = baseDelay;
            return this;
        }

        public Builder maxDelay(Duration maxDelay) {
            this.maxDelay = maxDelay;
            return this;
        }

        public Builder maxRetryAfter(Duration maxRetryAfter) {
            this.maxRetryAfter = maxRetryAfter;
            return this;
        }

        public Builder totalBudget(Duration totalBudget) {
            this.totalBudget = totalBudget;
            return this;
        }

        public RetryPolicy build() {
            return new RetryPolicy(this);
        }
    }
}
