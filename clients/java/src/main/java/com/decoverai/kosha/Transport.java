package com.decoverai.kosha;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.NullNode;
import java.io.IOException;
import java.net.ConnectException;
import java.net.NoRouteToHostException;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.net.UnknownHostException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.channels.UnresolvedAddressException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import javax.net.ssl.SSLHandshakeException;
import org.jspecify.annotations.Nullable;

/**
 * Internal JDK 17 {@link HttpClient} transport implementing {@code clients/conformance/RETRY.md}.
 */
final class Transport {
    static final String VERSION = "0.1.0";

    private final String baseUrl;
    private final boolean plainHttp;
    private final String apiKey;
    private final HttpClient httpClient;
    private final RetryPolicy retryPolicy;
    private final Duration timeout;
    private final List<Map.Entry<String, String>> defaultHeaders;
    private final String userAgent;

    Transport(
            String baseUrl,
            String apiKey,
            HttpClient httpClient,
            RetryPolicy retryPolicy,
            Duration timeout,
            List<Map.Entry<String, String>> defaultHeaders) {
        this.baseUrl = baseUrl;
        this.plainHttp = baseUrl.toLowerCase(Locale.ROOT).startsWith("http://");
        this.apiKey = apiKey;
        this.httpClient = httpClient;
        this.retryPolicy = retryPolicy;
        this.timeout = timeout;
        this.defaultHeaders = List.copyOf(defaultHeaders);
        this.userAgent = "kosha-java/" + VERSION
                + " (" + System.getProperty("os.name", "unknown")
                + "/" + System.getProperty("os.arch", "unknown")
                + "; Java " + System.getProperty("java.version", "17") + ")";
    }

    record RawResponse(int status, byte[] body, int attempts) {}

    <T> T request(
            String method,
            String path,
            @Nullable Object body,
            @Nullable CallOptions opts,
            Class<T> responseType) {
        RawResponse raw = requestRaw(method, path, body, opts);
        if (responseType == Void.class) {
            return responseType.cast(null);
        }
        try {
            return Json.MAPPER.readValue(raw.body(), responseType);
        } catch (IOException e) {
            throw invalidJson(raw, e);
        }
    }

    <T> T request(
            String method,
            String path,
            @Nullable Object body,
            @Nullable CallOptions opts,
            TypeReference<T> responseType) {
        RawResponse raw = requestRaw(method, path, body, opts);
        try {
            return Json.MAPPER.readValue(raw.body(), responseType);
        } catch (IOException e) {
            throw invalidJson(raw, e);
        }
    }

    JsonNode requestJson(
            String method,
            String path,
            @Nullable Object body,
            @Nullable CallOptions opts) {
        RawResponse raw = requestRaw(method, path, body, opts);
        if (raw.body().length == 0) {
            return NullNode.getInstance();
        }
        try {
            JsonNode node = Json.MAPPER.readTree(raw.body());
            return node == null ? NullNode.getInstance() : node;
        } catch (IOException e) {
            throw invalidJson(raw, e);
        }
    }

    void requestEmpty(
            String method,
            String path,
            @Nullable Object body,
            @Nullable CallOptions opts) {
        requestRaw(method, path, body, opts);
    }

    byte[] requestBytes(
            String method,
            String path,
            @Nullable Object body,
            @Nullable CallOptions opts) {
        return requestRaw(method, path, body, opts).body();
    }

    RawResponse requestRaw(
            String method,
            String path,
            @Nullable Object body,
            @Nullable CallOptions opts) {
        String upperMethod = method.toUpperCase(Locale.ROOT);
        int maxAttempts = opts != null && opts.maxAttempts() != null
                ? Math.max(1, opts.maxAttempts())
                : retryPolicy.maxAttempts();
        Duration effectiveTimeout = opts != null && opts.timeout() != null
                ? opts.timeout()
                : timeout;
        boolean retryNonIdempotent = opts != null && opts.retryNonIdempotent();

        // Serialize body once so retries replay the exact payload byte-for-byte.
        final byte @Nullable [] payload;
        if (body != null) {
            if (body instanceof byte[] rawBytes) {
                payload = rawBytes;
            } else {
                try {
                    payload = Json.MAPPER.writeValueAsBytes(body);
                } catch (JsonProcessingException e) {
                    throw new KoshaConfigException("encoding request body: " + e.getMessage(), e);
                }
            }
        } else {
            payload = null;
        }

        String normPath = path.startsWith("/") ? path : "/" + path;
        URI uri;
        try {
            uri = URI.create(baseUrl + normPath);
        } catch (IllegalArgumentException e) {
            throw new KoshaConfigException("invalid request path \"" + path + "\": " + e.getMessage(), e);
        }

        // Build the immutable HttpRequest once (reused byte-for-byte across attempts).
        HttpRequest request = buildHttpRequest(upperMethod, uri, payload, effectiveTimeout, opts);

        boolean idempotent = RetryPolicy.isIdempotent(upperMethod, normPath);
        boolean replaySafe = idempotent || retryNonIdempotent;
        long startedNanos = System.nanoTime();

        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            KoshaException failure;
            boolean shouldRetry;
            Duration serverWait = null;

            try {
                HttpResponse<byte[]> response = httpClient.send(request, HttpResponse.BodyHandlers.ofByteArray());
                int status = response.statusCode();
                byte[] respBytes = response.body() == null ? new byte[0] : response.body();
                if (status >= 200 && status < 300) {
                    return new RawResponse(status, respBytes, attempt);
                }
                String retryAfterHdr = response.headers().firstValue("retry-after").orElse(null);
                String reqIdHdr = response.headers().firstValue("x-request-id").orElse(null);

                serverWait = RetryPolicy.serverDelay(respBytes, retryAfterHdr, Instant.now());
                shouldRetry = RetryPolicy.shouldRetryResponse(status, respBytes, idempotent, replaySafe);
                failure = KoshaException.fromResponse(status, reqIdHdr, respBytes, serverWait, attempt);
            } catch (InterruptedException ie) {
                // Caller's own cancellation is never retried (RETRY.md rule 4).
                Thread.currentThread().interrupt();
                throw new KoshaConnectionException(upperMethod, normPath, "interrupted", attempt, ie);
            } catch (IOException ioe) {
                boolean isTimeout = isTimeoutException(ioe);
                boolean beforeWrite = !isTimeout && isBeforeWriteException(ioe);
                shouldRetry = beforeWrite || replaySafe;
                String msg = ioe.getMessage() != null ? ioe.getMessage() : ioe.getClass().getSimpleName();
                failure = isTimeout
                        ? new KoshaTimeoutException(upperMethod, normPath, msg, attempt, ioe)
                        : new KoshaConnectionException(upperMethod, normPath, msg, attempt, ioe);
            }

            if (!shouldRetry || attempt >= maxAttempts) {
                throw failure;
            }

            Duration delay;
            if (serverWait != null) {
                if (serverWait.compareTo(retryPolicy.maxRetryAfter()) > 0) {
                    throw failure;
                }
                delay = RetryPolicy.withServerJitter(serverWait);
            } else {
                delay = retryPolicy.backoff(attempt - 1);
            }

            Duration elapsed = Duration.ofNanos(System.nanoTime() - startedNanos);
            if (elapsed.plus(delay).compareTo(retryPolicy.totalBudget()) > 0) {
                throw failure;
            }

            sleep(delay, upperMethod, normPath, attempt);
        }

        throw new IllegalStateException("retry loop terminated unexpectedly");
    }

    private HttpRequest buildHttpRequest(
            String method,
            URI uri,
            byte @Nullable [] payload,
            Duration effectiveTimeout,
            @Nullable CallOptions opts) {
        try {
            HttpRequest.Builder req = HttpRequest.newBuilder(uri)
                    .timeout(effectiveTimeout);
            if (plainHttp) {
                // Avoid sending HTTP/2 h2c Upgrade headers to plain-HTTP servers/proxies.
                req.version(HttpClient.Version.HTTP_1_1);
            }
            for (Map.Entry<String, String> h : defaultHeaders) {
                req.header(h.getKey(), h.getValue());
            }
            if (opts != null) {
                for (Map.Entry<String, String> h : opts.headers()) {
                    req.header(h.getKey(), h.getValue());
                }
            }
            req.setHeader("Authorization", "Bearer " + apiKey);
            req.setHeader("Accept", "application/json");
            req.setHeader("User-Agent", userAgent);
            if (payload != null) {
                req.setHeader("Content-Type", "application/json");
                req.method(method, HttpRequest.BodyPublishers.ofByteArray(payload));
            } else {
                req.method(method, HttpRequest.BodyPublishers.noBody());
            }
            return req.build();
        } catch (IllegalArgumentException e) {
            throw new KoshaConfigException("invalid request header or method: " + e.getMessage(), e);
        }
    }

    private static void sleep(Duration delay, String method, String path, int attempt) {
        long totalNanos = delay.toNanos();
        if (totalNanos <= 0L) {
            return;
        }
        long millis = totalNanos / 1_000_000L;
        int nanos = (int) (totalNanos % 1_000_000L);
        try {
            Thread.sleep(millis, nanos);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            throw new KoshaConnectionException(method, path, "interrupted during retry backoff", attempt, ie);
        }
    }

    private static boolean isTimeoutException(Throwable t) {
        Throwable cur = t;
        while (cur != null) {
            if (cur instanceof HttpTimeoutException || cur instanceof SocketTimeoutException) {
                return true;
            }
            cur = cur.getCause();
        }
        return false;
    }

    private static boolean isBeforeWriteException(Throwable t) {
        Throwable cur = t;
        while (cur != null) {
            if (cur instanceof ConnectException
                    || cur instanceof UnknownHostException
                    || cur instanceof UnresolvedAddressException
                    || cur instanceof NoRouteToHostException
                    || cur instanceof SSLHandshakeException) {
                return true;
            }
            cur = cur.getCause();
        }
        return false;
    }

    private static KoshaException invalidJson(RawResponse raw, IOException e) {
        return new KoshaException(
                "kosha: HTTP " + raw.status() + " unknown: invalid JSON in response: " + e.getMessage(),
                raw.status(),
                "unknown",
                false,
                null,
                "",
                null,
                raw.attempts(),
                raw.body(),
                e);
    }

    /** Percent-encodes a single URL path segment (RFC 3986 unreserved characters kept raw). */
    static String encodePathSegment(String segment) {
        byte[] bytes = segment.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        StringBuilder out = new StringBuilder(bytes.length);
        final char[] hex = "0123456789ABCDEF".toCharArray();
        for (byte b : bytes) {
            int c = b & 0xFF;
            boolean unreserved = (c >= 'A' && c <= 'Z')
                    || (c >= 'a' && c <= 'z')
                    || (c >= '0' && c <= '9')
                    || c == '-' || c == '.' || c == '_' || c == '~';
            if (unreserved) {
                out.append((char) c);
            } else {
                out.append('%').append(hex[(c >>> 4) & 0xF]).append(hex[c & 0xF]);
            }
        }
        return out.toString();
    }
}
