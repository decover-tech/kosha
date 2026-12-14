package com.decoverai.kosha;

import com.decoverai.kosha.generated.WireModels;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import java.net.URI;
import java.net.http.HttpClient;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.jspecify.annotations.Nullable;

/**
 * Thread-safe Kosha {@code /v1} HTTP client ({@code clients/SDK.md}).
 *
 * <p>Configure via {@link #fromEnv()} (reading {@code KOSHA_HOST} and {@code KOSHA_API_KEY})
 * or {@link #builder()} (explicit settings always override environment variables).
 */
public final class Kosha {
    public static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(30);

    private final Transport transport;

    private Kosha(Transport transport) {
        this.transport = transport;
    }

    /**
     * Creates a client using {@code KOSHA_HOST} and {@code KOSHA_API_KEY} from the environment.
     */
    public static Kosha fromEnv() {
        return builder().build();
    }

    /** Returns a builder for explicit configuration. */
    public static Builder builder() {
        return new Builder();
    }

    /** Returns an immutable ordinary-document handle on {@code name}. Sends nothing. */
    public Namespace namespace(String name) {
        return new Namespace(nativeNamespace(name), NamespaceOptions.defaults());
    }

    /** Returns an immutable ordinary-document handle configured with {@code options}. Sends nothing. */
    public Namespace namespace(String name, NamespaceOptions options) {
        return new Namespace(nativeNamespace(name), options);
    }

    /** Returns the wire-level handle on {@code name} (field arrays and raw bodies). */
    public NativeNamespace nativeNamespace(String name) {
        return new NativeNamespace(this, transport, name);
    }

    /** Reports the tenant, masked key, scopes, plan, and state ({@code GET /v1/whoami}). */
    public WireModels.V1WhoAmIResponse whoami() {
        return whoami(null);
    }

    public WireModels.V1WhoAmIResponse whoami(@Nullable CallOptions opts) {
        return transport.request("GET", "/v1/whoami", null, opts, WireModels.V1WhoAmIResponse.class);
    }

    /** Lists the tenant's namespaces with live document/segment counts ({@code GET /v1/namespaces}). */
    public WireModels.V1ListNamespacesResponse listNamespaces() {
        return listNamespaces(null);
    }

    public WireModels.V1ListNamespacesResponse listNamespaces(@Nullable CallOptions opts) {
        return transport.request("GET", "/v1/namespaces", null, opts, WireModels.V1ListNamespacesResponse.class);
    }

    /** Lists embedding models available on this deployment ({@code GET /v1/embedding-models}). */
    public WireModels.V1ListEmbeddingModelsResponse listEmbeddingModels() {
        return listEmbeddingModels(null);
    }

    public WireModels.V1ListEmbeddingModelsResponse listEmbeddingModels(@Nullable CallOptions opts) {
        return transport.request(
                "GET", "/v1/embedding-models", null, opts, WireModels.V1ListEmbeddingModelsResponse.class);
    }

    /** Creates a namespace with an optional schema ({@code POST /v1/namespaces}). */
    public WireModels.V1CreateNamespaceResponse createNamespace(
            String name,
            WireModels.@Nullable V1NamespaceSchema schema) {
        return createNamespace(name, schema, null);
    }

    public WireModels.V1CreateNamespaceResponse createNamespace(
            String name,
            WireModels.@Nullable V1NamespaceSchema schema,
            @Nullable CallOptions opts) {
        if (name == null || name.isEmpty()) {
            throw new KoshaConfigException("namespace name is empty");
        }
        WireModels.V1CreateNamespaceRequest req = new WireModels.V1CreateNamespaceRequest()
                .withNamespace(name)
                .withSchema(schema);
        return transport.request("POST", "/v1/namespaces", req, opts, WireModels.V1CreateNamespaceResponse.class);
    }

    /** Deletes a namespace and all of its documents ({@code DELETE /v1/namespaces/{name}}). */
    public WireModels.V1DeleteNamespaceResponse deleteNamespace(String name) {
        return deleteNamespace(name, null);
    }

    public WireModels.V1DeleteNamespaceResponse deleteNamespace(String name, @Nullable CallOptions opts) {
        if (name == null || name.isEmpty()) {
            throw new KoshaConfigException("namespace name is empty");
        }
        String path = "/v1/namespaces/" + Transport.encodePathSegment(name);
        return transport.request("DELETE", path, null, opts, WireModels.V1DeleteNamespaceResponse.class);
    }

    /**
     * Configures the shard count ({@code 1..256}) on an empty namespace before its first write
     * ({@code POST /v1/namespaces/{name}/shards}).
     */
    public WireModels.V1PutShardsResponse setShards(String name, int shards) {
        return setShards(name, shards, null);
    }

    public WireModels.V1PutShardsResponse setShards(String name, int shards, @Nullable CallOptions opts) {
        return nativeNamespace(name).setShards(shards, opts);
    }

    /** Raw {@code /v1} escape hatch returning parsed JSON (or {@code NullNode} on empty 2xx body). */
    public JsonNode request(String method, String path, @Nullable Object body) {
        return request(method, path, body, null);
    }

    /** Raw {@code /v1} escape hatch returning parsed JSON (or {@code NullNode} on empty 2xx body). */
    public JsonNode request(
            String method,
            String path,
            @Nullable Object body,
            @Nullable CallOptions opts) {
        return transport.requestJson(method, path, body, opts);
    }

    /** Raw {@code /v1} escape hatch deserializing the 2xx body into {@code responseType}. */
    public <T> T request(
            String method,
            String path,
            @Nullable Object body,
            @Nullable CallOptions opts,
            Class<T> responseType) {
        return transport.request(method, path, body, opts, responseType);
    }

    /** Raw {@code /v1} escape hatch deserializing the 2xx body into a generic {@code TypeReference}. */
    public <T> T request(
            String method,
            String path,
            @Nullable Object body,
            @Nullable CallOptions opts,
            TypeReference<T> responseType) {
        return transport.request(method, path, body, opts, responseType);
    }

    /** Raw {@code /v1} escape hatch ignoring the 2xx response body. */
    public void requestEmpty(
            String method,
            String path,
            @Nullable Object body,
            @Nullable CallOptions opts) {
        transport.requestEmpty(method, path, body, opts);
    }

    /** Builder for {@link Kosha}. Explicit settings always override environment variables. */
    public static final class Builder {
        private @Nullable String baseUrl;
        private @Nullable String apiKey;
        private Duration timeout = DEFAULT_TIMEOUT;
        private RetryPolicy retryPolicy = RetryPolicy.defaults();
        private @Nullable HttpClient httpClient;
        private final List<Map.Entry<String, String>> headers = new ArrayList<>();

        private Builder() {}

        /** Sets the Kosha server URL (fallback: {@code KOSHA_HOST}). */
        public Builder baseUrl(String baseUrl) {
            this.baseUrl = baseUrl;
            return this;
        }

        /** Sets the tenant API key (fallback: {@code KOSHA_API_KEY}). */
        public Builder apiKey(String apiKey) {
            this.apiKey = apiKey;
            return this;
        }

        /** Sets the per-attempt request timeout (default: 30 s). */
        public Builder timeout(Duration timeout) {
            if (timeout == null || timeout.isZero() || timeout.isNegative()) {
                throw new KoshaConfigException("timeout must be a positive duration");
            }
            this.timeout = timeout;
            return this;
        }

        /** Replaces the default {@link RetryPolicy}. */
        public Builder retryPolicy(RetryPolicy retryPolicy) {
            if (retryPolicy == null) {
                throw new KoshaConfigException("retryPolicy must not be null");
            }
            this.retryPolicy = retryPolicy;
            return this;
        }

        /** Supplies a custom JDK {@link HttpClient} (proxies, TLS roots, executor). */
        public Builder httpClient(HttpClient httpClient) {
            this.httpClient = httpClient;
            return this;
        }

        /** Adds a header sent on every request. */
        public Builder header(String name, String value) {
            if (name == null || name.isEmpty()) {
                throw new KoshaConfigException("header name must be non-empty");
            }
            if (value == null) {
                throw new KoshaConfigException("header value for \"" + name + "\" must not be null");
            }
            this.headers.add(Map.entry(name, value));
            return this;
        }

        /**
         * Validates configuration and constructs an immutable {@link Kosha} client.
         * Throws {@link KoshaConfigException} if the key or URL is missing or invalid.
         */
        public Kosha build() {
            String resolvedKey = this.apiKey != null ? this.apiKey : System.getenv("KOSHA_API_KEY");
            String resolvedUrl = this.baseUrl != null ? this.baseUrl : System.getenv("KOSHA_HOST");

            if (resolvedKey == null || resolvedKey.isEmpty()) {
                throw new KoshaConfigException(
                        "no API key: use Kosha.builder().apiKey(...) or set KOSHA_API_KEY");
            }
            if (resolvedUrl == null || resolvedUrl.isEmpty()) {
                throw new KoshaConfigException(
                        "no server URL: use Kosha.builder().baseUrl(...) or set KOSHA_HOST");
            }

            URI parsed;
            try {
                parsed = URI.create(resolvedUrl);
            } catch (IllegalArgumentException e) {
                throw new KoshaConfigException("bad server URL: " + e.getMessage(), e);
            }
            String scheme = parsed.getScheme();
            if (scheme == null) {
                throw new KoshaConfigException("bad server URL: missing scheme (expected http or https)");
            }
            String lowerScheme = scheme.toLowerCase(Locale.ROOT);
            if (!lowerScheme.equals("http") && !lowerScheme.equals("https")) {
                throw new KoshaConfigException(
                        "bad server URL scheme \"" + scheme + "\": expected http or https");
            }
            if (parsed.getHost() == null || parsed.getHost().isEmpty()) {
                throw new KoshaConfigException("bad server URL: missing host");
            }

            String trimmedBase = resolvedUrl;
            while (trimmedBase.endsWith("/")) {
                trimmedBase = trimmedBase.substring(0, trimmedBase.length() - 1);
            }

            HttpClient client = this.httpClient != null
                    ? this.httpClient
                    : HttpClient.newBuilder().connectTimeout(this.timeout).build();

            return new Kosha(new Transport(
                    trimmedBase,
                    resolvedKey,
                    client,
                    this.retryPolicy,
                    this.timeout,
                    this.headers));
        }
    }
}
