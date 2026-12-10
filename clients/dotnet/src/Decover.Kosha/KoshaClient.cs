using System.Text.Json;
using Decover.Kosha.Generated;

namespace Decover.Kosha;

/// <summary>
/// Configuration options for <see cref="KoshaClient"/>.
/// Explicit arguments always beat environment variables (<c>KOSHA_HOST</c>, <c>KOSHA_API_KEY</c>).
/// </summary>
public sealed class KoshaClientOptions
{
    /// <summary>Kosha server base URL (fallback: <c>KOSHA_HOST</c>).</summary>
    public string? BaseUrl { get; init; }

    /// <summary>Tenant API key (fallback: <c>KOSHA_API_KEY</c>).</summary>
    public string? ApiKey { get; init; }

    /// <summary>Per-attempt request timeout. Default: 30 seconds.</summary>
    public TimeSpan? Timeout { get; init; }

    /// <summary>Normative retry policy (<c>clients/conformance/RETRY.md</c>). Default: <see cref="RetryPolicy.Default"/>.</summary>
    public RetryPolicy? RetryPolicy { get; init; }

    /// <summary>
    /// Optional externally managed <see cref="HttpClient"/>. Not disposed by <see cref="KoshaClient"/>.
    /// Avoid setting an <see cref="HttpClient.Timeout"/> shorter than the per-attempt timeout.
    /// </summary>
    public HttpClient? HttpClient { get; init; }

    /// <summary>
    /// Optional <see cref="HttpMessageHandler"/> used to build an internal <see cref="HttpClient"/>
    /// (useful for custom TLS/proxy configuration or unit test mocks). Not disposed by <see cref="KoshaClient"/>.
    /// </summary>
    public HttpMessageHandler? HttpMessageHandler { get; init; }

    /// <summary>Default headers sent on every request.</summary>
    public IReadOnlyDictionary<string, string>? Headers { get; init; }
}

/// <summary>
/// Kosha <c>/v1</c> API client. Thread-safe and designed to be shared across concurrent requests.
/// </summary>
public sealed class KoshaClient : IDisposable
{
    internal static readonly TimeSpan DefaultTimeout = TimeSpan.FromSeconds(30);

    internal Transport Transport { get; }

    /// <summary>
    /// Creates a client reading <c>KOSHA_HOST</c> and <c>KOSHA_API_KEY</c> from the environment.
    /// </summary>
    public static KoshaClient FromEnv() => new();

    /// <summary>
    /// Creates a client with optional explicit configuration. Explicit values always override
    /// <c>KOSHA_HOST</c> and <c>KOSHA_API_KEY</c>. Throws <see cref="KoshaConfigException"/> on invalid config.
    /// </summary>
    public KoshaClient(KoshaClientOptions? options = null)
    {
        var apiKey = options?.ApiKey ?? Environment.GetEnvironmentVariable("KOSHA_API_KEY") ?? string.Empty;
        var baseUrl = options?.BaseUrl ?? Environment.GetEnvironmentVariable("KOSHA_HOST") ?? string.Empty;
        var timeout = options?.Timeout ?? DefaultTimeout;
        var retry = options?.RetryPolicy ?? RetryPolicy.Default;

        if (string.IsNullOrEmpty(apiKey))
        {
            throw new KoshaConfigException(
                "no API key: set KoshaClientOptions.ApiKey or environment variable KOSHA_API_KEY");
        }
        if (string.IsNullOrEmpty(baseUrl))
        {
            throw new KoshaConfigException(
                "no server URL: set KoshaClientOptions.BaseUrl or environment variable KOSHA_HOST");
        }
        if (!Uri.TryCreate(baseUrl, UriKind.Absolute, out var uri) ||
            (uri.Scheme != Uri.UriSchemeHttp && uri.Scheme != Uri.UriSchemeHttps) ||
            string.IsNullOrEmpty(uri.Host))
        {
            throw new KoshaConfigException(
                $"bad server URL \"{baseUrl}\": expected an absolute http:// or https:// URL");
        }
        if (timeout <= TimeSpan.Zero)
        {
            throw new KoshaConfigException("Timeout must be positive");
        }

        retry.Validate();

        Transport = new Transport(
            baseUrl: baseUrl,
            apiKey: apiKey,
            retry: retry,
            timeout: timeout,
            httpClient: options?.HttpClient,
            httpMessageHandler: options?.HttpMessageHandler,
            headers: options?.Headers);
    }

    /// <summary>
    /// Returns an immutable ordinary-document handle on <paramref name="name"/>. Sends nothing.
    /// </summary>
    public KoshaNamespace Namespace(string name, NamespaceOptions? options = null)
    {
        return new KoshaNamespace(NativeNamespace(name), options);
    }

    /// <summary>
    /// Returns a wire-level handle on <paramref name="name"/> (field arrays and raw <c>/v1</c> bodies).
    /// </summary>
    public NativeNamespace NativeNamespace(string name)
    {
        return new NativeNamespace(this, name);
    }

    /// <summary>
    /// Reports the tenant, masked key, scopes, plan, and account state (<c>GET /v1/whoami</c>).
    /// </summary>
    public Task<V1WhoAmIResponse> WhoAmIAsync(
        CallOptions? callOptions = null,
        CancellationToken cancellationToken = default)
    {
        return RequestAsync<V1WhoAmIResponse>(HttpMethod.Get, "/v1/whoami", null, callOptions, cancellationToken);
    }

    /// <summary>
    /// Lists the tenant's namespaces with live document and segment counts (<c>GET /v1/namespaces</c>).
    /// </summary>
    public Task<V1ListNamespacesResponse> ListNamespacesAsync(
        CallOptions? callOptions = null,
        CancellationToken cancellationToken = default)
    {
        return RequestAsync<V1ListNamespacesResponse>(HttpMethod.Get, "/v1/namespaces", null, callOptions, cancellationToken);
    }

    /// <summary>
    /// Lists embedding models available on this deployment (<c>GET /v1/embedding-models</c>).
    /// </summary>
    public Task<V1ListEmbeddingModelsResponse> ListEmbeddingModelsAsync(
        CallOptions? callOptions = null,
        CancellationToken cancellationToken = default)
    {
        return RequestAsync<V1ListEmbeddingModelsResponse>(
            HttpMethod.Get,
            "/v1/embedding-models",
            null,
            callOptions,
            cancellationToken);
    }

    /// <summary>
    /// Creates a namespace with an optional schema (<c>POST /v1/namespaces</c>).
    /// </summary>
    public Task<V1CreateNamespaceResponse> CreateNamespaceAsync(
        string name,
        V1NamespaceSchema? schema = null,
        CallOptions? callOptions = null,
        CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrEmpty(name))
        {
            throw new KoshaConfigException("namespace name is empty");
        }

        var req = new V1CreateNamespaceRequest
        {
            Namespace = name,
            Schema = schema,
        };
        return RequestAsync<V1CreateNamespaceResponse>(HttpMethod.Post, "/v1/namespaces", req, callOptions, cancellationToken);
    }

    /// <summary>
    /// Deletes a namespace and its documents (<c>DELETE /v1/namespaces/{name}</c>).
    /// </summary>
    public Task<V1DeleteNamespaceResponse> DeleteNamespaceAsync(
        string name,
        CallOptions? callOptions = null,
        CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrEmpty(name))
        {
            throw new KoshaConfigException("namespace name is empty");
        }

        var path = $"/v1/namespaces/{KoshaJson.EncodePathSegment(name)}";
        return RequestAsync<V1DeleteNamespaceResponse>(HttpMethod.Delete, path, null, callOptions, cancellationToken);
    }

    /// <summary>
    /// Configures the shard count (<c>1..=256</c>) on an empty namespace before its first write
    /// (<c>POST /v1/namespaces/{name}/shards</c>).
    /// </summary>
    public Task<V1PutShardsResponse> SetShardsAsync(
        string name,
        long shards,
        CallOptions? callOptions = null,
        CancellationToken cancellationToken = default)
    {
        return NativeNamespace(name).SetShardsAsync(shards, callOptions, cancellationToken);
    }

    /// <summary>
    /// Sends any <c>/v1</c> request through the client's retry and error handling and deserializes the JSON response.
    /// </summary>
    public Task<T> RequestAsync<T>(
        HttpMethod method,
        string path,
        object? body = null,
        CallOptions? callOptions = null,
        CancellationToken cancellationToken = default)
    {
        return Transport.SendJsonAsync<T>(method, path, body, callOptions, cancellationToken);
    }

    /// <summary>
    /// Sends any <c>/v1</c> request through the client's retry and error handling and returns the raw JSON response.
    /// </summary>
    public Task<JsonElement> RequestJsonAsync(
        HttpMethod method,
        string path,
        object? body = null,
        CallOptions? callOptions = null,
        CancellationToken cancellationToken = default)
    {
        return Transport.SendJsonElementAsync(method, path, body, callOptions, cancellationToken);
    }

    internal async Task<byte[]> RequestBytesAsync(
        HttpMethod method,
        string path,
        object? body,
        CallOptions? callOptions,
        CancellationToken cancellationToken)
    {
        var (_, bytes, _) = await Transport.SendRawAsync(method, path, body, callOptions, cancellationToken)
            .ConfigureAwait(false);
        return bytes;
    }

    /// <inheritdoc />
    public void Dispose()
    {
        Transport.Dispose();
    }
}
