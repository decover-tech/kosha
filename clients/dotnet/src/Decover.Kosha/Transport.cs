using System.Diagnostics;
using System.Net.Http.Headers;
using System.Net.Sockets;
using System.Security.Authentication;
using System.Text.Json;

namespace Decover.Kosha;

/// <summary>
/// Per-call overrides for timeouts, retries, and extra headers.
/// </summary>
public sealed class CallOptions
{
    /// <summary>Overrides the client's <see cref="RetryPolicy.MaxAttempts"/> for one call.</summary>
    public int? MaxAttempts { get; init; }

    /// <summary>Overrides the client's per-attempt timeout for one call.</summary>
    public TimeSpan? Timeout { get; init; }

    /// <summary>
    /// Allows retrying timed-out, reset, or unknown-outcome non-idempotent operations
    /// (such as namespace create, schema put, or shard updates).
    /// </summary>
    public bool RetryNonIdempotent { get; init; }

    /// <summary>Extra headers sent on this request.</summary>
    public IReadOnlyDictionary<string, string>? Headers { get; init; }
}

internal sealed class Transport : IDisposable
{
    private readonly string _baseUrl;
    private readonly string _apiKey;
    private readonly HttpClient _httpClient;
    private readonly bool _ownsHttpClient;
    private readonly RetryPolicy _retry;
    private readonly TimeSpan _timeout;
    private readonly IReadOnlyList<KeyValuePair<string, string>> _defaultHeaders;
    private readonly string _userAgent;

    internal Transport(
        string baseUrl,
        string apiKey,
        RetryPolicy retry,
        TimeSpan timeout,
        HttpClient? httpClient,
        HttpMessageHandler? httpMessageHandler,
        IReadOnlyDictionary<string, string>? headers)
    {
        _baseUrl = baseUrl.TrimEnd('/');
        _apiKey = apiKey;
        _retry = retry;
        _timeout = timeout;
        _userAgent = KoshaVersion.UserAgent;

        var defaultHeaders = new List<KeyValuePair<string, string>>();
        if (headers != null)
        {
            using var probe = new HttpRequestMessage();
            foreach (var kv in headers)
            {
                ValidateHeader(probe, kv.Key, kv.Value);
                defaultHeaders.Add(kv);
            }
        }
        _defaultHeaders = defaultHeaders;

        if (httpClient != null && httpMessageHandler != null)
        {
            throw new KoshaConfigException("provide at most one of HttpClient and HttpMessageHandler");
        }

        if (httpClient != null)
        {
            _httpClient = httpClient;
            _ownsHttpClient = false;
        }
        else if (httpMessageHandler != null)
        {
            _httpClient = new HttpClient(httpMessageHandler, disposeHandler: false)
            {
                Timeout = Timeout.InfiniteTimeSpan,
            };
            _ownsHttpClient = true;
        }
        else
        {
            _httpClient = new HttpClient
            {
                Timeout = Timeout.InfiniteTimeSpan,
            };
            _ownsHttpClient = true;
        }
    }

    internal async Task<T> SendJsonAsync<T>(
        HttpMethod method,
        string path,
        object? body,
        CallOptions? callOptions,
        CancellationToken cancellationToken)
    {
        var (status, respBytes, attempts) = await SendRawAsync(method, path, body, callOptions, cancellationToken)
            .ConfigureAwait(false);

        var bytesToParse = IsWhitespaceOnly(respBytes) ? "{}"u8.ToArray() : respBytes;

        try
        {
            return KoshaJson.Deserialize<T>(bytesToParse);
        }
        catch (JsonException ex)
        {
            throw new KoshaException(
                message: $"kosha: HTTP {status} unknown: invalid JSON in response: {ex.Message}",
                status: status,
                code: "unknown",
                retryable: false,
                attempts: attempts,
                rawBody: KoshaJson.Utf8String(respBytes),
                innerException: ex);
        }
    }

    internal async Task<JsonElement> SendJsonElementAsync(
        HttpMethod method,
        string path,
        object? body,
        CallOptions? callOptions,
        CancellationToken cancellationToken)
    {
        var (status, respBytes, attempts) = await SendRawAsync(method, path, body, callOptions, cancellationToken)
            .ConfigureAwait(false);

        if (IsWhitespaceOnly(respBytes))
        {
            using var emptyDoc = JsonDocument.Parse("{}");
            return emptyDoc.RootElement.Clone();
        }

        try
        {
            using var doc = JsonDocument.Parse(respBytes);
            return doc.RootElement.Clone();
        }
        catch (JsonException ex)
        {
            throw new KoshaException(
                message: $"kosha: HTTP {status} unknown: invalid JSON in response: {ex.Message}",
                status: status,
                code: "unknown",
                retryable: false,
                attempts: attempts,
                rawBody: KoshaJson.Utf8String(respBytes),
                innerException: ex);
        }
    }

    internal async Task<(int Status, byte[] Body, int Attempts)> SendRawAsync(
        HttpMethod method,
        string path,
        object? body,
        CallOptions? callOptions,
        CancellationToken cancellationToken)
    {
        if (callOptions?.Timeout is { } t && t <= TimeSpan.Zero)
        {
            throw new KoshaConfigException("call Timeout must be positive");
        }
        if (callOptions?.MaxAttempts is { } ma && ma < 1)
        {
            throw new KoshaConfigException($"call MaxAttempts must be >= 1, got {ma}");
        }

        var maxAttempts = Math.Max(1, callOptions?.MaxAttempts ?? _retry.MaxAttempts);
        var timeout = callOptions?.Timeout ?? _timeout;
        var retryNonIdempotent = callOptions?.RetryNonIdempotent ?? false;

        List<KeyValuePair<string, string>>? callHeaders = null;
        if (callOptions?.Headers != null && callOptions.Headers.Count > 0)
        {
            callHeaders = new List<KeyValuePair<string, string>>(callOptions.Headers.Count);
            using var probe = new HttpRequestMessage();
            foreach (var kv in callOptions.Headers)
            {
                ValidateHeader(probe, kv.Key, kv.Value);
                callHeaders.Add(kv);
            }
        }

        // Serialize once so every retry replays byte-for-byte identical payload.
        byte[]? payloadBytes = body switch
        {
            null => null,
            byte[] raw => raw,
            _ => KoshaJson.SerializeToUtf8Bytes(body),
        };

        var normPath = path.StartsWith('/') ? path : "/" + path;
        var url = _baseUrl + normPath;
        var idempotent = RetryPolicy.IsIdempotent(method.Method, normPath);
        var replaySafe = idempotent || retryNonIdempotent;
        var sw = Stopwatch.StartNew();

        for (var attempt = 1; ; attempt++)
        {
            cancellationToken.ThrowIfCancellationRequested();

            using var req = BuildRequest(method, url, payloadBytes, callHeaders);
            using var attemptCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            attemptCts.CancelAfter(timeout);

            KoshaException failure;
            bool shouldRetry;
            TimeSpan? serverWait = null;

            try
            {
                using var resp = await _httpClient
                    .SendAsync(req, HttpCompletionOption.ResponseHeadersRead, attemptCts.Token)
                    .ConfigureAwait(false);

                var status = (int)resp.StatusCode;
                var retryAfterHdr = TryGetHeader(resp.Headers, "Retry-After");
                var requestIdHdr = TryGetHeader(resp.Headers, "X-Request-Id");

                byte[] respBytes;
                try
                {
                    respBytes = await resp.Content.ReadAsByteArrayAsync(attemptCts.Token).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    throw;
                }
                catch (OperationCanceledException ex)
                {
                    failure = new KoshaTimeoutException(
                        $"kosha: {method.Method} {normPath} timed out after {(long)timeout.TotalMilliseconds} ms",
                        attempts: attempt,
                        innerException: ex);
                    shouldRetry = replaySafe;
                    goto HandleFailure;
                }
                catch (Exception ex) when (ex is HttpRequestException or IOException or SocketException)
                {
                    failure = new KoshaConnectionException(
                        $"kosha: {method.Method} {normPath} failed while reading response: {ex.Message}",
                        attempts: attempt,
                        innerException: ex);
                    shouldRetry = replaySafe;
                    goto HandleFailure;
                }

                if (status is >= 200 and < 300)
                {
                    return (status, respBytes, attempt);
                }

                serverWait = RetryPolicy.ExtractServerDelay(respBytes, retryAfterHdr, DateTimeOffset.UtcNow);
                shouldRetry = RetryPolicy.ShouldRetryStatus(status, respBytes, idempotent, replaySafe);
                failure = KoshaException.FromResponse(status, respBytes, requestIdHdr, serverWait, attempt);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                // Caller's own cancellation is never retried (RETRY.md rule 4).
                throw;
            }
            catch (OperationCanceledException ex)
            {
                failure = new KoshaTimeoutException(
                    $"kosha: {method.Method} {normPath} timed out after {(long)timeout.TotalMilliseconds} ms",
                    attempts: attempt,
                    innerException: ex);
                shouldRetry = replaySafe;
            }
            catch (Exception ex) when (ex is HttpRequestException or IOException or SocketException or AuthenticationException)
            {
                var beforeWrite = IsBeforeWriteFailure(ex);
                failure = new KoshaConnectionException(
                    $"kosha: {method.Method} {normPath} failed: {ex.Message}",
                    attempts: attempt,
                    innerException: ex);
                shouldRetry = beforeWrite || replaySafe;
            }

        HandleFailure:
            failure.Attempts = attempt;
            if (!shouldRetry || attempt >= maxAttempts)
            {
                throw failure;
            }

            TimeSpan delay;
            if (serverWait.HasValue)
            {
                if (serverWait.Value > _retry.MaxRetryAfter)
                {
                    throw failure;
                }
                delay = RetryPolicy.WithServerJitter(serverWait.Value);
            }
            else
            {
                delay = _retry.ComputeBackoff(attempt - 1);
            }

            if (sw.Elapsed + delay > _retry.TotalBudget)
            {
                throw failure;
            }

            if (delay > TimeSpan.Zero)
            {
                await Task.Delay(delay, cancellationToken).ConfigureAwait(false);
            }
        }
    }

    private HttpRequestMessage BuildRequest(
        HttpMethod method,
        string url,
        byte[]? payloadBytes,
        List<KeyValuePair<string, string>>? callHeaders)
    {
        var req = new HttpRequestMessage(method, url);
        foreach (var kv in _defaultHeaders)
        {
            req.Headers.Remove(kv.Key);
            req.Headers.TryAddWithoutValidation(kv.Key, kv.Value);
        }
        if (callHeaders != null)
        {
            foreach (var kv in callHeaders)
            {
                req.Headers.Remove(kv.Key);
                req.Headers.TryAddWithoutValidation(kv.Key, kv.Value);
            }
        }

        req.Headers.Remove("Authorization");
        req.Headers.TryAddWithoutValidation("Authorization", $"Bearer {_apiKey}");
        req.Headers.Remove("Accept");
        req.Headers.TryAddWithoutValidation("Accept", "application/json");
        req.Headers.Remove("User-Agent");
        req.Headers.TryAddWithoutValidation("User-Agent", _userAgent);

        if (payloadBytes != null)
        {
            var content = new ByteArrayContent(payloadBytes);
            content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
            req.Content = content;
        }

        return req;
    }

    internal static bool IsBeforeWriteFailure(Exception ex)
    {
        HttpRequestError? httpError = null;
        for (Exception? cur = ex; cur != null; cur = cur.InnerException)
        {
            if (cur is HttpRequestException hre && httpError == null)
            {
                httpError = hre.HttpRequestError;
            }

            if (cur is SocketException se)
            {
                return se.SocketErrorCode is
                    SocketError.ConnectionRefused or
                    SocketError.HostNotFound or
                    SocketError.TryAgain or
                    SocketError.HostUnreachable or
                    SocketError.NetworkUnreachable or
                    SocketError.AddressNotAvailable;
            }

            if (cur is AuthenticationException)
            {
                return true;
            }
        }

        return httpError is
            HttpRequestError.NameResolutionError or
            HttpRequestError.ConnectionError or
            HttpRequestError.SecureConnectionError or
            HttpRequestError.ProxyTunnelError;
    }

    private static string? TryGetHeader(HttpResponseHeaders headers, string name)
    {
        if (headers.TryGetValues(name, out var values))
        {
            foreach (var v in values)
            {
                if (!string.IsNullOrEmpty(v))
                {
                    return v;
                }
            }
        }
        return null;
    }

    private static void ValidateHeader(HttpRequestMessage probe, string name, string value)
    {
        if (string.IsNullOrWhiteSpace(name))
        {
            throw new KoshaConfigException("header name must be non-empty");
        }
        if (value == null)
        {
            throw new KoshaConfigException($"header \"{name}\" value must not be null");
        }
        if (value.Contains('\r') || value.Contains('\n'))
        {
            throw new KoshaConfigException($"header \"{name}\" value contains invalid newline characters");
        }
        try
        {
            probe.Headers.Remove(name);
            probe.Headers.Add(name, value);
        }
        catch (Exception ex) when (ex is FormatException or ArgumentException or InvalidOperationException)
        {
            throw new KoshaConfigException($"invalid header \"{name}\": {ex.Message}", ex);
        }
    }

    private static bool IsWhitespaceOnly(ReadOnlySpan<byte> bytes)
    {
        foreach (var b in bytes)
        {
            if (b is not ((byte)' ' or (byte)'\t' or (byte)'\r' or (byte)'\n'))
            {
                return false;
            }
        }
        return true;
    }

    public void Dispose()
    {
        if (_ownsHttpClient)
        {
            _httpClient.Dispose();
        }
    }
}
