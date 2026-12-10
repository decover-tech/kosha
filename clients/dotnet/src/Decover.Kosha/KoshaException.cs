using System.Text.Json;

namespace Decover.Kosha;

/// <summary>
/// Base exception for all Kosha SDK errors (<c>clients/SDK.md</c>).
/// Branch on <see cref="Code"/> or <see cref="Status"/>, never on <see cref="Exception.Message"/>.
/// </summary>
public class KoshaException : Exception
{
    /// <summary>HTTP status code, or <c>0</c> when no HTTP response arrived.</summary>
    public int Status { get; }

    /// <summary>
    /// Server's stable machine-readable error code (<c>docs/api/errors.md</c>),
    /// else deprecated <c>reason</c>, else <c>"unknown"</c>.
    /// </summary>
    public string Code { get; }

    /// <summary>Whether the server marked the error retryable.</summary>
    public bool Retryable { get; }

    /// <summary>Delay in milliseconds requested by the server (<c>retry_after_ms</c> or <c>Retry-After</c>), if any.</summary>
    public long? RetryAfterMs { get; }

    /// <summary>Server request identifier from body <c>request_id</c> or <c>X-Request-Id</c> header, if present.</summary>
    public string? RequestId { get; }

    /// <summary>Structured error details returned by the server, if any.</summary>
    public IReadOnlyDictionary<string, JsonElement>? Details { get; }

    /// <summary>Number of attempts made before giving up.</summary>
    public int Attempts { get; internal set; }

    /// <summary>Raw response body text when an HTTP response was received.</summary>
    public string? RawBody { get; }

    /// <summary>Conformance error kind: <c>"http"</c>, <c>"transport"</c>, or <c>"config"</c>.</summary>
    public virtual string ErrorKind => Status > 0 ? "http" : "transport";

    /// <summary>True for HTTP 400 or 422.</summary>
    public bool IsInvalidArgument => Status is 400 or 422;

    /// <summary>True for HTTP 401.</summary>
    public bool IsUnauthenticated => Status == 401;

    /// <summary>True for HTTP 403.</summary>
    public bool IsPermissionDenied => Status == 403;

    /// <summary>True for HTTP 404.</summary>
    public bool IsNotFound => Status == 404;

    /// <summary>True for HTTP 409.</summary>
    public bool IsConflict => Status == 409;

    /// <summary>True for HTTP 410.</summary>
    public bool IsGone => Status == 410;

    /// <summary>True for HTTP 413.</summary>
    public bool IsPayloadTooLarge => Status == 413;

    /// <summary>True for HTTP 429.</summary>
    public bool IsRateLimited => Status == 429;

    /// <summary>True for HTTP 503 or 504.</summary>
    public bool IsUnavailable => Status is 503 or 504;

    /// <summary>True for HTTP 500 or 502.</summary>
    public bool IsInternal => Status is 500 or 502;

    public KoshaException(
        string message,
        int status = 0,
        string code = "unknown",
        bool retryable = false,
        long? retryAfterMs = null,
        string? requestId = null,
        IReadOnlyDictionary<string, JsonElement>? details = null,
        int attempts = 1,
        string? rawBody = null,
        Exception? innerException = null)
        : base(message, innerException)
    {
        Status = status;
        Code = string.IsNullOrEmpty(code) ? "unknown" : code;
        Retryable = retryable;
        RetryAfterMs = retryAfterMs;
        RequestId = string.IsNullOrEmpty(requestId) ? null : requestId;
        Details = details;
        Attempts = attempts;
        RawBody = rawBody;
    }

    internal static KoshaException FromResponse(
        int status,
        ReadOnlySpan<byte> bodyBytes,
        string? requestIdHeader,
        TimeSpan? retryAfter,
        int attempts)
    {
        var rawBody = bodyBytes.Length > 0 ? KoshaJson.Utf8String(bodyBytes) : string.Empty;
        var code = "unknown";
        var message = $"HTTP {status}";
        var retryable = false;
        string? requestId = null;
        IReadOnlyDictionary<string, JsonElement>? details = null;

        if (bodyBytes.Length > 0)
        {
            try
            {
                using var doc = JsonDocument.Parse(bodyBytes.ToArray());
                if (doc.RootElement.ValueKind == JsonValueKind.Object)
                {
                    var root = doc.RootElement;
                    if (TryGetNonEmptyString(root, "code", out var c))
                    {
                        code = c;
                    }
                    else if (TryGetNonEmptyString(root, "reason", out var r))
                    {
                        code = r;
                    }

                    if (TryGetNonEmptyString(root, "error", out var errMsg))
                    {
                        message = errMsg;
                    }

                    if (root.TryGetProperty("retryable", out var retProp) &&
                        retProp.ValueKind is JsonValueKind.True or JsonValueKind.False)
                    {
                        retryable = retProp.GetBoolean();
                    }

                    if (TryGetNonEmptyString(root, "request_id", out var rid))
                    {
                        requestId = rid;
                    }

                    if (root.TryGetProperty("details", out var detProp) &&
                        detProp.ValueKind == JsonValueKind.Object)
                    {
                        var map = new Dictionary<string, JsonElement>(StringComparer.Ordinal);
                        foreach (var p in detProp.EnumerateObject())
                        {
                            map[p.Name] = p.Value.Clone();
                        }
                        details = map;
                    }
                }
            }
            catch (JsonException)
            {
                // Keep defaults and preserve raw body.
            }
        }

        if (string.IsNullOrEmpty(requestId) && !string.IsNullOrEmpty(requestIdHeader))
        {
            requestId = requestIdHeader;
        }

        long? retryAfterMs = retryAfter.HasValue
            ? (long)Math.Round(retryAfter.Value.TotalMilliseconds, MidpointRounding.AwayFromZero)
            : null;

        return new KoshaException(
            message: $"kosha: HTTP {status} {code}: {message}",
            status: status,
            code: code,
            retryable: retryable,
            retryAfterMs: retryAfterMs,
            requestId: requestId,
            details: details,
            attempts: attempts,
            rawBody: rawBody);
    }

    private static bool TryGetNonEmptyString(JsonElement obj, string propName, out string value)
    {
        if (obj.TryGetProperty(propName, out var prop) && prop.ValueKind == JsonValueKind.String)
        {
            var s = prop.GetString();
            if (!string.IsNullOrEmpty(s))
            {
                value = s;
                return true;
            }
        }
        value = string.Empty;
        return false;
    }
}

/// <summary>
/// Invalid client configuration or arguments; nothing was sent to the server.
/// </summary>
public sealed class KoshaConfigException : KoshaException
{
    public override string ErrorKind => "config";

    public KoshaConfigException(string message, Exception? innerException = null)
        : base($"kosha: {message}", status: 0, code: "invalid_argument", attempts: 0, innerException: innerException)
    {
    }
}

/// <summary>
/// Transport failure before receiving an HTTP response (DNS, refused/reset connection, TLS).
/// </summary>
public sealed class KoshaConnectionException : KoshaException
{
    public override string ErrorKind => "transport";

    public KoshaConnectionException(string message, int attempts = 1, Exception? innerException = null)
        : base(message, status: 0, code: "connection_error", attempts: attempts, innerException: innerException)
    {
    }
}

/// <summary>
/// The per-attempt request timeout elapsed before a response completed.
/// </summary>
public sealed class KoshaTimeoutException : KoshaException
{
    public override string ErrorKind => "transport";

    public KoshaTimeoutException(string message, int attempts = 1, Exception? innerException = null)
        : base(message, status: 0, code: "timeout", attempts: attempts, innerException: innerException)
    {
    }
}

/// <summary>
/// Thrown when a bulk upsert/index stops because one or more batches failed (<see cref="BulkOptions.ContinueOnError"/> is <c>false</c>).
/// </summary>
public sealed class KoshaBulkException : KoshaException
{
    /// <summary>Partial results and per-batch failure details collected before stopping.</summary>
    public BulkResult BulkResult { get; }

    /// <summary>The underlying error from the first failed batch, if any.</summary>
    public KoshaException? FirstError => BulkResult.Failures.Count > 0 ? BulkResult.Failures[0].Error : null;

    public override string ErrorKind => FirstError?.ErrorKind ?? "http";

    public KoshaBulkException(BulkResult bulkResult)
        : base(
            message: BuildMessage(bulkResult),
            status: bulkResult.Failures.Count > 0 ? bulkResult.Failures[0].Error.Status : 0,
            code: bulkResult.Failures.Count > 0 ? bulkResult.Failures[0].Error.Code : "unknown",
            retryable: bulkResult.Failures.Count > 0 && bulkResult.Failures[0].Error.Retryable,
            retryAfterMs: bulkResult.Failures.Count > 0 ? bulkResult.Failures[0].Error.RetryAfterMs : null,
            requestId: bulkResult.Failures.Count > 0 ? bulkResult.Failures[0].Error.RequestId : null,
            details: bulkResult.Failures.Count > 0 ? bulkResult.Failures[0].Error.Details : null,
            attempts: bulkResult.Failures.Count > 0 ? bulkResult.Failures[0].Error.Attempts : 0,
            rawBody: bulkResult.Failures.Count > 0 ? bulkResult.Failures[0].Error.RawBody : null,
            innerException: bulkResult.Failures.Count > 0 ? bulkResult.Failures[0].Error : null)
    {
        BulkResult = bulkResult;
    }

    private static string BuildMessage(BulkResult result)
    {
        if (result.Failures.Count > 0)
        {
            var first = result.Failures[0];
            return $"kosha: bulk index stopped: batch {first.BatchIndex} failed: {first.Error.Message}";
        }
        return "kosha: bulk index stopped";
    }
}
