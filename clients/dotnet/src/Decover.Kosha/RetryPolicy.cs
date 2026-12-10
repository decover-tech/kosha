using System.Globalization;
using System.Text.Json;

namespace Decover.Kosha;

/// <summary>
/// Normative SDK retry policy (<c>clients/conformance/RETRY.md</c>).
/// </summary>
public sealed class RetryPolicy
{
    private static readonly HashSet<string> IdempotentPostActions = new(StringComparer.Ordinal)
    {
        "search",
        "exists",
        "documents",
        "replace",
        "delete",
        "flush",
    };

    /// <summary>Total attempts including the first (<c>1</c> disables retries). Default: <c>3</c>.</summary>
    public int MaxAttempts { get; init; } = 3;

    /// <summary>Full-jitter backoff base delay. Default: <c>250ms</c>.</summary>
    public TimeSpan BaseDelay { get; init; } = TimeSpan.FromMilliseconds(250);

    /// <summary>Full-jitter backoff cap. Default: <c>8s</c>.</summary>
    public TimeSpan MaxDelay { get; init; } = TimeSpan.FromSeconds(8);

    /// <summary>Longest server-requested retry delay honoured before giving up immediately. Default: <c>30s</c>.</summary>
    public TimeSpan MaxRetryAfter { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>Total wall-clock retry budget from the first attempt. Default: <c>60s</c>.</summary>
    public TimeSpan TotalBudget { get; init; } = TimeSpan.FromSeconds(60);

    /// <summary>Returns a new <see cref="RetryPolicy"/> with normative defaults.</summary>
    public static RetryPolicy Default => new();

    internal void Validate()
    {
        if (MaxAttempts < 1)
        {
            throw new KoshaConfigException($"retry MaxAttempts must be >= 1, got {MaxAttempts}");
        }
        if (BaseDelay < TimeSpan.Zero)
        {
            throw new KoshaConfigException("retry BaseDelay must be non-negative");
        }
        if (MaxDelay < TimeSpan.Zero)
        {
            throw new KoshaConfigException("retry MaxDelay must be non-negative");
        }
        if (MaxRetryAfter < TimeSpan.Zero)
        {
            throw new KoshaConfigException("retry MaxRetryAfter must be non-negative");
        }
        if (TotalBudget <= TimeSpan.Zero)
        {
            throw new KoshaConfigException("retry TotalBudget must be positive");
        }
    }

    /// <summary>
    /// Reports whether replaying <paramref name="method"/> + <paramref name="path"/> cannot change the outcome
    /// (<c>clients/conformance/RETRY.md</c>).
    /// </summary>
    public static bool IsIdempotent(string method, string path)
    {
        var m = method.ToUpperInvariant();
        if (m is "GET" or "HEAD")
        {
            return true;
        }

        var queryIdx = path.IndexOf('?');
        var clean = queryIdx >= 0 ? path[..queryIdx] : path;
        var parts = clean.Split('/', StringSplitOptions.RemoveEmptyEntries);
        if (parts.Length < 2 || parts[0] != "v1" || parts[1] != "namespaces")
        {
            return false;
        }

        if (m == "DELETE")
        {
            return parts.Length == 3;
        }

        if (m == "POST" && parts.Length == 4)
        {
            return IdempotentPostActions.Contains(parts[3]);
        }

        return false;
    }

    /// <summary>
    /// Applies <c>RETRY.md</c> rules 1 and 2 to an HTTP error response.
    /// <paramref name="replaySafe"/> is <c>idempotent || retryNonIdempotent</c>.
    /// </summary>
    internal static bool ShouldRetryStatus(int status, ReadOnlySpan<byte> body, bool idempotent, bool replaySafe)
    {
        if (body.Length > 0)
        {
            try
            {
                using var doc = JsonDocument.Parse(body.ToArray());
                if (doc.RootElement.ValueKind == JsonValueKind.Object)
                {
                    var root = doc.RootElement;
                    if (root.TryGetProperty("details", out var details) &&
                        details.ValueKind == JsonValueKind.Object &&
                        details.TryGetProperty("outcome", out var outcome) &&
                        outcome.ValueKind == JsonValueKind.String &&
                        string.Equals(outcome.GetString(), "unknown", StringComparison.Ordinal))
                    {
                        return replaySafe;
                    }

                    if (root.TryGetProperty("retryable", out var retryable) &&
                        retryable.ValueKind is JsonValueKind.True or JsonValueKind.False)
                    {
                        return retryable.GetBoolean();
                    }
                }
            }
            catch (JsonException)
            {
                // Fall back to HTTP status rules when body is not JSON.
            }
        }

        return status switch
        {
            429 or 503 => true,
            502 or 504 => idempotent,
            _ => false,
        };
    }

    /// <summary>
    /// Extracts the server-requested delay: body <c>retry_after_ms</c> first,
    /// else the <c>Retry-After</c> header (delta-seconds or HTTP-date).
    /// </summary>
    internal static TimeSpan? ExtractServerDelay(
        ReadOnlySpan<byte> body,
        string? retryAfterHeader,
        DateTimeOffset now)
    {
        if (body.Length > 0)
        {
            try
            {
                using var doc = JsonDocument.Parse(body.ToArray());
                if (doc.RootElement.ValueKind == JsonValueKind.Object &&
                    doc.RootElement.TryGetProperty("retry_after_ms", out var raProp) &&
                    raProp.ValueKind == JsonValueKind.Number &&
                    raProp.TryGetDouble(out var ms) &&
                    double.IsFinite(ms) &&
                    ms >= 0.0)
                {
                    return TimeSpan.FromMilliseconds(ms);
                }
            }
            catch (JsonException)
            {
                // Ignore non-JSON bodies and fall through to Retry-After header.
            }
        }

        return ParseRetryAfter(retryAfterHeader, now);
    }

    /// <summary>
    /// Parses an HTTP <c>Retry-After</c> header value (non-negative delta-seconds or HTTP-date).
    /// </summary>
    public static TimeSpan? ParseRetryAfter(string? value, DateTimeOffset now)
    {
        if (string.IsNullOrWhiteSpace(value))
        {
            return null;
        }

        var trimmed = value.Trim();
        if (IsAsciiDigits(trimmed) && long.TryParse(trimmed, NumberStyles.None, CultureInfo.InvariantCulture, out var secs))
        {
            return TimeSpan.FromSeconds(secs);
        }

        // Require at least one ASCII letter so bare decimals like "1.5" are never parsed as dates.
        var hasLetter = false;
        foreach (var ch in trimmed)
        {
            if (char.IsAsciiLetter(ch))
            {
                hasLetter = true;
                break;
            }
        }

        if (!hasLetter)
        {
            return null;
        }

        if (DateTimeOffset.TryParse(
            trimmed,
            CultureInfo.InvariantCulture,
            DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal,
            out var target))
        {
            var diff = target - now;
            return diff > TimeSpan.Zero ? diff : TimeSpan.Zero;
        }

        return null;
    }

    /// <summary>
    /// Computes full-jitter exponential backoff: <c>rand(0, min(MaxDelay, BaseDelay * 2^retry))</c>.
    /// </summary>
    internal TimeSpan ComputeBackoff(int retryIndex, Func<double>? nextDouble = null)
    {
        var shift = Math.Clamp(retryIndex, 0, 30);
        var scaledMs = BaseDelay.TotalMilliseconds * (1L << shift);
        var limitMs = Math.Min(MaxDelay.TotalMilliseconds, scaledMs);
        if (limitMs <= 0.0)
        {
            return TimeSpan.Zero;
        }

        var sample = (nextDouble ?? Random.Shared.NextDouble)();
        return TimeSpan.FromMilliseconds(sample * limitMs);
    }

    /// <summary>
    /// Adds up to 100 ms of uniform jitter to a server-specified delay (<c>RETRY.md</c>).
    /// </summary>
    internal static TimeSpan WithServerJitter(TimeSpan delay, Func<int, int, int>? nextInt = null)
    {
        var jitterMs = (nextInt ?? Random.Shared.Next)(0, 100);
        return delay + TimeSpan.FromMilliseconds(jitterMs);
    }

    private static bool IsAsciiDigits(string s)
    {
        if (s.Length == 0)
        {
            return false;
        }
        foreach (var ch in s)
        {
            if (!char.IsAsciiDigit(ch))
            {
                return false;
            }
        }
        return true;
    }
}
