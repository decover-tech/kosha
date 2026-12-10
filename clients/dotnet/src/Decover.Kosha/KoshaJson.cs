using System.Globalization;
using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace Decover.Kosha;

internal static class KoshaJson
{
    /// <summary>
    /// Shared JSON options for all Kosha wire serialization/deserialization.
    /// Uses <see cref="JavaScriptEncoder.UnsafeRelaxedJsonEscaping"/> so non-ASCII UTF-8
    /// (e.g. CJK) and HTML highlight tags (&lt;b&gt;) are emitted as compact UTF-8 bytes
    /// rather than inflated \uXXXX escapes.
    /// </summary>
    internal static readonly JsonSerializerOptions WireOptions = new()
    {
        Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
        PropertyNameCaseInsensitive = false,
        NumberHandling = JsonNumberHandling.Strict,
    };

    internal static byte[] SerializeToUtf8Bytes<T>(T value)
    {
        try
        {
            return JsonSerializer.SerializeToUtf8Bytes(value, WireOptions);
        }
        catch (Exception ex) when (ex is JsonException or NotSupportedException or ArgumentException)
        {
            throw new KoshaConfigException($"encoding request body: {ex.Message}", ex);
        }
    }

    internal static string SerializeToString<T>(T value)
    {
        return JsonSerializer.Serialize(value, WireOptions);
    }

    internal static T Deserialize<T>(ReadOnlySpan<byte> utf8Json)
    {
        return JsonSerializer.Deserialize<T>(utf8Json, WireOptions)
            ?? throw new JsonException("Deserialized value was null.");
    }

    internal static JsonElement ToJsonElement<T>(T value)
    {
        var bytes = SerializeToUtf8Bytes(value);
        using var doc = JsonDocument.Parse(bytes);
        return doc.RootElement.Clone();
    }

    internal static object? JsonElementToClr(JsonElement element)
    {
        return element.ValueKind switch
        {
            JsonValueKind.Null or JsonValueKind.Undefined => null,
            JsonValueKind.True => true,
            JsonValueKind.False => false,
            JsonValueKind.String => element.GetString(),
            JsonValueKind.Number => ConvertJsonNumber(element),
            JsonValueKind.Array => ConvertJsonArray(element),
            JsonValueKind.Object => ConvertJsonObject(element),
            _ => element.GetRawText(),
        };
    }

    internal static Dictionary<string, object?> ConvertJsonObject(JsonElement element)
    {
        var dict = new Dictionary<string, object?>(StringComparer.Ordinal);
        foreach (var prop in element.EnumerateObject())
        {
            dict[prop.Name] = JsonElementToClr(prop.Value);
        }
        return dict;
    }

    internal static List<object?> ConvertJsonArray(JsonElement element)
    {
        var list = new List<object?>();
        foreach (var item in element.EnumerateArray())
        {
            list.Add(JsonElementToClr(item));
        }
        return list;
    }

    private static object ConvertJsonNumber(JsonElement element)
    {
        if (element.TryGetInt64(out var l))
        {
            return l;
        }
        var d = element.GetDouble();
        if (double.IsFinite(d) && Math.Truncate(d) == d && Math.Abs(d) <= (1L << 53))
        {
            return (long)d;
        }
        return d;
    }

    /// <summary>
    /// Formats a finite double without trailing <c>.0</c> when integral, using invariant culture.
    /// </summary>
    internal static string FormatDouble(string fieldName, double value)
    {
        if (!double.IsFinite(value))
        {
            throw new KoshaConfigException($"field \"{fieldName}\": {value} is not a finite number");
        }
        if (value == 0.0)
        {
            return "0";
        }
        if (Math.Truncate(value) == value && Math.Abs(value) < 1e21)
        {
            return value.ToString("0", CultureInfo.InvariantCulture);
        }
        return value.ToString("G17", CultureInfo.InvariantCulture) is var s && s.Contains('E')
            ? value.ToString(CultureInfo.InvariantCulture)
            : value.ToString(CultureInfo.InvariantCulture);
    }

    internal static string FormatFloat(string fieldName, float value)
    {
        if (!float.IsFinite(value))
        {
            throw new KoshaConfigException($"field \"{fieldName}\": {value} is not a finite number");
        }
        if (value == 0f)
        {
            return "0";
        }
        if (MathF.Truncate(value) == value && MathF.Abs(value) < 1e21f)
        {
            return ((double)value).ToString("0", CultureInfo.InvariantCulture);
        }
        return value.ToString(CultureInfo.InvariantCulture);
    }

    internal static string FormatDecimal(decimal value)
    {
        if (value == 0m)
        {
            return "0";
        }
        var normalized = value / 1.000000000000000000000000000000000m;
        return normalized.ToString(CultureInfo.InvariantCulture);
    }

    internal static string FormatDateTime(DateTime value)
    {
        var utc = value.Kind == DateTimeKind.Local
            ? value.ToUniversalTime()
            : DateTime.SpecifyKind(value, DateTimeKind.Utc);
        return utc.ToString("yyyy-MM-dd'T'HH:mm:ss.FFFFFFF'Z'", CultureInfo.InvariantCulture);
    }

    internal static string FormatDateTimeOffset(DateTimeOffset value)
    {
        return value.ToUniversalTime().ToString("yyyy-MM-dd'T'HH:mm:ss.FFFFFFF'Z'", CultureInfo.InvariantCulture);
    }

    internal static string FormatDateOnly(DateOnly value)
    {
        return value.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);
    }

    internal static string EncodePathSegment(string segment)
    {
        return Uri.EscapeDataString(segment);
    }

    internal static string Utf8String(ReadOnlySpan<byte> bytes)
    {
        return Encoding.UTF8.GetString(bytes);
    }
}
