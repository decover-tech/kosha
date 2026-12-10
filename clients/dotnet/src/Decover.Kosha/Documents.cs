using System.Collections;
using System.Globalization;
using System.Text.Json;
using System.Text.Json.Serialization;
using Decover.Kosha.Generated;

namespace Decover.Kosha;

/// <summary>
/// Declared field type overrides for ordinary-document encoding (<c>clients/SDK.md</c>).
/// </summary>
public enum FieldType
{
    Text,
    Keyword,
    Integer,
    Float,
    Date,
    Boolean,
    Vector,
    GeoPoint,
}

/// <summary>
/// One normalized search hit (<c>clients/SDK.md</c>): user fields live in <see cref="Document"/>,
/// scores and metadata stay separate.
/// </summary>
public sealed class SearchHit
{
    [JsonPropertyName("id")]
    public string Id { get; set; } = string.Empty;

    [JsonPropertyName("score")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public double? Score { get; set; }

    [JsonPropertyName("document")]
    public Dictionary<string, object?> Document { get; set; } = new(StringComparer.Ordinal);

    [JsonPropertyName("highlight")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public Dictionary<string, List<string>>? Highlight { get; set; }

    [JsonPropertyName("rank_details")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public Dictionary<string, object?>? RankDetails { get; set; }

    [JsonPropertyName("fused_score")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public double? FusedScore { get; set; }

    [JsonPropertyName("rerank_score")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public double? RerankScore { get; set; }

    [JsonPropertyName("sort")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public List<object?>? Sort { get; set; }
}

/// <summary>
/// Correctness and degradation signals surfaced by a search response (<c>clients/SDK.md</c>).
/// </summary>
public sealed class SearchDiagnostics
{
    [JsonPropertyName("consistency_fallback")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? ConsistencyFallback { get; set; }

    [JsonPropertyName("exhaustive_search_count")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public long? ExhaustiveSearchCount { get; set; }

    [JsonPropertyName("knn_degraded_segments")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public long? KnnDegradedSegments { get; set; }

    [JsonPropertyName("knn_filtered_candidates")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public long? KnnFilteredCandidates { get; set; }

    [JsonPropertyName("knn_mode")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? KnnMode { get; set; }

    [JsonPropertyName("prefix_expansions_truncated")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public bool? PrefixExpansionsTruncated { get; set; }

    [JsonPropertyName("rerank_degraded")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public bool? RerankDegraded { get; set; }

    [JsonPropertyName("rerank_degraded_reason")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? RerankDegradedReason { get; set; }

    [JsonPropertyName("timings")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public Dictionary<string, object?>? Timings { get; set; }
}

/// <summary>
/// Normalized search response (<c>clients/SDK.md</c>).
/// </summary>
public sealed class SearchResult
{
    [JsonPropertyName("hits")]
    public List<SearchHit> Hits { get; set; } = new();

    [JsonPropertyName("total")]
    public long Total { get; set; }

    /// <summary>
    /// <c>false</c> when <see cref="Total"/> is a lower bound (the server stopped counting at its cap).
    /// </summary>
    [JsonPropertyName("total_exact")]
    public bool TotalExact { get; set; }

    [JsonPropertyName("aggregations")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public Dictionary<string, object?>? Aggregations { get; set; }

    [JsonPropertyName("diagnostics")]
    public SearchDiagnostics Diagnostics { get; set; } = new();
}

/// <summary>
/// Ordinary-document encoding/decoding and search result normalization
/// (<c>clients/SDK.md</c>, pinned by <c>clients/conformance/sdk/*.json</c>).
/// </summary>
public static class Documents
{
    /// <summary>
    /// Length below which a numeric list is inferred as a <c>Keyword</c> JSON list rather than a <c>Vector</c>.
    /// </summary>
    public const int MinVectorDim = 8;

    /// <summary>
    /// Returns the wire PascalCase name (<c>"Text"</c>, <c>"Keyword"</c>, ...).
    /// </summary>
    public static string ToWireString(FieldType type) => type switch
    {
        FieldType.Text => WireEnums.V1FieldFieldTypeText,
        FieldType.Keyword => WireEnums.V1FieldFieldTypeKeyword,
        FieldType.Integer => WireEnums.V1FieldFieldTypeInteger,
        FieldType.Float => WireEnums.V1FieldFieldTypeFloat,
        FieldType.Date => WireEnums.V1FieldFieldTypeDate,
        FieldType.Boolean => WireEnums.V1FieldFieldTypeBoolean,
        FieldType.Vector => WireEnums.V1FieldFieldTypeVector,
        FieldType.GeoPoint => WireEnums.V1FieldFieldTypeGeoPoint,
        _ => throw new KoshaConfigException($"unknown field type {type}"),
    };

    /// <summary>
    /// Parses a field type string (lowercase, hyphenated, or wire PascalCase).
    /// </summary>
    public static bool TryParseFieldType(string? kind, out FieldType result)
    {
        if (string.IsNullOrWhiteSpace(kind))
        {
            result = default;
            return false;
        }

        switch (kind.Trim().ToLowerInvariant().Replace('-', '_'))
        {
            case "text":
                result = FieldType.Text;
                return true;
            case "keyword":
                result = FieldType.Keyword;
                return true;
            case "integer":
                result = FieldType.Integer;
                return true;
            case "float":
                result = FieldType.Float;
                return true;
            case "date":
                result = FieldType.Date;
                return true;
            case "boolean":
                result = FieldType.Boolean;
                return true;
            case "vector":
                result = FieldType.Vector;
                return true;
            case "geo_point":
            case "geopoint":
                result = FieldType.GeoPoint;
                return true;
            default:
                result = default;
                return false;
        }
    }

    /// <summary>
    /// Validates and normalizes declared field types (e.g. <c>{"status": "keyword"}</c>).
    /// </summary>
    public static Dictionary<string, FieldType> NormalizeTypes(IReadOnlyDictionary<string, string>? types)
    {
        var result = new Dictionary<string, FieldType>(StringComparer.Ordinal);
        if (types == null)
        {
            return result;
        }

        foreach (var kv in types)
        {
            if (string.IsNullOrEmpty(kv.Key))
            {
                throw new KoshaConfigException("declared field type name must be non-empty");
            }
            if (!TryParseFieldType(kv.Value, out var ft))
            {
                throw new KoshaConfigException(
                    $"field \"{kv.Key}\": unknown type \"{kv.Value}\" (expected one of text, keyword, integer, float, date, boolean, vector, geo_point)");
            }
            result[kv.Key] = ft;
        }
        return result;
    }

    /// <summary>
    /// Extracts a document's <c>"id"</c> as a non-empty string, or throws <see cref="KoshaConfigException"/>.
    /// </summary>
    public static string ExtractDocumentId(IReadOnlyDictionary<string, object?> doc)
    {
        if (doc == null)
        {
            throw new KoshaConfigException("document must not be null");
        }
        if (!doc.TryGetValue("id", out var rawId))
        {
            throw new KoshaConfigException("every document needs a non-empty string or integer \"id\"");
        }

        var id = UnwrapJsonElement(rawId);
        if (id is string s)
        {
            if (string.IsNullOrEmpty(s))
            {
                throw new KoshaConfigException("every document needs a non-empty string or integer \"id\", got empty string");
            }
            return s;
        }

        if (TryFormatInteger(id, out var intText))
        {
            return intText;
        }

        throw new KoshaConfigException($"every document needs a non-empty string or integer \"id\", got {FormatForError(id)}");
    }

    /// <summary>
    /// Maps an ordinary document dictionary to a wire <see cref="V1Document"/>.
    /// <c>null</c> values are omitted on full writes (<paramref name="partial"/> = <c>false</c>)
    /// and rejected on partial writes (<paramref name="partial"/> = <c>true</c>, i.e. update).
    /// </summary>
    public static V1Document EncodeDocument(
        IReadOnlyDictionary<string, object?> doc,
        IReadOnlyDictionary<string, FieldType>? types = null,
        bool partial = false)
    {
        var id = ExtractDocumentId(doc);
        var names = doc.Keys.OrderBy(static k => k, StringComparer.Ordinal).ToList();
        var fields = new List<V1Field>(names.Count);

        foreach (var name in names)
        {
            if (string.Equals(name, "id", StringComparison.Ordinal))
            {
                continue;
            }
            if (string.IsNullOrEmpty(name))
            {
                throw new KoshaConfigException("field names must be non-empty strings");
            }

            var val = UnwrapJsonElement(doc[name]);
            if (val == null)
            {
                if (partial)
                {
                    throw new KoshaConfigException(
                        $"document \"{id}\": update cannot remove field \"{name}\"; upsert the whole document instead");
                }
                continue;
            }

            FieldType? declared = types != null && types.TryGetValue(name, out var ft) ? ft : null;
            fields.Add(EncodeValue(name, val, declared));
        }

        // Write id as a Keyword field so filters, delete(ids), and get can select it.
        fields.Add(new V1Field
        {
            Name = "id",
            FieldType = WireEnums.V1FieldFieldTypeKeyword,
            Value = id,
        });

        return new V1Document
        {
            Id = id,
            Fields = fields,
        };
    }

    /// <summary>
    /// Maps a single ordinary value to a wire <see cref="V1Field"/>.
    /// </summary>
    public static V1Field EncodeValue(string name, object? value, FieldType? declared = null)
    {
        var unwrapped = UnwrapJsonElement(value);
        if (unwrapped == null)
        {
            throw new KoshaConfigException($"field \"{name}\": null value cannot be encoded");
        }

        if (declared.HasValue)
        {
            return new V1Field
            {
                Name = name,
                FieldType = ToWireString(declared.Value),
                Value = EncodeDeclared(name, unwrapped, declared.Value),
            };
        }

        var (wireType, wireValue) = EncodeInferred(name, unwrapped);
        return new V1Field
        {
            Name = name,
            FieldType = ToWireString(wireType),
            Value = wireValue,
        };
    }

    /// <summary>
    /// Maps a wire field string value back to an ordinary CLR value.
    /// </summary>
    public static object? DecodeValue(string value, string? fieldType)
    {
        switch (fieldType)
        {
            case WireEnums.V1FieldFieldTypeInteger:
            case WireEnums.V1FieldFieldTypeFloat:
            {
                var trimmed = value.Trim();
                if (!string.IsNullOrEmpty(trimmed))
                {
                    if (long.TryParse(trimmed, NumberStyles.Integer, CultureInfo.InvariantCulture, out var l))
                    {
                        return l;
                    }
                    if (double.TryParse(trimmed, NumberStyles.Float, CultureInfo.InvariantCulture, out var d) && double.IsFinite(d))
                    {
                        if (Math.Truncate(d) == d && Math.Abs(d) <= (1L << 53))
                        {
                            return (long)d;
                        }
                        return d;
                    }
                }
                return value;
            }
            case WireEnums.V1FieldFieldTypeBoolean:
                return string.Equals(value, "true", StringComparison.Ordinal);
            case WireEnums.V1FieldFieldTypeVector:
            case WireEnums.V1FieldFieldTypeKeyword:
            case WireEnums.V1FieldFieldTypeGeoPoint:
            {
                var trimmed = value.Trim();
                if (trimmed.StartsWith('[') || trimmed.StartsWith('{'))
                {
                    try
                    {
                        using var doc = JsonDocument.Parse(trimmed);
                        return KoshaJson.JsonElementToClr(doc.RootElement);
                    }
                    catch (JsonException)
                    {
                        return value;
                    }
                }
                return value;
            }
            default:
                return value;
        }
    }

    /// <summary>
    /// Maps wire fields back to an ordinary document dictionary carrying <c>"id"</c>.
    /// </summary>
    public static Dictionary<string, object?> DecodeFields(string? id, IEnumerable<V1Field>? fields)
    {
        var result = new Dictionary<string, object?>(StringComparer.Ordinal);
        if (id != null)
        {
            result["id"] = id;
        }

        if (fields != null)
        {
            foreach (var f in fields)
            {
                if (string.IsNullOrEmpty(f.Name) || (string.Equals(f.Name, "id", StringComparison.Ordinal) && id != null))
                {
                    continue;
                }
                result[f.Name] = DecodeValue(f.Value, f.FieldType);
            }
        }
        return result;
    }

    /// <summary>
    /// Converts a wire <see cref="V1ScoredDocument"/> into a normalized <see cref="SearchHit"/>.
    /// </summary>
    public static SearchHit DecodeHit(V1ScoredDocument wireHit)
    {
        var id = wireHit.DocId ?? string.Empty;
        var hit = new SearchHit
        {
            Id = id,
            Score = wireHit.Score,
            Document = DecodeFields(id, wireHit.Fields),
            FusedScore = wireHit.FusedScore,
            RerankScore = wireHit.RerankScore,
        };

        if (wireHit.Highlight != null)
        {
            var hl = new Dictionary<string, List<string>>(StringComparer.Ordinal);
            foreach (var kv in wireHit.Highlight)
            {
                if (kv.Value.ValueKind == JsonValueKind.Array)
                {
                    var snippets = new List<string>();
                    foreach (var item in kv.Value.EnumerateArray())
                    {
                        snippets.Add(item.ValueKind == JsonValueKind.String ? item.GetString() ?? string.Empty : item.GetRawText());
                    }
                    hl[kv.Key] = snippets;
                }
            }
            hit.Highlight = hl;
        }

        if (wireHit.RankDetails != null)
        {
            var rdEl = KoshaJson.ToJsonElement(wireHit.RankDetails);
            if (rdEl.ValueKind == JsonValueKind.Object)
            {
                hit.RankDetails = KoshaJson.ConvertJsonObject(rdEl);
            }
        }

        if (wireHit.Sort != null)
        {
            var sortVals = new List<object?>(wireHit.Sort.Count);
            foreach (var s in wireHit.Sort)
            {
                sortVals.Add(KoshaJson.JsonElementToClr(s));
            }
            hit.Sort = sortVals;
        }

        return hit;
    }

    /// <summary>
    /// Normalizes a wire <see cref="V1SearchResponse"/> into a <see cref="SearchResult"/>.
    /// </summary>
    public static SearchResult DecodeSearch(V1SearchResponse wire)
    {
        var hits = new List<SearchHit>();
        if (wire.Results != null)
        {
            foreach (var h in wire.Results)
            {
                hits.Add(DecodeHit(h));
            }
        }

        var diagnostics = new SearchDiagnostics
        {
            ConsistencyFallback = wire.ConsistencyFallback,
            ExhaustiveSearchCount = wire.ExhaustiveSearchCount,
            KnnDegradedSegments = wire.KnnDegradedSegments,
            KnnFilteredCandidates = wire.KnnFilteredCandidates,
            KnnMode = wire.KnnMode,
            PrefixExpansionsTruncated = wire.PrefixExpansionsTruncated,
            RerankDegraded = wire.RerankDegraded,
            RerankDegradedReason = wire.RerankDegradedReason,
            Timings = wire.Timings is { ValueKind: JsonValueKind.Object } t
                ? KoshaJson.ConvertJsonObject(t)
                : null,
        };

        Dictionary<string, object?>? aggs = null;
        if (wire.Aggregations is { ValueKind: JsonValueKind.Object } aggEl)
        {
            aggs = KoshaJson.ConvertJsonObject(aggEl);
        }

        return new SearchResult
        {
            Hits = hits,
            Total = wire.TotalHits ?? hits.Count,
            TotalExact = !string.Equals(wire.TotalHitsRelation, WireEnums.V1SearchResponseTotalHitsRelationGte, StringComparison.Ordinal),
            Aggregations = aggs,
            Diagnostics = diagnostics,
        };
    }

    /// <summary>
    /// Normalizes raw UTF-8 JSON from <c>POST /v1/namespaces/{ns}/search</c> into a <see cref="SearchResult"/>.
    /// Tolerates unknown future response fields.
    /// </summary>
    public static SearchResult DecodeSearch(ReadOnlySpan<byte> rawJson)
    {
        try
        {
            var wire = KoshaJson.Deserialize<V1SearchResponse>(rawJson);
            return DecodeSearch(wire);
        }
        catch (JsonException ex)
        {
            throw new KoshaConfigException($"decoding search response: {ex.Message}", ex);
        }
    }

    private static (FieldType Type, string Value) EncodeInferred(string name, object val)
    {
        switch (val)
        {
            case bool b:
                return (FieldType.Boolean, b ? "true" : "false");
            case string s:
                return (FieldType.Text, s);
            case DateTime dt:
                return (FieldType.Date, KoshaJson.FormatDateTime(dt));
            case DateTimeOffset dto:
                return (FieldType.Date, KoshaJson.FormatDateTimeOffset(dto));
            case DateOnly d:
                return (FieldType.Date, KoshaJson.FormatDateOnly(d));
        }

        if (TryFormatNumber(name, val, out var numText))
        {
            return (FieldType.Float, numText);
        }

        if (TryAsObjectMap(name, val, out var map))
        {
            return (FieldType.Keyword, SerializeJsonValue(name, map));
        }

        if (TryAsList(val, out var items))
        {
            if (items.Count >= MinVectorDim && TryExtractNumbers(name, items, out var numStrings))
            {
                return (FieldType.Vector, "[" + string.Join(",", numStrings) + "]");
            }
            return (FieldType.Keyword, SerializeJsonValue(name, items));
        }

        throw new KoshaConfigException(
            $"field \"{name}\": unsupported value of type {val.GetType().Name}; use a string, number, boolean, DateTime/DateTimeOffset/DateOnly, list or dictionary, or declare the field's type");
    }

    private static string EncodeDeclared(string name, object val, FieldType kind)
    {
        switch (kind)
        {
            case FieldType.Text:
                if (val is string textStr)
                {
                    return textStr;
                }
                break;

            case FieldType.Keyword:
                if (val is string kwStr)
                {
                    return kwStr;
                }
                if (TryAsObjectMap(name, val, out var kwMap))
                {
                    return SerializeJsonValue(name, kwMap);
                }
                if (TryAsList(val, out var kwList))
                {
                    return SerializeJsonValue(name, kwList);
                }
                break;

            case FieldType.Integer:
                if (TryFormatInteger(val, out var intText))
                {
                    return intText;
                }
                break;

            case FieldType.Float:
                if (TryFormatNumber(name, val, out var floatText))
                {
                    return floatText;
                }
                break;

            case FieldType.Boolean:
                if (val is bool b)
                {
                    return b ? "true" : "false";
                }
                break;

            case FieldType.Date:
                if (val is DateTime dt)
                {
                    return KoshaJson.FormatDateTime(dt);
                }
                if (val is DateTimeOffset dto)
                {
                    return KoshaJson.FormatDateTimeOffset(dto);
                }
                if (val is DateOnly d)
                {
                    return KoshaJson.FormatDateOnly(d);
                }
                if (val is string dateStr && !string.IsNullOrEmpty(dateStr))
                {
                    return dateStr;
                }
                break;

            case FieldType.Vector:
                if (TryAsList(val, out var vecItems) && vecItems.Count > 0)
                {
                    if (TryExtractNumbers(name, vecItems, out var numStrings))
                    {
                        return "[" + string.Join(",", numStrings) + "]";
                    }

                    // Multi-vector: non-empty list of non-empty numeric lists.
                    var innerVectors = new List<string>(vecItems.Count);
                    var allVectors = true;
                    foreach (var item in vecItems)
                    {
                        var unwrappedItem = UnwrapJsonElement(item);
                        if (unwrappedItem != null &&
                            TryAsList(unwrappedItem, out var subItems) &&
                            subItems.Count > 0 &&
                            TryExtractNumbers(name, subItems, out var subNums))
                        {
                            innerVectors.Add("[" + string.Join(",", subNums) + "]");
                        }
                        else
                        {
                            allVectors = false;
                            break;
                        }
                    }

                    if (allVectors)
                    {
                        return "[" + string.Join(",", innerVectors) + "]";
                    }
                }
                break;

            case FieldType.GeoPoint:
                if (val is string geoStr && !string.IsNullOrEmpty(geoStr))
                {
                    return geoStr;
                }
                if (TryAsObjectMap(name, val, out var geoMap) &&
                    geoMap.TryGetValue("lat", out var rawLat) &&
                    geoMap.TryGetValue("lon", out var rawLon))
                {
                    var lat = UnwrapJsonElement(rawLat);
                    var lon = UnwrapJsonElement(rawLon);
                    if (lat != null && lon != null &&
                        TryFormatNumber(name, lat, out _) &&
                        TryFormatNumber(name, lon, out _))
                    {
                        var clean = new Dictionary<string, object?>(StringComparer.Ordinal)
                        {
                            ["lat"] = NormalizeJsonValue(name, lat),
                            ["lon"] = NormalizeJsonValue(name, lon),
                        };
                        return KoshaJson.SerializeToString(clean);
                    }
                }
                if (TryAsList(val, out var geoPair) &&
                    geoPair.Count == 2 &&
                    TryExtractNumbers(name, geoPair, out var pairNums))
                {
                    return "[" + string.Join(",", pairNums) + "]";
                }
                break;
        }

        throw new KoshaConfigException(
            $"field \"{name}\" is declared {ToWireString(kind)} but the value is {FormatForError(val)}");
    }

    internal static object? UnwrapJsonElement(object? value)
    {
        if (value is JsonElement el)
        {
            return KoshaJson.JsonElementToClr(el);
        }
        return value;
    }

    internal static bool TryFormatInteger(object? val, out string text)
    {
        switch (val)
        {
            case sbyte sb:
                text = sb.ToString(CultureInfo.InvariantCulture);
                return true;
            case byte b:
                text = b.ToString(CultureInfo.InvariantCulture);
                return true;
            case short s:
                text = s.ToString(CultureInfo.InvariantCulture);
                return true;
            case ushort us:
                text = us.ToString(CultureInfo.InvariantCulture);
                return true;
            case int i:
                text = i.ToString(CultureInfo.InvariantCulture);
                return true;
            case uint ui:
                text = ui.ToString(CultureInfo.InvariantCulture);
                return true;
            case long l:
                text = l.ToString(CultureInfo.InvariantCulture);
                return true;
            case ulong ul:
                text = ul.ToString(CultureInfo.InvariantCulture);
                return true;
            case double d when double.IsFinite(d) && Math.Truncate(d) == d && Math.Abs(d) < 1e21:
                text = d == 0.0 ? "0" : d.ToString("0", CultureInfo.InvariantCulture);
                return true;
            case float f when float.IsFinite(f) && MathF.Truncate(f) == f && MathF.Abs(f) < 1e21f:
                text = f == 0f ? "0" : ((double)f).ToString("0", CultureInfo.InvariantCulture);
                return true;
            case decimal m when decimal.Truncate(m) == m:
                text = m == 0m ? "0" : decimal.Truncate(m).ToString(CultureInfo.InvariantCulture);
                return true;
            default:
                text = string.Empty;
                return false;
        }
    }

    internal static bool TryFormatNumber(string fieldName, object val, out string text)
    {
        switch (val)
        {
            case sbyte sb:
                text = sb.ToString(CultureInfo.InvariantCulture);
                return true;
            case byte b:
                text = b.ToString(CultureInfo.InvariantCulture);
                return true;
            case short s:
                text = s.ToString(CultureInfo.InvariantCulture);
                return true;
            case ushort us:
                text = us.ToString(CultureInfo.InvariantCulture);
                return true;
            case int i:
                text = i.ToString(CultureInfo.InvariantCulture);
                return true;
            case uint ui:
                text = ui.ToString(CultureInfo.InvariantCulture);
                return true;
            case long l:
                text = l.ToString(CultureInfo.InvariantCulture);
                return true;
            case ulong ul:
                text = ul.ToString(CultureInfo.InvariantCulture);
                return true;
            case float f:
                text = KoshaJson.FormatFloat(fieldName, f);
                return true;
            case double d:
                text = KoshaJson.FormatDouble(fieldName, d);
                return true;
            case decimal m:
                text = KoshaJson.FormatDecimal(m);
                return true;
            default:
                text = string.Empty;
                return false;
        }
    }

    private static bool TryExtractNumbers(string fieldName, IReadOnlyList<object?> items, out List<string> formatted)
    {
        formatted = new List<string>(items.Count);
        foreach (var raw in items)
        {
            var item = UnwrapJsonElement(raw);
            if (item == null || item is bool)
            {
                return false;
            }
            if (!TryFormatNumber(fieldName, item, out var numStr))
            {
                return false;
            }
            formatted.Add(numStr);
        }
        return true;
    }

    private static bool TryAsObjectMap(string fieldName, object val, out Dictionary<string, object?> map)
    {
        if (val is Dictionary<string, object?> exact)
        {
            map = exact;
            return true;
        }
        if (val is IReadOnlyDictionary<string, object?> roDict)
        {
            map = new Dictionary<string, object?>(StringComparer.Ordinal);
            foreach (var kv in roDict)
            {
                map[kv.Key] = kv.Value;
            }
            return true;
        }
        if (val is IDictionary<string, object?> rwDict)
        {
            map = new Dictionary<string, object?>(StringComparer.Ordinal);
            foreach (var kv in rwDict)
            {
                map[kv.Key] = kv.Value;
            }
            return true;
        }
        if (val is IDictionary nonGeneric)
        {
            map = new Dictionary<string, object?>(StringComparer.Ordinal);
            foreach (DictionaryEntry entry in nonGeneric)
            {
                if (entry.Key is not string key)
                {
                    throw new KoshaConfigException($"field \"{fieldName}\": nested object keys must be strings");
                }
                map[key] = entry.Value;
            }
            return true;
        }

        // Support typed string-keyed dictionaries like Dictionary<string, string>, Dictionary<string, int>, etc.
        var type = val.GetType();
        foreach (var iface in type.GetInterfaces())
        {
            if (iface.IsGenericType &&
                iface.GetGenericTypeDefinition() == typeof(IReadOnlyDictionary<,>) &&
                iface.GetGenericArguments()[0] == typeof(string))
            {
                map = new Dictionary<string, object?>(StringComparer.Ordinal);
                foreach (var item in (IEnumerable)val)
                {
                    var itemType = item.GetType();
                    var key = (string)itemType.GetProperty("Key")!.GetValue(item)!;
                    var itemVal = itemType.GetProperty("Value")!.GetValue(item);
                    map[key] = itemVal;
                }
                return true;
            }
        }

        map = null!;
        return false;
    }

    private static bool TryAsList(object val, out List<object?> list)
    {
        if (val is string || val is IDictionary)
        {
            list = null!;
            return false;
        }
        if (val is IEnumerable enumerable)
        {
            list = new List<object?>();
            foreach (var item in enumerable)
            {
                list.Add(item);
            }
            return true;
        }
        list = null!;
        return false;
    }

    private static string SerializeJsonValue(string fieldName, object val)
    {
        var normalized = NormalizeJsonValue(fieldName, val);
        return KoshaJson.SerializeToString(normalized);
    }

    private static object? NormalizeJsonValue(string fieldName, object? raw)
    {
        var val = UnwrapJsonElement(raw);
        if (val == null)
        {
            return null;
        }

        switch (val)
        {
            case bool or string or sbyte or byte or short or ushort or int or uint or long or ulong:
                return val;
            case float f:
                if (!float.IsFinite(f))
                {
                    throw new KoshaConfigException($"field \"{fieldName}\": {f} is not a finite number");
                }
                return f == 0f ? 0 : (MathF.Truncate(f) == f && MathF.Abs(f) <= (1L << 24) ? (long)f : f);
            case double d:
                if (!double.IsFinite(d))
                {
                    throw new KoshaConfigException($"field \"{fieldName}\": {d} is not a finite number");
                }
                return d == 0.0 ? 0L : (Math.Truncate(d) == d && Math.Abs(d) <= (1L << 53) ? (long)d : d);
            case decimal m:
                return m == 0m ? 0m : m / 1.000000000000000000000000000000000m;
            case DateTime dt:
                return KoshaJson.FormatDateTime(dt);
            case DateTimeOffset dto:
                return KoshaJson.FormatDateTimeOffset(dto);
            case DateOnly dOnly:
                return KoshaJson.FormatDateOnly(dOnly);
        }

        if (TryAsObjectMap(fieldName, val, out var map))
        {
            var clean = new Dictionary<string, object?>(StringComparer.Ordinal);
            foreach (var kv in map)
            {
                clean[kv.Key] = NormalizeJsonValue(fieldName, kv.Value);
            }
            return clean;
        }

        if (TryAsList(val, out var list))
        {
            var clean = new List<object?>(list.Count);
            foreach (var item in list)
            {
                clean.Add(NormalizeJsonValue(fieldName, item));
            }
            return clean;
        }

        throw new KoshaConfigException(
            $"field \"{fieldName}\": unsupported nested value of type {val.GetType().Name}");
    }

    private static string FormatForError(object? val)
    {
        if (val == null)
        {
            return "null";
        }
        return val is string s ? $"\"{s}\"" : val.ToString() ?? val.GetType().Name;
    }
}
