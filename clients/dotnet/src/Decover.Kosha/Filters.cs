using System.Collections;

namespace Decover.Kosha;

/// <summary>
/// Inclusive/exclusive bounds for <see cref="F.Range"/>. <c>null</c> leaves a side unbounded.
/// </summary>
public sealed class RangeBounds
{
    public object? Gt { get; init; }
    public object? Gte { get; init; }
    public object? Lt { get; init; }
    public object? Lte { get; init; }

    public RangeBounds WithGt(object value) => new() { Gt = value, Gte = Gte, Lt = Lt, Lte = Lte };
    public RangeBounds WithGte(object value) => new() { Gt = Gt, Gte = value, Lt = Lt, Lte = Lte };
    public RangeBounds WithLt(object value) => new() { Gt = Gt, Gte = Gte, Lt = value, Lte = Lte };
    public RangeBounds WithLte(object value) => new() { Gt = Gt, Gte = Gte, Lt = Lt, Lte = value };
}

/// <summary>
/// Static builder for native Kosha filter and aggregation clauses (<c>clients/SDK.md</c>).
/// Filter scalar values are converted to wire strings automatically.
/// </summary>
public static class F
{
    private static readonly HashSet<string> ValueClauses = new(StringComparer.Ordinal)
    {
        "term",
        "terms",
        "range",
        "prefix",
    };

    private static readonly HashSet<string> RangeBoundKeys = new(StringComparer.Ordinal)
    {
        "gt",
        "gte",
        "lt",
        "lte",
    };

    private static readonly HashSet<string> MetricKinds = new(StringComparer.Ordinal)
    {
        "min",
        "max",
        "sum",
        "avg",
        "value_count",
        "cardinality",
    };

    /// <summary>Matches documents whose <paramref name="field"/> equals <paramref name="value"/>.</summary>
    public static Dictionary<string, object?> Eq(string field, object value)
    {
        var f = ValidateField(field);
        return new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["term"] = new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                [f] = FormatScalar(value),
            },
        };
    }

    /// <summary>Matches documents whose <paramref name="field"/> equals any of <paramref name="values"/>.</summary>
    public static Dictionary<string, object?> AnyOf<T>(string field, IEnumerable<T> values)
    {
        var f = ValidateField(field);
        if (values == null)
        {
            throw new KoshaConfigException("AnyOf needs at least one value");
        }

        var list = new List<string>();
        foreach (var v in values)
        {
            list.Add(FormatScalar(v));
        }

        if (list.Count == 0)
        {
            throw new KoshaConfigException("AnyOf needs at least one value");
        }

        return new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["terms"] = new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                [f] = list,
            },
        };
    }

    /// <summary>Matches documents whose <paramref name="field"/> falls within <paramref name="bounds"/>.</summary>
    public static Dictionary<string, object?> Range(string field, RangeBounds bounds)
    {
        var f = ValidateField(field);
        if (bounds == null)
        {
            throw new KoshaConfigException("Range needs at least one of Gt, Gte, Lt, Lte");
        }

        var b = new Dictionary<string, object?>(StringComparer.Ordinal);
        if (bounds.Gt != null) b["gt"] = FormatScalar(bounds.Gt);
        if (bounds.Gte != null) b["gte"] = FormatScalar(bounds.Gte);
        if (bounds.Lt != null) b["lt"] = FormatScalar(bounds.Lt);
        if (bounds.Lte != null) b["lte"] = FormatScalar(bounds.Lte);

        if (b.Count == 0)
        {
            throw new KoshaConfigException("Range needs at least one of Gt, Gte, Lt, Lte");
        }

        return new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["range"] = new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                [f] = b,
            },
        };
    }

    /// <summary>Matches keyword values starting with <paramref name="value"/>.</summary>
    public static Dictionary<string, object?> Prefix(string field, string value)
    {
        var f = ValidateField(field);
        if (value == null)
        {
            throw new KoshaConfigException("Prefix value must not be null");
        }

        return new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["prefix"] = new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                [f] = value,
            },
        };
    }

    /// <summary>Matches documents that contain <paramref name="field"/>.</summary>
    public static Dictionary<string, object?> Exists(string field)
    {
        var f = ValidateField(field);
        return new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["exists"] = new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                ["field"] = f,
            },
        };
    }

    /// <summary>Matches documents missing <paramref name="field"/>.</summary>
    public static Dictionary<string, object?> Missing(string field)
    {
        return new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["bool"] = new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                ["must_not"] = new List<Dictionary<string, object?>> { Exists(field) },
            },
        };
    }

    /// <summary>Matches documents satisfying every clause (<c>AND</c>).</summary>
    public static Dictionary<string, object?> AllOf(params Dictionary<string, object?>[] clauses)
        => AllOf((IEnumerable<Dictionary<string, object?>>)clauses);

    /// <summary>Matches documents satisfying every clause (<c>AND</c>).</summary>
    public static Dictionary<string, object?> AllOf(IEnumerable<Dictionary<string, object?>> clauses)
    {
        var list = ValidateClauses(clauses);
        return new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["bool"] = new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                ["must"] = list,
            },
        };
    }

    /// <summary>Matches documents satisfying at least one clause (<c>OR</c>).</summary>
    public static Dictionary<string, object?> Either(params Dictionary<string, object?>[] clauses)
        => Either((IEnumerable<Dictionary<string, object?>>)clauses);

    /// <summary>Matches documents satisfying at least one clause (<c>OR</c>).</summary>
    public static Dictionary<string, object?> Either(IEnumerable<Dictionary<string, object?>> clauses)
    {
        var list = ValidateClauses(clauses);
        return new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["bool"] = new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                ["should"] = list,
                ["minimum_should_match"] = 1,
            },
        };
    }

    /// <summary>Matches documents satisfying none of <paramref name="clauses"/> (<c>NOT</c>).</summary>
    public static Dictionary<string, object?> Not(params Dictionary<string, object?>[] clauses)
        => Not((IEnumerable<Dictionary<string, object?>>)clauses);

    /// <summary>Matches documents satisfying none of <paramref name="clauses"/> (<c>NOT</c>).</summary>
    public static Dictionary<string, object?> Not(IEnumerable<Dictionary<string, object?>> clauses)
    {
        var list = ValidateClauses(clauses);
        return new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["bool"] = new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                ["must_not"] = list,
            },
        };
    }

    /// <summary>Matches geo points within <paramref name="distance"/> (e.g. <c>"5km"</c>) of <paramref name="lat"/>/<paramref name="lon"/>.</summary>
    public static Dictionary<string, object?> GeoDistance(string field, double lat, double lon, string distance)
    {
        var f = ValidateField(field);
        if (!double.IsFinite(lat) || !double.IsFinite(lon))
        {
            throw new KoshaConfigException("GeoDistance lat and lon must be finite numbers");
        }
        if (string.IsNullOrWhiteSpace(distance))
        {
            throw new KoshaConfigException("GeoDistance distance must be a non-empty string");
        }

        return new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["geo_distance"] = new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                ["distance"] = distance,
                [f] = new Dictionary<string, object?>(StringComparer.Ordinal)
                {
                    ["lat"] = lat,
                    ["lon"] = lon,
                },
            },
        };
    }

    /// <summary>Terms aggregation bucketing by <paramref name="field"/>.</summary>
    public static Dictionary<string, object?> Terms(
        string field,
        int size = 10,
        IDictionary<string, Dictionary<string, object?>>? sub = null)
    {
        var f = ValidateField(field);
        if (size < 1)
        {
            throw new KoshaConfigException($"Terms size must be >= 1, got {size}");
        }

        return WithSub("terms", new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["field"] = f,
            ["size"] = size,
        }, sub);
    }

    /// <summary>Numeric histogram aggregation bucketing <paramref name="field"/> by <paramref name="interval"/>.</summary>
    public static Dictionary<string, object?> Histogram(
        string field,
        double interval,
        IDictionary<string, Dictionary<string, object?>>? sub = null)
    {
        var f = ValidateField(field);
        if (!double.IsFinite(interval) || interval <= 0)
        {
            throw new KoshaConfigException($"Histogram interval must be a finite positive number, got {interval}");
        }

        return WithSub("histogram", new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["field"] = f,
            ["interval"] = interval,
        }, sub);
    }

    /// <summary>
    /// Date histogram aggregation bucketing <paramref name="field"/> by either
    /// <paramref name="fixedInterval"/> (e.g. <c>"1d"</c>) or <paramref name="calendarInterval"/> (e.g. <c>"month"</c>).
    /// </summary>
    public static Dictionary<string, object?> DateHistogram(
        string field,
        string? fixedInterval = null,
        string? calendarInterval = null,
        string? timeZone = null,
        IDictionary<string, Dictionary<string, object?>>? sub = null)
    {
        var f = ValidateField(field);
        var hasFixed = !string.IsNullOrEmpty(fixedInterval);
        var hasCal = !string.IsNullOrEmpty(calendarInterval);
        if (hasFixed == hasCal)
        {
            throw new KoshaConfigException("DateHistogram needs exactly one of fixedInterval and calendarInterval");
        }

        var body = new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["field"] = f,
        };
        if (hasFixed) body["fixed_interval"] = fixedInterval;
        if (hasCal) body["calendar_interval"] = calendarInterval;
        if (!string.IsNullOrEmpty(timeZone)) body["time_zone"] = timeZone;

        return WithSub("date_histogram", body, sub);
    }

    /// <summary>
    /// Metric aggregation (<c>"min"</c>, <c>"max"</c>, <c>"sum"</c>, <c>"avg"</c>, <c>"value_count"</c>, <c>"cardinality"</c>).
    /// </summary>
    public static Dictionary<string, object?> Metric(string kind, string field)
    {
        var f = ValidateField(field);
        if (string.IsNullOrEmpty(kind) || !MetricKinds.Contains(kind))
        {
            throw new KoshaConfigException($"unknown metric \"{kind}\"");
        }

        return new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            [kind] = new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                ["field"] = f,
            },
        };
    }

    /// <summary>
    /// Normalizes a hand-written filter clause, coercing numeric, boolean, and date scalars
    /// inside <c>term</c>, <c>terms</c>, <c>range</c>, and <c>prefix</c> clauses to wire strings.
    /// </summary>
    public static object? NormalizeFilter(object? clause)
    {
        var unwrapped = Documents.UnwrapJsonElement(clause);
        if (unwrapped == null)
        {
            return null;
        }

        if (unwrapped is IReadOnlyDictionary<string, object?> roDict)
        {
            return NormalizeFilterDict(roDict);
        }
        if (unwrapped is IDictionary<string, object?> rwDict)
        {
            return NormalizeFilterDict(rwDict);
        }
        if (unwrapped is IDictionary nonGeneric)
        {
            var copy = new Dictionary<string, object?>(StringComparer.Ordinal);
            foreach (DictionaryEntry e in nonGeneric)
            {
                if (e.Key is string k)
                {
                    copy[k] = e.Value;
                }
            }
            return NormalizeFilterDict(copy);
        }
        if (unwrapped is not string && unwrapped is IEnumerable enumerable)
        {
            var list = new List<object?>();
            foreach (var item in enumerable)
            {
                list.Add(NormalizeFilter(item));
            }
            return list;
        }

        return unwrapped;
    }

    private static Dictionary<string, object?> NormalizeFilterDict(IEnumerable<KeyValuePair<string, object?>> dict)
    {
        var result = new Dictionary<string, object?>(StringComparer.Ordinal);
        foreach (var kv in dict)
        {
            var key = kv.Key;
            var val = Documents.UnwrapJsonElement(kv.Value);

            if (ValueClauses.Contains(key) && TryAsEntries(val, out var fieldEntries))
            {
                var normalizedFields = new Dictionary<string, object?>(StringComparer.Ordinal);
                foreach (var fe in fieldEntries)
                {
                    var fv = Documents.UnwrapJsonElement(fe.Value);
                    if (fv is not string && fv is not IDictionary && fv is IEnumerable arr)
                    {
                        var strList = new List<string>();
                        foreach (var elem in arr)
                        {
                            strList.Add(FormatScalar(elem));
                        }
                        normalizedFields[fe.Key] = strList;
                    }
                    else if (TryAsEntries(fv, out var boundEntries))
                    {
                        var normalizedBounds = new Dictionary<string, object?>(StringComparer.Ordinal);
                        foreach (var be in boundEntries)
                        {
                            normalizedBounds[be.Key] = RangeBoundKeys.Contains(be.Key)
                                ? FormatScalar(be.Value)
                                : NormalizeFilter(be.Value);
                        }
                        normalizedFields[fe.Key] = normalizedBounds;
                    }
                    else
                    {
                        normalizedFields[fe.Key] = FormatScalar(fv);
                    }
                }
                result[key] = normalizedFields;
            }
            else
            {
                result[key] = NormalizeFilter(val);
            }
        }
        return result;
    }

    private static bool TryAsEntries(object? val, out List<KeyValuePair<string, object?>> entries)
    {
        if (val is IReadOnlyDictionary<string, object?> roDict)
        {
            entries = roDict.ToList();
            return true;
        }
        if (val is IDictionary<string, object?> rwDict)
        {
            entries = rwDict.ToList();
            return true;
        }
        if (val is IDictionary nonGeneric)
        {
            entries = new List<KeyValuePair<string, object?>>();
            foreach (DictionaryEntry e in nonGeneric)
            {
                if (e.Key is string k)
                {
                    entries.Add(new KeyValuePair<string, object?>(k, e.Value));
                }
            }
            return true;
        }
        entries = null!;
        return false;
    }

    private static Dictionary<string, object?> WithSub(
        string kind,
        Dictionary<string, object?> body,
        IDictionary<string, Dictionary<string, object?>>? sub)
    {
        var agg = new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            [kind] = body,
        };
        if (sub != null && sub.Count > 0)
        {
            agg["aggs"] = new Dictionary<string, Dictionary<string, object?>>(sub, StringComparer.Ordinal);
        }
        return agg;
    }

    private static string ValidateField(string field)
    {
        if (string.IsNullOrEmpty(field))
        {
            throw new KoshaConfigException("filter field must be a non-empty string");
        }
        return field;
    }

    private static List<Dictionary<string, object?>> ValidateClauses(IEnumerable<Dictionary<string, object?>>? clauses)
    {
        if (clauses == null)
        {
            throw new KoshaConfigException("a boolean filter needs at least one clause");
        }

        var list = clauses.ToList();
        if (list.Count == 0)
        {
            throw new KoshaConfigException("a boolean filter needs at least one clause");
        }

        foreach (var c in list)
        {
            if (c == null || c.Count != 1)
            {
                throw new KoshaConfigException("each boolean filter clause must be a single-key dictionary");
            }
        }
        return list;
    }

    internal static string FormatScalar(object? raw)
    {
        var val = Documents.UnwrapJsonElement(raw);
        return val switch
        {
            string s => s,
            bool b => b ? "true" : "false",
            DateTime dt => KoshaJson.FormatDateTime(dt),
            DateTimeOffset dto => KoshaJson.FormatDateTimeOffset(dto),
            DateOnly d => KoshaJson.FormatDateOnly(d),
            not null when Documents.TryFormatNumber("filter", val, out var num) => num,
            _ => throw new KoshaConfigException(
                $"filter value must be a string, finite number, boolean, or DateTime/DateTimeOffset/DateOnly, got {val?.GetType().Name ?? "null"}"),
        };
    }
}
