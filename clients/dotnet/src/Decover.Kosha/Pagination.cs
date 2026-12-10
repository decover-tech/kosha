using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text.Json;
using Decover.Kosha.Generated;

namespace Decover.Kosha;

internal static class Pagination
{
    internal const int DefaultPageSize = 500;

    internal static (KoshaServiceSearchBody Body, List<string> Keys, List<bool> Descending, int PageSize) PreparePagedRequest(
        KoshaServiceSearchBody req,
        int pageSize)
    {
        if (req == null)
        {
            throw new KoshaConfigException("search_all request must not be null");
        }
        if (req.From.HasValue)
        {
            throw new KoshaConfigException("search_all pages with search_after; do not set from");
        }
        if (req.SearchAfter != null)
        {
            throw new KoshaConfigException("search_all sets search_after itself");
        }
        if (req.Rerank != null)
        {
            throw new KoshaConfigException("search_all cannot page a reranked search");
        }
        if (req.Knn != null ||
            req.Rank != null ||
            string.Equals(req.Mode, WireEnums.KoshaServiceSearchBodyModeSemantic, StringComparison.Ordinal) ||
            string.Equals(req.Mode, WireEnums.KoshaServiceSearchBodyModeHybrid, StringComparison.Ordinal))
        {
            throw new KoshaConfigException("search_all cannot page a kNN or hybrid search");
        }
        if (pageSize < 0)
        {
            throw new KoshaConfigException("page size must be positive");
        }

        var effectivePageSize = pageSize > 0
            ? pageSize
            : req.MaxResults is > 0 ? (int)req.MaxResults.Value : DefaultPageSize;

        if (effectivePageSize < 1)
        {
            throw new KoshaConfigException("page size must be positive");
        }

        // Shallow clone via wire JSON round-trip so caller's request object is never mutated.
        var body = KoshaJson.Deserialize<KoshaServiceSearchBody>(KoshaJson.SerializeToUtf8Bytes(req));

        var sort = body.Sort != null ? new List<JsonElement>(body.Sort) : new List<JsonElement>();
        var keys = new List<string>(sort.Count + 1);
        var descending = new List<bool>(sort.Count + 1);

        foreach (var entry in sort)
        {
            var key = ExtractSortKey(entry);
            keys.Add(key);
            descending.Add(IsDescending(entry, key));
        }

        if (keys.Count == 0 || !string.Equals(keys[^1], "_id", StringComparison.Ordinal))
        {
            sort.Add(KoshaJson.ToJsonElement(new Dictionary<string, object?>
            {
                ["_id"] = new Dictionary<string, object?> { ["order"] = "asc" },
            }));
            keys.Add("_id");
            descending.Add(false);
        }

        body.Sort = sort;
        body.MaxResults = effectivePageSize;

        if (body.SourceIncludes != null)
        {
            var includes = new List<string>(body.SourceIncludes);
            foreach (var k in keys)
            {
                if (k != "_id" && k != "_score" && !includes.Contains(k, StringComparer.Ordinal))
                {
                    includes.Add(k);
                }
            }
            body.SourceIncludes = includes;
        }

        if (body.SourceExcludes != null)
        {
            var keySet = new HashSet<string>(keys, StringComparer.Ordinal);
            body.SourceExcludes = body.SourceExcludes.Where(f => !keySet.Contains(f)).ToList();
        }

        return (body, keys, descending, effectivePageSize);
    }

    internal static async IAsyncEnumerable<V1ScoredDocument> ExecuteAsync(
        NativeNamespace ns,
        KoshaServiceSearchBody body,
        List<string> keys,
        List<bool> descending,
        int pageSize,
        CallOptions? callOptions,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        List<string>? cursor = null;

        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();

            if (cursor != null)
            {
                body.SearchAfter = cursor;
            }

            var page = await ns.SearchAsync(body, callOptions, cancellationToken).ConfigureAwait(false);
            var hits = page.Results;
            if (hits == null || hits.Count == 0)
            {
                yield break;
            }

            foreach (var hit in hits)
            {
                yield return hit;
            }

            if (hits.Count < pageSize)
            {
                yield break;
            }

            var nextCursor = CursorFor(hits[^1], keys, descending);
            if (cursor != null && cursor.SequenceEqual(nextCursor, StringComparer.Ordinal))
            {
                throw new KoshaConfigException(
                    "search_all: the cursor did not advance (is a sort field stored and returned?)");
            }
            cursor = nextCursor;
        }
    }

    /// <summary>
    /// Extracts the element the server sorts a stored field value by: a JSON list sorts by its
    /// smallest element ascending and largest descending, empty list as <c>""</c>.
    /// </summary>
    internal static string SortValueOf(string value, bool descending)
    {
        var trimmed = value.Trim();
        if (!value.StartsWith('[') || !trimmed.EndsWith(']'))
        {
            return value;
        }

        try
        {
            using var doc = JsonDocument.Parse(trimmed);
            if (doc.RootElement.ValueKind != JsonValueKind.Array)
            {
                return value;
            }

            var elements = new List<string>();
            foreach (var elem in doc.RootElement.EnumerateArray())
            {
                switch (elem.ValueKind)
                {
                    case JsonValueKind.String:
                        elements.Add(elem.GetString() ?? string.Empty);
                        break;
                    case JsonValueKind.Number:
                        elements.Add(elem.GetRawText());
                        break;
                    case JsonValueKind.True:
                        elements.Add("true");
                        break;
                    case JsonValueKind.False:
                        elements.Add("false");
                        break;
                }
            }

            if (elements.Count == 0)
            {
                return string.Empty;
            }

            var best = elements[0];
            for (var i = 1; i < elements.Count; i++)
            {
                var cmp = string.CompareOrdinal(elements[i], best);
                if (descending ? cmp > 0 : cmp < 0)
                {
                    best = elements[i];
                }
            }
            return best;
        }
        catch (JsonException)
        {
            return value;
        }
    }

    internal static List<string> CursorFor(V1ScoredDocument hit, IReadOnlyList<string> keys, IReadOnlyList<bool> descending)
    {
        var cursor = new List<string>(keys.Count);
        for (var i = 0; i < keys.Count; i++)
        {
            var key = keys[i];
            switch (key)
            {
                case "_id":
                    cursor.Add(hit.DocId ?? string.Empty);
                    break;
                case "_score":
                    cursor.Add((hit.Score ?? 0.0).ToString(CultureInfo.InvariantCulture));
                    break;
                default:
                    var found = string.Empty;
                    if (hit.Fields != null)
                    {
                        foreach (var f in hit.Fields)
                        {
                            if (string.Equals(f.Name, key, StringComparison.Ordinal))
                            {
                                found = SortValueOf(f.Value, i < descending.Count && descending[i]);
                                break;
                            }
                        }
                    }
                    cursor.Add(found);
                    break;
            }
        }
        return cursor;
    }

    private static string ExtractSortKey(JsonElement entry)
    {
        if (entry.ValueKind != JsonValueKind.Object)
        {
            throw new KoshaConfigException($"search_all: a sort entry must be an object, got {entry.GetRawText()}");
        }

        string? key = null;
        var count = 0;
        foreach (var prop in entry.EnumerateObject())
        {
            key = prop.Name;
            count++;
        }

        if (count != 1 || string.IsNullOrEmpty(key))
        {
            throw new KoshaConfigException($"search_all: a sort entry must name exactly one field, got {entry.GetRawText()}");
        }

        return key;
    }

    private static bool IsDescending(JsonElement entry, string key)
    {
        if (entry.ValueKind == JsonValueKind.Object &&
            entry.TryGetProperty(key, out var spec) &&
            spec.ValueKind == JsonValueKind.Object &&
            spec.TryGetProperty("order", out var order) &&
            order.ValueKind == JsonValueKind.String)
        {
            return string.Equals(order.GetString(), "desc", StringComparison.Ordinal);
        }
        return false;
    }
}
