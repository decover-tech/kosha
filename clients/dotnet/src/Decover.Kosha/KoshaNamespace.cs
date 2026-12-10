using System.Collections.ObjectModel;
using System.Runtime.CompilerServices;
using System.Text.Json.Serialization;
using Decover.Kosha.Generated;

namespace Decover.Kosha;

/// <summary>
/// Read freshness: <see cref="Strong"/> (default) or <see cref="Eventual"/>.
/// </summary>
public enum Consistency
{
    Strong,
    Eventual,
}

/// <summary>
/// How lexical query terms combine: <see cref="And"/> (every word) or <see cref="Or"/> (any word).
/// </summary>
public enum QueryOperator
{
    And,
    Or,
}

/// <summary>
/// Configuration for a <see cref="KoshaNamespace"/> handle.
/// </summary>
public sealed class NamespaceOptions
{
    /// <summary>Declared field type overrides (e.g. <c>{"status": "keyword", "count": "integer"}</c>).</summary>
    public IReadOnlyDictionary<string, string>? Types { get; init; }

    /// <summary>Default read consistency for searches and gets on this handle.</summary>
    public Consistency? Consistency { get; init; }
}

/// <summary>
/// Options for <see cref="KoshaNamespace.GetAsync"/>.
/// </summary>
public sealed class GetOptions
{
    /// <summary>Return only these stored fields (the <c>id</c> field is always included).</summary>
    public IReadOnlyList<string>? Select { get; init; }

    /// <summary>Override read consistency for this fetch.</summary>
    public Consistency? Consistency { get; init; }
}

/// <summary>
/// Reranker configuration attached to search requests.
/// </summary>
public sealed class RerankOptions
{
    [JsonPropertyName("provider")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? Provider { get; init; }

    [JsonPropertyName("model")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? Model { get; init; }

    [JsonPropertyName("field")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? Field { get; init; }

    [JsonPropertyName("query")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? Query { get; init; }

    [JsonPropertyName("top_n")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public int? TopN { get; init; }

    [JsonPropertyName("timeout_ms")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public int? TimeoutMs { get; init; }
}

/// <summary>
/// Options for lexical searches (<see cref="KoshaNamespace.SearchAsync"/>).
/// </summary>
public sealed class SearchOptions
{
    /// <summary>Filter clause built with <see cref="F"/> or raw dictionary.</summary>
    public Dictionary<string, object?>? Filter { get; init; }

    /// <summary>Restrict the query to these Text fields, optionally boosted (<c>"title^2"</c>).</summary>
    public IReadOnlyList<string>? Fields { get; init; }

    /// <summary>Return only these stored fields.</summary>
    public IReadOnlyList<string>? Select { get; init; }

    /// <summary>Maximum hits to return (<c>null</c>: 10; <c>0</c>: no hits).</summary>
    public int? Limit { get; init; }

    /// <summary>Number of hits to skip.</summary>
    public int? Offset { get; init; }

    /// <summary>Sort keys: <c>"field"</c> (ascending) or <c>"-field"</c> (descending).</summary>
    public IReadOnlyList<string>? Sort { get; init; }

    /// <summary>Fields to highlight (returns snippets on each hit's <see cref="SearchHit.Highlight"/>).</summary>
    public IReadOnlyList<string>? Highlight { get; init; }

    /// <summary>Highlight tags <c>(Pre, Post)</c> around matched terms. Requires <see cref="Highlight"/>.</summary>
    public (string Pre, string Post)? HighlightTags { get; init; }

    /// <summary>How query words combine (<see cref="QueryOperator.And"/> or <see cref="QueryOperator.Or"/>).</summary>
    public QueryOperator? Operator { get; init; }

    /// <summary>Optional reranker specification.</summary>
    public RerankOptions? Rerank { get; init; }

    /// <summary>Read consistency override (<see cref="Decover.Kosha.Consistency.Strong"/> or <see cref="Decover.Kosha.Consistency.Eventual"/>).</summary>
    public Consistency? Consistency { get; init; }

    /// <summary>Count every matching document instead of stopping at the server's cap.</summary>
    public bool ExactTotal { get; init; }

    /// <summary>Include per-stage query timings in <see cref="SearchDiagnostics.Timings"/>.</summary>
    public bool Timings { get; init; }
}

/// <summary>
/// Options for kNN semantic searches (<see cref="KoshaNamespace.SemanticSearchAsync"/>).
/// Provide exactly one of <see cref="Text"/> or <see cref="Vector"/>.
/// </summary>
public sealed class SemanticOptions
{
    /// <summary>Query text embedded by the namespace's configured embedding model.</summary>
    public string? Text { get; init; }

    /// <summary>Precomputed query embedding vector.</summary>
    public IReadOnlyList<double>? Vector { get; init; }

    /// <summary>Number of nearest neighbors to return (default: 10).</summary>
    public int K { get; init; } = 10;

    /// <summary>Candidate pool size for HNSW search.</summary>
    public int? NumCandidates { get; init; }

    /// <summary>Pre-filter clause.</summary>
    public Dictionary<string, object?>? Filter { get; init; }

    /// <summary>Return only these stored fields.</summary>
    public IReadOnlyList<string>? Select { get; init; }

    /// <summary>Optional reranker specification.</summary>
    public RerankOptions? Rerank { get; init; }

    /// <summary>Read consistency override.</summary>
    public Consistency? Consistency { get; init; }
}

/// <summary>
/// Options for hybrid lexical + kNN searches fused with RRF (<see cref="KoshaNamespace.HybridSearchAsync"/>).
/// </summary>
public sealed class HybridOptions
{
    /// <summary>Optional query vector (if omitted, embeds <see cref="SemanticText"/> or lexical text).</summary>
    public IReadOnlyList<double>? Vector { get; init; }

    /// <summary>Optional separate text for the semantic side (cannot be combined with <see cref="Vector"/>).</summary>
    public string? SemanticText { get; init; }

    /// <summary>Number of kNN candidates to retrieve before fusion (default: 50).</summary>
    public int K { get; init; } = 50;

    /// <summary>Maximum fused hits to return (default: 10).</summary>
    public int? Limit { get; init; }

    /// <summary>Filter clause applied to both lexical and kNN sides.</summary>
    public Dictionary<string, object?>? Filter { get; init; }

    /// <summary>Return only these stored fields.</summary>
    public IReadOnlyList<string>? Select { get; init; }

    /// <summary>Optional reranker specification.</summary>
    public RerankOptions? Rerank { get; init; }

    /// <summary>RRF rank constant (<c>k</c> in <c>1/(k+rank)</c>).</summary>
    public int? RankConstant { get; init; }

    /// <summary>Read consistency override.</summary>
    public Consistency? Consistency { get; init; }
}

/// <summary>
/// Match count returned by <see cref="KoshaNamespace.CountAsync"/>.
/// </summary>
public sealed class CountResult
{
    public long Count { get; init; }

    /// <summary><c>false</c> when <see cref="Count"/> is a lower bound.</summary>
    public bool Exact { get; init; }

    public SearchDiagnostics Diagnostics { get; init; } = new();
}

/// <summary>
/// One query passed to <see cref="KoshaNamespace.SearchManyAsync"/>.
/// </summary>
public sealed class SearchQuery
{
    public string Text { get; init; } = string.Empty;
    public SearchOptions? Options { get; init; }
    public CallOptions? CallOptions { get; init; }
}

/// <summary>
/// One outcome of <see cref="KoshaNamespace.SearchManyAsync"/>, returned in input order.
/// </summary>
public sealed class SearchOutcome
{
    public int Index { get; init; }
    public bool IsSuccess => Error == null;
    public SearchResult? Result { get; init; }
    public KoshaException? Error { get; init; }
}

/// <summary>
/// Immutable, thread-safe handle on one Kosha namespace reading and writing ordinary documents
/// (<c>clients/SDK.md</c>). Creating a handle sends nothing.
/// </summary>
public sealed class KoshaNamespace
{
    /// <summary>Maximum concurrency permitted for <see cref="SearchManyAsync"/>.</summary>
    public const int MaxSearchManyConcurrency = 32;

    /// <summary>Namespace name.</summary>
    public string Name { get; }

    /// <summary>Declared field type overrides for this handle.</summary>
    public IReadOnlyDictionary<string, FieldType> Types { get; }

    /// <summary>Default read consistency for this handle, if set.</summary>
    public Consistency? Consistency { get; }

    /// <summary>Wire-level handle taking field arrays and raw <c>/v1</c> bodies.</summary>
    public NativeNamespace Native { get; }

    internal KoshaNamespace(NativeNamespace native, NamespaceOptions? options = null)
    {
        Native = native ?? throw new ArgumentNullException(nameof(native));
        if (string.IsNullOrEmpty(native.Name))
        {
            throw new KoshaConfigException("namespace name is empty");
        }
        Name = native.Name;
        var normalized = Documents.NormalizeTypes(options?.Types);
        Types = new ReadOnlyDictionary<string, FieldType>(normalized);
        Consistency = options?.Consistency;
    }

    private KoshaNamespace(
        NativeNamespace native,
        Dictionary<string, FieldType> normalizedTypes,
        Consistency? consistency)
    {
        Native = native;
        Name = native.Name;
        Types = new ReadOnlyDictionary<string, FieldType>(normalizedTypes);
        Consistency = consistency;
    }

    /// <summary>
    /// Returns a new immutable handle merging <paramref name="options"/> onto this handle's options.
    /// </summary>
    public KoshaNamespace WithOptions(NamespaceOptions options)
    {
        if (options == null)
        {
            throw new KoshaConfigException("options must not be null");
        }

        var merged = new Dictionary<string, FieldType>(Types, StringComparer.Ordinal);
        if (options.Types != null)
        {
            foreach (var kv in Documents.NormalizeTypes(options.Types))
            {
                merged[kv.Key] = kv.Value;
            }
        }
        var consistency = options.Consistency ?? Consistency;
        return new KoshaNamespace(Native, merged, consistency);
    }

    /// <summary>
    /// Creates the namespace. When <paramref name="existOk"/> is <c>true</c>, an existing namespace
    /// returns <c>false</c> instead of throwing.
    /// </summary>
    public async Task<bool> CreateAsync(
        V1NamespaceSchema? schema = null,
        bool existOk = true,
        CallOptions? callOptions = null,
        CancellationToken cancellationToken = default)
    {
        try
        {
            await Native.Client.CreateNamespaceAsync(Name, schema, callOptions, cancellationToken)
                .ConfigureAwait(false);
            return true;
        }
        catch (KoshaException ex) when (existOk && ex.IsConflict && (ex.Code is "already_exists" or "unknown"))
        {
            return false;
        }
    }

    /// <summary>Returns the namespace's schema.</summary>
    public Task<V1GetNamespaceSchemaResponse> GetSchemaAsync(
        CallOptions? callOptions = null,
        CancellationToken cancellationToken = default)
    {
        return Native.GetSchemaAsync(callOptions, cancellationToken);
    }

    /// <summary>Declares field types and embedding configuration; repeatable.</summary>
    public Task<V1PutNamespaceSchemaResponse> PutSchemaAsync(
        V1NamespaceSchema schema,
        CallOptions? callOptions = null,
        CancellationToken cancellationToken = default)
    {
        return Native.PutSchemaAsync(schema, callOptions, cancellationToken);
    }

    /// <summary>Configures the shard count (<c>1..=256</c>) before the first write.</summary>
    public Task<V1PutShardsResponse> SetShardsAsync(
        long shards,
        CallOptions? callOptions = null,
        CancellationToken cancellationToken = default)
    {
        return Native.SetShardsAsync(shards, callOptions, cancellationToken);
    }

    /// <summary>Deletes this namespace and all of its documents.</summary>
    public Task<V1DeleteNamespaceResponse> DropAsync(
        CallOptions? callOptions = null,
        CancellationToken cancellationToken = default)
    {
        return Native.Client.DeleteNamespaceAsync(Name, callOptions, cancellationToken);
    }

    /// <summary>Writes a single whole document, replacing any stored copy with its id.</summary>
    public Task<long> UpsertAsync(
        Dictionary<string, object?> document,
        CallOptions? callOptions = null,
        CancellationToken cancellationToken = default)
    {
        if (document == null)
        {
            throw new KoshaConfigException("document must not be null");
        }
        return UpsertAsync(new[] { document }, callOptions, cancellationToken);
    }

    /// <summary>Writes whole documents: each replaces any stored document with its id.</summary>
    public async Task<long> UpsertAsync(
        IEnumerable<Dictionary<string, object?>> documents,
        CallOptions? callOptions = null,
        CancellationToken cancellationToken = default)
    {
        if (documents == null)
        {
            throw new KoshaConfigException("documents must not be null");
        }
        var wire = new List<V1Document>();
        foreach (var doc in documents)
        {
            wire.Add(Documents.EncodeDocument(doc, Types, partial: false));
        }
        var resp = await Native.UpsertAsync(wire, callOptions, cancellationToken).ConfigureAwait(false);
        return resp.IndexedCount ?? wire.Count;
    }

    /// <summary>Merges a single partial document into its stored copy; omitted fields are kept.</summary>
    public Task<long> UpdateAsync(
        Dictionary<string, object?> document,
        CallOptions? callOptions = null,
        CancellationToken cancellationToken = default)
    {
        if (document == null)
        {
            throw new KoshaConfigException("document must not be null");
        }
        return UpdateAsync(new[] { document }, callOptions, cancellationToken);
    }

    /// <summary>Merges partial documents into stored copies; omitted fields are kept and <c>null</c> values are rejected.</summary>
    public async Task<long> UpdateAsync(
        IEnumerable<Dictionary<string, object?>> documents,
        CallOptions? callOptions = null,
        CancellationToken cancellationToken = default)
    {
        if (documents == null)
        {
            throw new KoshaConfigException("documents must not be null");
        }
        var wire = new List<V1Document>();
        foreach (var doc in documents)
        {
            wire.Add(Documents.EncodeDocument(doc, Types, partial: true));
        }
        var resp = await Native.MergeAsync(wire, callOptions, cancellationToken).ConfigureAwait(false);
        return resp.IndexedCount ?? wire.Count;
    }

    /// <summary>Upserts ordinary documents in count/byte-capped batches preserving duplicate-id ordering.</summary>
    public Task<BulkResult> BulkUpsertAsync(
        IEnumerable<Dictionary<string, object?>> documents,
        BulkOptions? options = null,
        CallOptions? callOptions = null,
        CancellationToken cancellationToken = default)
    {
        if (documents == null)
        {
            throw new KoshaConfigException("documents must not be null");
        }
        return Native.BulkIndexAsync(EncodeStreamAsync(documents), options, callOptions, cancellationToken);
    }

    /// <summary>Upserts an async stream of ordinary documents in count/byte-capped batches preserving duplicate-id ordering.</summary>
    public Task<BulkResult> BulkUpsertAsync(
        IAsyncEnumerable<Dictionary<string, object?>> documents,
        BulkOptions? options = null,
        CallOptions? callOptions = null,
        CancellationToken cancellationToken = default)
    {
        if (documents == null)
        {
            throw new KoshaConfigException("documents must not be null");
        }
        return Native.BulkIndexAsync(EncodeAsyncStreamAsync(documents, cancellationToken), options, callOptions, cancellationToken);
    }

    /// <summary>Deletes documents by id.</summary>
    public Task<long> DeleteAsync(
        IEnumerable<string> ids,
        CallOptions? callOptions = null,
        CancellationToken cancellationToken = default)
    {
        var list = ValidateIdList(ids);
        var filter = new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["terms"] = new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                ["id"] = list,
            },
        };
        return DeleteWhereAsync(filter, callOptions, cancellationToken);
    }

    /// <summary>Deletes every document matching <paramref name="filter"/>.</summary>
    public async Task<long> DeleteWhereAsync(
        Dictionary<string, object?> filter,
        CallOptions? callOptions = null,
        CancellationToken cancellationToken = default)
    {
        if (filter == null || filter.Count == 0)
        {
            throw new KoshaConfigException("DeleteWhereAsync needs a non-empty filter");
        }
        var body = new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["filter"] = F.NormalizeFilter(filter),
        };
        var resp = await Native.Client
            .RequestAsync<V1DeleteByQueryResponse>(
                HttpMethod.Post,
                Native.BuildPath("delete"),
                body,
                callOptions,
                cancellationToken)
            .ConfigureAwait(false);
        return resp.Deleted ?? 0;
    }

    /// <summary>Persists buffered writes now. Never needed before a strong read.</summary>
    public Task<V1FlushResponse> FlushAsync(
        CallOptions? callOptions = null,
        CancellationToken cancellationToken = default)
    {
        return Native.FlushAsync(callOptions, cancellationToken);
    }

    /// <summary>Reports the namespace's document count and storage stats.</summary>
    public Task<V1GetStatsResponse> StatsAsync(
        CallOptions? callOptions = null,
        CancellationToken cancellationToken = default)
    {
        return Native.StatsAsync(callOptions, cancellationToken);
    }

    /// <summary>Fetches a single stored document by id, or <c>null</c> if not found.</summary>
    public async Task<Dictionary<string, object?>?> GetAsync(
        string id,
        GetOptions? options = null,
        CallOptions? callOptions = null,
        CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrEmpty(id))
        {
            throw new KoshaConfigException("id is empty");
        }

        var body = new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["query_text"] = string.Empty,
            ["filter"] = new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                ["match_all"] = new Dictionary<string, object?>(StringComparer.Ordinal),
            },
            ["max_results"] = 1,
            ["sort"] = new List<Dictionary<string, object?>>
            {
                new(StringComparer.Ordinal)
                {
                    ["_id"] = new Dictionary<string, object?>(StringComparer.Ordinal)
                    {
                        ["order"] = "desc",
                    },
                },
            },
            ["search_after"] = new List<string> { id + "\0" },
        };

        if (options?.Select != null)
        {
            var includes = ValidateStringList("Select", options.Select, nonEmpty: false);
            if (!includes.Contains("id", StringComparer.Ordinal))
            {
                includes.Add("id");
            }
            body["source_includes"] = includes;
        }

        if (options?.Consistency is { } c)
        {
            body["consistency"] = ConsistencyToWire(c);
        }

        var res = await RunSearchBodyAsync(body, callOptions, cancellationToken).ConfigureAwait(false);
        foreach (var hit in res.Hits)
        {
            if (string.Equals(hit.Id, id, StringComparison.Ordinal))
            {
                return hit.Document;
            }
        }
        return null;
    }

    /// <summary>Reports which of <paramref name="ids"/> are stored.</summary>
    public Task<V1ExistsResponse> ExistsAsync(
        IEnumerable<string> ids,
        CallOptions? callOptions = null,
        CancellationToken cancellationToken = default)
    {
        var list = ValidateIdList(ids);
        return Native.ExistsAsync(list, callOptions, cancellationToken);
    }

    /// <summary>Runs a lexical (BM25) search; no embeddings needed.</summary>
    public Task<SearchResult> SearchAsync(
        string text = "",
        SearchOptions? options = null,
        CallOptions? callOptions = null,
        CancellationToken cancellationToken = default)
    {
        var body = BuildSearchBody(text, options);
        return RunSearchBodyAsync(body, callOptions, cancellationToken);
    }

    /// <summary>Runs a kNN semantic search on <paramref name="field"/>.</summary>
    public Task<SearchResult> SemanticSearchAsync(
        string field,
        SemanticOptions options,
        CallOptions? callOptions = null,
        CancellationToken cancellationToken = default)
    {
        if (options == null)
        {
            throw new KoshaConfigException("SemanticOptions must not be null");
        }
        var k = options.K == 0 ? 10 : options.K;
        var body = BuildSearchBody(string.Empty, new SearchOptions
        {
            Limit = k,
            Select = options.Select,
            Rerank = options.Rerank,
            Consistency = options.Consistency,
        });
        body.Remove("filter");
        body["knn"] = BuildKnnClause(field, options.Text, options.Vector, k, options.NumCandidates, options.Filter);
        body["mode"] = WireEnums.KoshaServiceSearchBodyModeSemantic;
        return RunSearchBodyAsync(body, callOptions, cancellationToken);
    }

    /// <summary>Fuses lexical and kNN results with RRF.</summary>
    public Task<SearchResult> HybridSearchAsync(
        string text,
        string field,
        HybridOptions? options = null,
        CallOptions? callOptions = null,
        CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrEmpty(text))
        {
            throw new KoshaConfigException("hybrid search needs the lexical text");
        }

        var opts = options ?? new HybridOptions();
        if (opts.Vector != null && !string.IsNullOrEmpty(opts.SemanticText))
        {
            throw new KoshaConfigException("HybridSearchAsync accepts at most one of Vector and SemanticText");
        }

        var body = BuildSearchBody(text, new SearchOptions
        {
            Limit = opts.Limit,
            Filter = opts.Filter,
            Select = opts.Select,
            Rerank = opts.Rerank,
            Consistency = opts.Consistency,
        });

        string? semanticText = opts.Vector == null
            ? (string.IsNullOrEmpty(opts.SemanticText) ? text : opts.SemanticText)
            : null;
        var k = opts.K == 0 ? 50 : opts.K;
        body["knn"] = BuildKnnClause(field, semanticText, opts.Vector, k, null, opts.Filter);
        body["mode"] = WireEnums.KoshaServiceSearchBodyModeHybrid;

        if (opts.RankConstant.HasValue)
        {
            if (opts.RankConstant.Value < 1)
            {
                throw new KoshaConfigException($"RankConstant must be >= 1, got {opts.RankConstant.Value}");
            }
            body["rank"] = new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                ["rrf"] = new Dictionary<string, object?>(StringComparer.Ordinal)
                {
                    ["rank_constant"] = opts.RankConstant.Value,
                },
            };
        }

        return RunSearchBodyAsync(body, callOptions, cancellationToken);
    }

    /// <summary>Counts documents matching <paramref name="filter"/> (<c>null</c>: all documents).</summary>
    public async Task<CountResult> CountAsync(
        Dictionary<string, object?>? filter = null,
        bool exact = true,
        CallOptions? callOptions = null,
        CancellationToken cancellationToken = default)
    {
        var body = BuildSearchBody(string.Empty, new SearchOptions
        {
            Filter = filter,
            Limit = 0,
        });
        body["exact_total_hits"] = exact;
        var res = await RunSearchBodyAsync(body, callOptions, cancellationToken).ConfigureAwait(false);
        return new CountResult
        {
            Count = res.Total,
            Exact = res.TotalExact,
            Diagnostics = res.Diagnostics,
        };
    }

    /// <summary>Runs named aggregations over documents matching <paramref name="filter"/> (<c>null</c>: all documents).</summary>
    public Task<SearchResult> AggregateAsync(
        IDictionary<string, Dictionary<string, object?>> aggs,
        Dictionary<string, object?>? filter = null,
        CallOptions? callOptions = null,
        CancellationToken cancellationToken = default)
    {
        if (aggs == null || aggs.Count == 0)
        {
            throw new KoshaConfigException("AggregateAsync needs named aggregations");
        }
        var body = BuildSearchBody(string.Empty, new SearchOptions
        {
            Filter = filter,
            Limit = 0,
        });
        body["aggs"] = new Dictionary<string, Dictionary<string, object?>>(aggs, StringComparer.Ordinal);
        return RunSearchBodyAsync(body, callOptions, cancellationToken);
    }

    /// <summary>
    /// Iterates every matching hit by stable cursor (<c>search_after</c>).
    /// Rejects <see cref="SearchOptions.Offset"/>, <see cref="SearchOptions.Rerank"/>,
    /// <see cref="SearchOptions.Highlight"/>, <see cref="SearchOptions.HighlightTags"/>, and <see cref="SearchOptions.Limit"/>.
    /// </summary>
    public async IAsyncEnumerable<SearchHit> IterateAsync(
        string text = "",
        SearchOptions? options = null,
        int pageSize = Pagination.DefaultPageSize,
        CallOptions? callOptions = null,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        if (options != null &&
            (options.Offset.HasValue ||
             options.Rerank != null ||
             (options.Highlight != null && options.Highlight.Count > 0) ||
             options.HighlightTags.HasValue ||
             options.Limit.HasValue))
        {
            throw new KoshaConfigException(
                "IterateAsync pages with a cursor; Offset, Limit, Rerank, and Highlight are not supported (use SearchAsync)");
        }

        if (pageSize < 1)
        {
            throw new KoshaConfigException($"pageSize must be >= 1, got {pageSize}");
        }

        var merged = new SearchOptions
        {
            Filter = options?.Filter,
            Fields = options?.Fields,
            Select = options?.Select,
            Limit = pageSize,
            Sort = options?.Sort,
            Operator = options?.Operator,
            Consistency = options?.Consistency ?? Consistency,
            ExactTotal = options?.ExactTotal ?? false,
            Timings = options?.Timings ?? false,
        };

        var bodyDict = BuildSearchBody(text, merged);
        var wireReq = KoshaJson.Deserialize<KoshaServiceSearchBody>(KoshaJson.SerializeToUtf8Bytes(bodyDict));

        await foreach (var wireHit in Native.SearchAllAsync(wireReq, pageSize, callOptions, cancellationToken)
            .ConfigureAwait(false))
        {
            yield return Documents.DecodeHit(wireHit);
        }
    }

    /// <summary>
    /// Runs independent searches concurrently with bounded client-side fan-out (capped at 32).
    /// Outcomes return in input order; one failed query records its error in place without failing siblings.
    /// Cancelling <paramref name="cancellationToken"/> stops all in-flight queries.
    /// </summary>
    public async Task<IReadOnlyList<SearchOutcome>> SearchManyAsync(
        IEnumerable<SearchQuery> queries,
        int concurrency = 4,
        CallOptions? callOptions = null,
        CancellationToken cancellationToken = default)
    {
        if (queries == null)
        {
            throw new KoshaConfigException("queries must not be null");
        }
        if (concurrency < 1 || concurrency > MaxSearchManyConcurrency)
        {
            throw new KoshaConfigException($"concurrency must be between 1 and {MaxSearchManyConcurrency}, got {concurrency}");
        }

        var queryList = queries.ToList();
        var prepared = new List<(Dictionary<string, object?> Body, CallOptions? Opts)>(queryList.Count);
        foreach (var q in queryList)
        {
            if (q == null)
            {
                throw new KoshaConfigException("SearchManyAsync query entry must not be null");
            }
            prepared.Add((BuildSearchBody(q.Text, q.Options), q.CallOptions ?? callOptions));
        }

        if (prepared.Count == 0)
        {
            return Array.Empty<SearchOutcome>();
        }

        var outcomes = new SearchOutcome[prepared.Count];
        using var sem = new SemaphoreSlim(concurrency, concurrency);
        var tasks = new List<Task>(prepared.Count);

        for (var i = 0; i < prepared.Count; i++)
        {
            var index = i;
            var (body, qOpts) = prepared[index];
            tasks.Add(RunOneAsync(index, body, qOpts));
        }

        await Task.WhenAll(tasks).ConfigureAwait(false);
        return outcomes;

        async Task RunOneAsync(int index, Dictionary<string, object?> body, CallOptions? qOpts)
        {
            await sem.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                var res = await RunSearchBodyAsync(body, qOpts, cancellationToken).ConfigureAwait(false);
                outcomes[index] = new SearchOutcome { Index = index, Result = res };
            }
            catch (KoshaException ex)
            {
                outcomes[index] = new SearchOutcome { Index = index, Error = ex };
            }
            finally
            {
                sem.Release();
            }
        }
    }

    /// <summary>Creates a copy-on-write branch and returns a handle to it.</summary>
    public async Task<KoshaNamespace> CreateBranchAsync(
        string name,
        CallOptions? callOptions = null,
        CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(name))
        {
            throw new KoshaConfigException("branch name is empty");
        }

        var body = new KoshaServiceBranchNamespaceBody { Name = name };
        await Native.Client
            .RequestAsync<V1BranchNamespaceResponse>(
                HttpMethod.Post,
                Native.BuildPath("branch"),
                body,
                callOptions,
                cancellationToken)
            .ConfigureAwait(false);

        var copiedTypes = new Dictionary<string, FieldType>(Types, StringComparer.Ordinal);
        return new KoshaNamespace(Native.Client.NativeNamespace(name), copiedTypes, Consistency);
    }

    /// <summary>Lists the namespace's branches.</summary>
    public async Task<IReadOnlyList<V1NamespaceBranch>> ListBranchesAsync(
        CallOptions? callOptions = null,
        CancellationToken cancellationToken = default)
    {
        var resp = await Native.Client
            .RequestAsync<V1ListBranchesResponse>(
                HttpMethod.Get,
                Native.BuildPath("branches"),
                null,
                callOptions,
                cancellationToken)
            .ConfigureAwait(false);
        return resp.Branches ?? (IReadOnlyList<V1NamespaceBranch>)Array.Empty<V1NamespaceBranch>();
    }

    /// <summary>Deletes this namespace, which must be a branch.</summary>
    public Task<V1DeleteBranchResponse> DeleteBranchAsync(
        CallOptions? callOptions = null,
        CancellationToken cancellationToken = default)
    {
        return Native.Client.RequestAsync<V1DeleteBranchResponse>(
            HttpMethod.Delete,
            Native.BuildPath("branch"),
            null,
            callOptions,
            cancellationToken);
    }

    private async Task<SearchResult> RunSearchBodyAsync(
        Dictionary<string, object?> body,
        CallOptions? callOptions,
        CancellationToken cancellationToken)
    {
        if (Consistency.HasValue && !body.ContainsKey("consistency"))
        {
            body["consistency"] = ConsistencyToWire(Consistency.Value);
        }

        var rawBytes = await Native.Client
            .RequestBytesAsync(HttpMethod.Post, Native.BuildPath("search"), body, callOptions, cancellationToken)
            .ConfigureAwait(false);
        return Documents.DecodeSearch(rawBytes);
    }

    private async IAsyncEnumerable<V1Document> EncodeStreamAsync(IEnumerable<Dictionary<string, object?>> docs)
    {
        foreach (var d in docs)
        {
            yield return Documents.EncodeDocument(d, Types, partial: false);
        }
        await Task.CompletedTask;
    }

    private async IAsyncEnumerable<V1Document> EncodeAsyncStreamAsync(
        IAsyncEnumerable<Dictionary<string, object?>> docs,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        await foreach (var d in docs.WithCancellation(cancellationToken).ConfigureAwait(false))
        {
            yield return Documents.EncodeDocument(d, Types, partial: false);
        }
    }

    /// <summary>
    /// Builds the native <c>/v1</c> search request dictionary for <paramref name="text"/> and <paramref name="options"/>.
    /// </summary>
    public static Dictionary<string, object?> BuildSearchBody(string text, SearchOptions? options = null)
    {
        if (text == null)
        {
            throw new KoshaConfigException("search text must not be null");
        }

        var o = options ?? new SearchOptions();
        var limit = o.Limit ?? 10;
        if (limit < 0)
        {
            throw new KoshaConfigException($"Limit must be >= 0, got {limit}");
        }

        var body = new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["query_text"] = text,
            ["max_results"] = limit,
        };

        if (o.Filter != null)
        {
            body["filter"] = F.NormalizeFilter(o.Filter);
        }
        else if (text.Length == 0)
        {
            body["filter"] = new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                ["match_all"] = new Dictionary<string, object?>(StringComparer.Ordinal),
            };
        }

        if (o.Fields != null)
        {
            body["fields"] = ValidateStringList("Fields", o.Fields, nonEmpty: false);
        }

        if (o.Select != null)
        {
            body["source_includes"] = ValidateStringList("Select", o.Select, nonEmpty: false);
        }

        if (o.Offset.HasValue)
        {
            if (o.Offset.Value < 0)
            {
                throw new KoshaConfigException($"Offset must be >= 0, got {o.Offset.Value}");
            }
            if (o.Offset.Value > 0)
            {
                body["from"] = o.Offset.Value;
            }
        }

        if (o.Sort != null && o.Sort.Count > 0)
        {
            var sorts = new List<Dictionary<string, object?>>(o.Sort.Count);
            foreach (var entry in o.Sort)
            {
                if (string.IsNullOrEmpty(entry) || entry == "-")
                {
                    throw new KoshaConfigException("empty sort field");
                }
                var desc = entry.StartsWith('-');
                var fieldName = desc ? entry[1..] : entry;
                sorts.Add(new Dictionary<string, object?>(StringComparer.Ordinal)
                {
                    [fieldName] = new Dictionary<string, object?>(StringComparer.Ordinal)
                    {
                        ["order"] = desc ? "desc" : "asc",
                    },
                });
            }
            body["sort"] = sorts;
        }

        if (o.Highlight != null && o.Highlight.Count > 0)
        {
            var hlFields = new Dictionary<string, object?>(StringComparer.Ordinal);
            foreach (var h in ValidateStringList("Highlight", o.Highlight, nonEmpty: true))
            {
                hlFields[h] = new Dictionary<string, object?>(StringComparer.Ordinal);
            }
            var hl = new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                ["fields"] = hlFields,
            };
            if (o.HighlightTags is { } tags)
            {
                hl["pre_tags"] = new List<string> { tags.Pre ?? string.Empty };
                hl["post_tags"] = new List<string> { tags.Post ?? string.Empty };
            }
            body["highlight"] = hl;
        }
        else if (o.HighlightTags.HasValue)
        {
            throw new KoshaConfigException("HighlightTags needs Highlight (the fields to highlight)");
        }

        if (o.Operator is { } op)
        {
            body["operator"] = op switch
            {
                QueryOperator.And => WireEnums.KoshaServiceSearchBodyOperatorAnd,
                QueryOperator.Or => WireEnums.KoshaServiceSearchBodyOperatorOr,
                _ => throw new KoshaConfigException($"unsupported operator {op}"),
            };
        }

        if (o.Rerank != null)
        {
            body["rerank"] = o.Rerank;
        }

        if (o.Consistency is { } c)
        {
            body["consistency"] = ConsistencyToWire(c);
        }

        if (o.ExactTotal)
        {
            body["exact_total_hits"] = true;
        }

        if (o.Timings)
        {
            body["timings"] = true;
        }

        return body;
    }

    private static Dictionary<string, object?> BuildKnnClause(
        string field,
        string? text,
        IReadOnlyList<double>? vector,
        int k,
        int? numCandidates,
        Dictionary<string, object?>? filter)
    {
        if (string.IsNullOrEmpty(field))
        {
            throw new KoshaConfigException("semantic search needs the vector field name");
        }
        var hasText = !string.IsNullOrEmpty(text);
        var hasVec = vector != null;
        if (hasText == hasVec)
        {
            throw new KoshaConfigException(
                "semantic search needs exactly one of Text (embedded by the namespace's configured model) and Vector");
        }
        if (k < 1)
        {
            throw new KoshaConfigException($"K must be >= 1, got {k}");
        }

        var clause = new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["field"] = field,
            ["k"] = k,
        };

        if (hasText)
        {
            clause["query_text"] = text;
        }
        else if (vector != null)
        {
            if (vector.Count == 0)
            {
                throw new KoshaConfigException("Vector must be a non-empty list of finite numbers");
            }
            var vecList = new List<double>(vector.Count);
            foreach (var v in vector)
            {
                if (!double.IsFinite(v))
                {
                    throw new KoshaConfigException($"Vector contains non-finite value {v}");
                }
                vecList.Add(v);
            }
            clause["vector"] = vecList;
        }

        if (numCandidates.HasValue)
        {
            if (numCandidates.Value < 1)
            {
                throw new KoshaConfigException($"NumCandidates must be >= 1, got {numCandidates.Value}");
            }
            clause["num_candidates"] = numCandidates.Value;
        }

        if (filter != null)
        {
            clause["filter"] = F.NormalizeFilter(filter);
        }

        return clause;
    }

    private static string ConsistencyToWire(Consistency consistency) => consistency switch
    {
        Decover.Kosha.Consistency.Strong => WireEnums.KoshaServiceSearchBodyConsistencyStrong,
        Decover.Kosha.Consistency.Eventual => WireEnums.KoshaServiceSearchBodyConsistencyEventual,
        _ => throw new KoshaConfigException($"unsupported consistency {consistency}"),
    };

    private static List<string> ValidateIdList(IEnumerable<string>? ids)
    {
        if (ids == null)
        {
            throw new KoshaConfigException("pass at least one id");
        }
        var list = new List<string>();
        foreach (var id in ids)
        {
            if (string.IsNullOrEmpty(id))
            {
                throw new KoshaConfigException("ids must be non-empty");
            }
            list.Add(id);
        }
        if (list.Count == 0)
        {
            throw new KoshaConfigException("pass at least one id");
        }
        return list;
    }

    private static List<string> ValidateStringList(string paramName, IReadOnlyList<string> values, bool nonEmpty)
    {
        if (nonEmpty && values.Count == 0)
        {
            throw new KoshaConfigException($"{paramName} must be non-empty");
        }
        var result = new List<string>(values.Count);
        foreach (var v in values)
        {
            if (string.IsNullOrEmpty(v))
            {
                throw new KoshaConfigException($"{paramName} must contain only non-empty strings");
            }
            result.Add(v);
        }
        return result;
    }
}
