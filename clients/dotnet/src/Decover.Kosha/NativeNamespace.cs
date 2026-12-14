using System.Runtime.CompilerServices;
using Decover.Kosha.Generated;

namespace Decover.Kosha;

/// <summary>
/// Wire-level handle on one namespace taking field arrays and raw <c>/v1</c> request bodies.
/// Obtain via <see cref="KoshaClient.NativeNamespace"/> or <see cref="KoshaNamespace.Native"/>.
/// </summary>
public sealed class NativeNamespace
{
    /// <summary>Namespace name.</summary>
    public string Name { get; }

    /// <summary>Underlying <see cref="KoshaClient"/>.</summary>
    public KoshaClient Client { get; }

    internal NativeNamespace(KoshaClient client, string name)
    {
        Client = client ?? throw new ArgumentNullException(nameof(client));
        Name = name ?? string.Empty;
    }

    internal string BuildPath(string? action = null)
    {
        if (string.IsNullOrEmpty(Name))
        {
            throw new KoshaConfigException("namespace name is empty");
        }
        var basePath = $"/v1/namespaces/{KoshaJson.EncodePathSegment(Name)}";
        return string.IsNullOrEmpty(action) ? basePath : $"{basePath}/{action}";
    }

    /// <summary>Adds or updates field schemas (<c>POST /v1/namespaces/{ns}/schema</c>).</summary>
    public Task<V1PutNamespaceSchemaResponse> PutSchemaAsync(
        V1NamespaceSchema schema,
        CallOptions? callOptions = null,
        CancellationToken cancellationToken = default)
    {
        if (schema == null)
        {
            throw new KoshaConfigException("schema must not be null");
        }
        return Client.RequestAsync<V1PutNamespaceSchemaResponse>(
            HttpMethod.Post,
            BuildPath("schema"),
            schema,
            callOptions,
            cancellationToken);
    }

    /// <summary>Returns the namespace's schema (<c>GET /v1/namespaces/{ns}/schema</c>).</summary>
    public Task<V1GetNamespaceSchemaResponse> GetSchemaAsync(
        CallOptions? callOptions = null,
        CancellationToken cancellationToken = default)
    {
        return Client.RequestAsync<V1GetNamespaceSchemaResponse>(
            HttpMethod.Get,
            BuildPath("schema"),
            null,
            callOptions,
            cancellationToken);
    }

    /// <summary>Configures the shard count (<c>1..=256</c>) before the first write (<c>POST /v1/namespaces/{ns}/shards</c>).</summary>
    public Task<V1PutShardsResponse> SetShardsAsync(
        long shards,
        CallOptions? callOptions = null,
        CancellationToken cancellationToken = default)
    {
        if (shards < 1 || shards > 256)
        {
            throw new KoshaConfigException($"shards must be between 1 and 256, got {shards}");
        }
        var body = new KoshaServicePutShardsBody { Shards = shards };
        return Client.RequestAsync<V1PutShardsResponse>(
            HttpMethod.Post,
            BuildPath("shards"),
            body,
            callOptions,
            cancellationToken);
    }

    /// <summary>Inserts or replaces wire documents in full (<c>POST /v1/namespaces/{ns}/documents</c>).</summary>
    public Task<V1IndexDocumentsResponse> UpsertAsync(
        IEnumerable<V1Document> documents,
        CallOptions? callOptions = null,
        CancellationToken cancellationToken = default)
    {
        if (documents == null)
        {
            throw new KoshaConfigException("documents must not be null");
        }
        var body = new KoshaServiceIndexDocumentsBody
        {
            Documents = documents as List<V1Document> ?? documents.ToList(),
        };
        return Client.RequestAsync<V1IndexDocumentsResponse>(
            HttpMethod.Post,
            BuildPath("documents"),
            body,
            callOptions,
            cancellationToken);
    }

    /// <summary>Merges partial wire documents onto stored copies (<c>POST /v1/namespaces/{ns}/replace</c>).</summary>
    public Task<V1ReplaceDocumentsResponse> MergeAsync(
        IEnumerable<V1Document> documents,
        CallOptions? callOptions = null,
        CancellationToken cancellationToken = default)
    {
        if (documents == null)
        {
            throw new KoshaConfigException("documents must not be null");
        }
        var body = new KoshaServiceReplaceDocumentsBody
        {
            Documents = documents as List<V1Document> ?? documents.ToList(),
        };
        return Client.RequestAsync<V1ReplaceDocumentsResponse>(
            HttpMethod.Post,
            BuildPath("replace"),
            body,
            callOptions,
            cancellationToken);
    }

    /// <summary>Runs one native search (<c>POST /v1/namespaces/{ns}/search</c>).</summary>
    public Task<V1SearchResponse> SearchAsync(
        KoshaServiceSearchBody request,
        CallOptions? callOptions = null,
        CancellationToken cancellationToken = default)
    {
        if (request == null)
        {
            throw new KoshaConfigException("search request must not be null");
        }
        return Client.RequestAsync<V1SearchResponse>(
            HttpMethod.Post,
            BuildPath("search"),
            request,
            callOptions,
            cancellationToken);
    }

    /// <summary>
    /// Pages through every matching wire hit using stable <c>search_after</c> cursors.
    /// Rejects <c>from</c>, <c>search_after</c>, <c>rerank</c>, and kNN/hybrid searches.
    /// </summary>
    public async IAsyncEnumerable<V1ScoredDocument> SearchAllAsync(
        KoshaServiceSearchBody request,
        int pageSize = 0,
        CallOptions? callOptions = null,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        _ = BuildPath("search"); // validate non-empty namespace name before network calls
        var (body, keys, descending, effectivePageSize) = Pagination.PreparePagedRequest(request, pageSize);
        await foreach (var hit in Pagination
            .ExecuteAsync(this, body, keys, descending, effectivePageSize, callOptions, cancellationToken)
            .ConfigureAwait(false))
        {
            yield return hit;
        }
    }

    /// <summary>
    /// Upserts wire documents in batches bounded by doc count, UTF-8 body byte cap, and concurrency,
    /// preserving duplicate-id ordering. Never flushes.
    /// </summary>
    public Task<BulkResult> BulkIndexAsync(
        IEnumerable<V1Document> documents,
        BulkOptions? options = null,
        CallOptions? callOptions = null,
        CancellationToken cancellationToken = default)
    {
        if (documents == null)
        {
            throw new KoshaConfigException("documents must not be null");
        }
        _ = BuildPath("documents");
        return BulkIndexer.RunAsync(this, BulkIndexer.AsAsyncEnumerable(documents), options, callOptions, cancellationToken);
    }

    /// <summary>
    /// Upserts an async stream of wire documents in batches bounded by doc count, UTF-8 body byte cap,
    /// and concurrency, preserving duplicate-id ordering. Never flushes.
    /// </summary>
    public Task<BulkResult> BulkIndexAsync(
        IAsyncEnumerable<V1Document> documents,
        BulkOptions? options = null,
        CallOptions? callOptions = null,
        CancellationToken cancellationToken = default)
    {
        if (documents == null)
        {
            throw new KoshaConfigException("documents must not be null");
        }
        _ = BuildPath("documents");
        return BulkIndexer.RunAsync(this, documents, options, callOptions, cancellationToken);
    }

    /// <summary>Reports which of <paramref name="ids"/> are stored (<c>POST /v1/namespaces/{ns}/exists</c>).</summary>
    public Task<V1ExistsResponse> ExistsAsync(
        IEnumerable<string> ids,
        CallOptions? callOptions = null,
        CancellationToken cancellationToken = default)
    {
        if (ids == null)
        {
            throw new KoshaConfigException("ids must not be null");
        }
        var body = new KoshaServiceExistsBody
        {
            Ids = ids as List<string> ?? ids.ToList(),
        };
        return Client.RequestAsync<V1ExistsResponse>(
            HttpMethod.Post,
            BuildPath("exists"),
            body,
            callOptions,
            cancellationToken);
    }

    /// <summary>Deletes documents matching <paramref name="request"/> (<c>POST /v1/namespaces/{ns}/delete</c>).</summary>
    public Task<V1DeleteByQueryResponse> DeleteByQueryAsync(
        KoshaServiceDeleteByQueryBody request,
        CallOptions? callOptions = null,
        CancellationToken cancellationToken = default)
    {
        if (request == null)
        {
            throw new KoshaConfigException("delete request must not be null");
        }
        return Client.RequestAsync<V1DeleteByQueryResponse>(
            HttpMethod.Post,
            BuildPath("delete"),
            request,
            callOptions,
            cancellationToken);
    }

    /// <summary>Persists buffered writes into a segment (<c>POST /v1/namespaces/{ns}/flush</c>).</summary>
    public Task<V1FlushResponse> FlushAsync(
        CallOptions? callOptions = null,
        CancellationToken cancellationToken = default)
    {
        return Client.RequestAsync<V1FlushResponse>(
            HttpMethod.Post,
            BuildPath("flush"),
            new Dictionary<string, object?>(),
            callOptions,
            cancellationToken);
    }

    /// <summary>Returns document and segment counts (<c>GET /v1/namespaces/{ns}/stats</c>).</summary>
    public Task<V1GetStatsResponse> StatsAsync(
        CallOptions? callOptions = null,
        CancellationToken cancellationToken = default)
    {
        return Client.RequestAsync<V1GetStatsResponse>(
            HttpMethod.Get,
            BuildPath("stats"),
            null,
            callOptions,
            cancellationToken);
    }
}
