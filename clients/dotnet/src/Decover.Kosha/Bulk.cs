using System.Text;
using Decover.Kosha.Generated;

namespace Decover.Kosha;

/// <summary>
/// Options controlling batched bulk ingestion (<see cref="NativeNamespace.BulkIndexAsync(IEnumerable{V1Document}, BulkOptions?, CallOptions?, CancellationToken)"/>
/// and <see cref="KoshaNamespace.BulkUpsertAsync(IEnumerable{Dictionary{string, object?}}, BulkOptions?, CallOptions?, CancellationToken)"/>).
/// </summary>
public sealed class BulkOptions
{
    public const int DefaultMaxDocsPerBatch = 500;
    public const int DefaultMaxBytesPerBatch = 8 * 1024 * 1024;
    public const int DefaultConcurrency = 2;

    /// <summary>Close a batch after this many documents (default: 500).</summary>
    public int MaxDocsPerBatch { get; init; } = DefaultMaxDocsPerBatch;

    /// <summary>
    /// Close a batch before its serialized UTF-8 request body exceeds this many bytes (default: 8 MiB).
    /// A single larger document is sent alone.
    /// </summary>
    public int MaxBytesPerBatch { get; init; } = DefaultMaxBytesPerBatch;

    /// <summary>Maximum number of batches in flight concurrently (default: 2).</summary>
    public int Concurrency { get; init; } = DefaultConcurrency;

    /// <summary>
    /// When <c>true</c>, record failed batches in <see cref="BulkResult.Failures"/> and continue.
    /// When <c>false</c> (default), stop dispatching on the first failure and throw <see cref="KoshaBulkException"/>.
    /// </summary>
    public bool ContinueOnError { get; init; }
}

/// <summary>
/// One failed batch inside a <see cref="BulkResult"/>.
/// </summary>
public sealed class BulkFailure
{
    public int BatchIndex { get; init; }
    public IReadOnlyList<string> Ids { get; init; } = Array.Empty<string>();
    public KoshaException Error { get; init; } = null!;
}

/// <summary>
/// Summary of a bulk upsert/index operation.
/// </summary>
public sealed class BulkResult
{
    public long Indexed { get; internal set; }
    public int Batches { get; internal set; }
    public IReadOnlyList<BulkFailure> Failures { get; internal set; } = Array.Empty<BulkFailure>();
}

internal static class BulkIndexer
{
    /// <summary>
    /// <c>{"documents":[d1,d2,...]}</c>: 16 bytes of envelope minus 1 because each document
    /// counts its trailing comma.
    /// </summary>
    internal static readonly int EnvelopeBytes = Encoding.UTF8.GetByteCount("{\"documents\":[]}") - 1;

    private sealed class InflightBatch
    {
        public long FlightId { get; init; }
        public HashSet<string> DocIds { get; init; } = new(StringComparer.Ordinal);
        public TaskCompletionSource<bool> Done { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class PendingBatch
    {
        public List<string> Order { get; } = new();
        public Dictionary<string, V1Document> Docs { get; } = new(StringComparer.Ordinal);
        public Dictionary<string, int> Sizes { get; } = new(StringComparer.Ordinal);
        public int Bytes { get; set; }
    }

    internal static async Task<BulkResult> RunAsync(
        NativeNamespace ns,
        IAsyncEnumerable<V1Document> docs,
        BulkOptions? options,
        CallOptions? callOptions,
        CancellationToken cancellationToken)
    {
        var opts = options ?? new BulkOptions();
        var maxDocs = opts.MaxDocsPerBatch <= 0 ? BulkOptions.DefaultMaxDocsPerBatch : opts.MaxDocsPerBatch;
        var maxBytes = opts.MaxBytesPerBatch <= 0 ? BulkOptions.DefaultMaxBytesPerBatch : opts.MaxBytesPerBatch;
        var concurrency = opts.Concurrency <= 0 ? BulkOptions.DefaultConcurrency : opts.Concurrency;
        var continueOnError = opts.ContinueOnError;

        var gate = new object();
        var indexed = 0L;
        var batchCount = 0;
        var stopped = false;
        var nextFlightId = 0L;
        var inflight = new Dictionary<long, InflightBatch>();
        var failures = new List<BulkFailure>();

        using var sem = new SemaphoreSlim(concurrency, concurrency);
        var tasks = new List<Task>();
        var cur = new PendingBatch();

        bool IsStopped()
        {
            lock (gate)
            {
                return stopped;
            }
        }

        async Task DispatchAsync()
        {
            var batch = cur;
            cur = new PendingBatch();
            if (batch.Order.Count == 0)
            {
                return;
            }

            await sem.WaitAsync(cancellationToken).ConfigureAwait(false);

            int batchIndex;
            long flightId;
            InflightBatch flight;

            lock (gate)
            {
                if (stopped)
                {
                    sem.Release();
                    return;
                }

                batchIndex = batchCount++;
                flightId = nextFlightId++;
                flight = new InflightBatch
                {
                    FlightId = flightId,
                    DocIds = new HashSet<string>(batch.Order, StringComparer.Ordinal),
                };
                inflight[flightId] = flight;
            }

            var list = new List<V1Document>(batch.Order.Count);
            foreach (var id in batch.Order)
            {
                list.Add(batch.Docs[id]);
            }
            var ids = batch.Order;

            var task = Task.Run(async () =>
            {
                try
                {
                    var resp = await ns.UpsertAsync(list, callOptions, cancellationToken).ConfigureAwait(false);
                    lock (gate)
                    {
                        indexed += resp.IndexedCount ?? list.Count;
                    }
                }
                catch (KoshaException ex)
                {
                    lock (gate)
                    {
                        failures.Add(new BulkFailure
                        {
                            BatchIndex = batchIndex,
                            Ids = ids,
                            Error = ex,
                        });
                        if (!continueOnError)
                        {
                            stopped = true;
                        }
                    }
                }
                finally
                {
                    lock (gate)
                    {
                        inflight.Remove(flightId);
                    }
                    flight.Done.TrySetResult(true);
                    sem.Release();
                }
            }, CancellationToken.None);

            tasks.Add(task);
        }

        try
        {
            await foreach (var doc in docs.WithCancellation(cancellationToken).ConfigureAwait(false))
            {
                if (IsStopped())
                {
                    break;
                }

                var rawBytes = KoshaJson.SerializeToUtf8Bytes(doc);
                var size = rawBytes.Length + 1;

                if (cur.Sizes.TryGetValue(doc.Id, out var oldSize))
                {
                    if (EnvelopeBytes + cur.Bytes - oldSize + size <= maxBytes)
                    {
                        cur.Bytes = cur.Bytes - oldSize + size;
                        cur.Sizes[doc.Id] = size;
                        cur.Docs[doc.Id] = doc;
                        continue;
                    }

                    // Replacement no longer fits in the current batch: drop earlier
                    // unsent occurrence (later one wins) and place it like a new id.
                    cur.Order.RemoveAll(id => string.Equals(id, doc.Id, StringComparison.Ordinal));
                    cur.Docs.Remove(doc.Id);
                    cur.Sizes.Remove(doc.Id);
                    cur.Bytes -= oldSize;
                }

                if (cur.Order.Count > 0 &&
                    (cur.Order.Count >= maxDocs || EnvelopeBytes + cur.Bytes + size > maxBytes))
                {
                    await DispatchAsync().ConfigureAwait(false);
                }

                // If this id is currently in flight in an earlier batch, flush current
                // pending batch and wait for the in-flight batch(es) to finish so the
                // later write always wins.
                List<Task>? blockers = null;
                lock (gate)
                {
                    foreach (var f in inflight.Values)
                    {
                        if (f.DocIds.Contains(doc.Id))
                        {
                            blockers ??= new List<Task>();
                            blockers.Add(f.Done.Task);
                        }
                    }
                }

                if (blockers != null)
                {
                    await DispatchAsync().ConfigureAwait(false);
                    foreach (var blocker in blockers)
                    {
                        await blocker.WaitAsync(cancellationToken).ConfigureAwait(false);
                    }
                    if (IsStopped())
                    {
                        break;
                    }
                }

                cur.Order.Add(doc.Id);
                cur.Sizes[doc.Id] = size;
                cur.Docs[doc.Id] = doc;
                cur.Bytes += size;
            }

            if (!IsStopped())
            {
                await DispatchAsync().ConfigureAwait(false);
            }

            await Task.WhenAll(tasks).ConfigureAwait(false);
        }
        catch
        {
            // Drain all started background tasks before disposing SemaphoreSlim.
            try
            {
                await Task.WhenAll(tasks).ConfigureAwait(false);
            }
            catch
            {
                // Preserve the original exception.
            }
            throw;
        }

        failures.Sort(static (a, b) => a.BatchIndex.CompareTo(b.BatchIndex));
        var result = new BulkResult
        {
            Indexed = indexed,
            Batches = batchCount,
            Failures = failures,
        };

        if (failures.Count > 0 && !continueOnError)
        {
            throw new KoshaBulkException(result);
        }

        return result;
    }

    internal static async IAsyncEnumerable<V1Document> AsAsyncEnumerable(IEnumerable<V1Document> docs)
    {
        foreach (var d in docs)
        {
            yield return d;
        }
        await Task.CompletedTask;
    }
}
