package com.decoverai.kosha;

import com.decoverai.kosha.generated.WireModels;
import com.fasterxml.jackson.core.JsonProcessingException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import org.jspecify.annotations.Nullable;

/**
 * Batched, bounded-concurrency bulk ingestion with exact UTF-8 byte capping
 * (including the {@code {"documents":[]}} envelope), within-batch duplicate-ID
 * coalescing, and in-flight ID ordering barriers ({@code clients/SDK.md}).
 */
final class BulkIndexer {
    /**
     * {@code {"documents":[d1,d2,...]}}: 16 bytes of envelope minus 1 because each
     * document counts its trailing comma.
     */
    static final int ENVELOPE_BYTES = "{\"documents\":[]}".getBytes(StandardCharsets.UTF_8).length - 1;

    private BulkIndexer() {}

    private static final class PendingBatch {
        final List<String> order = new ArrayList<>();
        final Map<String, WireModels.V1Document> docs = new LinkedHashMap<>();
        final Map<String, Integer> sizes = new HashMap<>();
        int bytes = 0;

        boolean isEmpty() {
            return order.isEmpty();
        }
    }

    private static final class Inflight {
        final Set<String> docIds;
        final CountDownLatch done = new CountDownLatch(1);

        Inflight(Set<String> docIds) {
            this.docIds = docIds;
        }
    }

    private static final class SharedState {
        long indexed = 0;
        int batches = 0;
        final List<BulkFailure> failures = new ArrayList<>();
        boolean stopped = false;
        long nextFlightId = 0;
        final Map<Long, Inflight> inflight = new HashMap<>();
    }

    static BulkResult execute(
            NativeNamespace ns,
            Iterable<WireModels.V1Document> docs,
            @Nullable BulkOptions options,
            @Nullable CallOptions callOpts) {
        BulkOptions opts = options != null ? options : BulkOptions.defaults();
        int maxDocs = opts.maxDocsPerBatch();
        int maxBytes = opts.maxBytesPerBatch();
        int concurrency = opts.concurrency();
        boolean continueOnError = opts.continueOnError();

        Object lock = new Object();
        SharedState state = new SharedState();
        Semaphore sem = new Semaphore(concurrency);
        ExecutorService executor = concurrency > 1
                ? Executors.newFixedThreadPool(concurrency, r -> {
                    Thread t = new Thread(r, "kosha-bulk");
                    t.setDaemon(true);
                    return t;
                })
                : null;
        List<Future<?>> futures = new ArrayList<>();
        PendingBatch cur = new PendingBatch();

        try {
            for (WireModels.V1Document doc : docs) {
                synchronized (lock) {
                    if (state.stopped) {
                        break;
                    }
                }
                if (doc == null) {
                    throw new KoshaConfigException("bulk document must not be null");
                }
                String docId = doc.id == null ? "" : doc.id;
                byte[] raw;
                try {
                    raw = Json.MAPPER.writeValueAsBytes(doc);
                } catch (JsonProcessingException e) {
                    throw new KoshaConfigException("encoding document \"" + docId + "\": " + e.getMessage(), e);
                }
                int size = raw.length + 1; // +1 for comma

                Integer oldSize = cur.sizes.get(docId);
                if (oldSize != null) {
                    if (ENVELOPE_BYTES + cur.bytes - oldSize + size <= maxBytes) {
                        cur.bytes = cur.bytes - oldSize + size;
                        cur.sizes.put(docId, size);
                        cur.docs.put(docId, doc);
                        continue;
                    }
                    // Replacement no longer fits in current batch: drop earlier unsent copy (later wins).
                    cur.order.remove(docId);
                    cur.docs.remove(docId);
                    cur.sizes.remove(docId);
                    cur.bytes -= oldSize;
                }

                if (!cur.isEmpty()
                        && (cur.order.size() >= maxDocs || ENVELOPE_BYTES + cur.bytes + size > maxBytes)) {
                    dispatch(ns, cur, lock, state, sem, executor, futures, continueOnError, callOpts);
                    cur = new PendingBatch();
                }

                // If this id is currently in flight in an earlier batch, flush pending batch and
                // wait for those in-flight batch(es) so the later write always wins.
                List<CountDownLatch> blockers = new ArrayList<>();
                synchronized (lock) {
                    for (Inflight f : state.inflight.values()) {
                        if (f.docIds.contains(docId)) {
                            blockers.add(f.done);
                        }
                    }
                }
                if (!blockers.isEmpty()) {
                    if (!cur.isEmpty()) {
                        dispatch(ns, cur, lock, state, sem, executor, futures, continueOnError, callOpts);
                        cur = new PendingBatch();
                    }
                    for (CountDownLatch latch : blockers) {
                        awaitLatch(latch);
                    }
                    synchronized (lock) {
                        if (state.stopped) {
                            break;
                        }
                    }
                }

                cur.order.add(docId);
                cur.sizes.put(docId, size);
                cur.docs.put(docId, doc);
                cur.bytes += size;
            }

            boolean stopped;
            synchronized (lock) {
                stopped = state.stopped;
            }
            if (!stopped && !cur.isEmpty()) {
                dispatch(ns, cur, lock, state, sem, executor, futures, continueOnError, callOpts);
            }

            for (Future<?> future : futures) {
                awaitFuture(future);
            }
        } finally {
            if (executor != null) {
                executor.shutdown();
            }
        }

        BulkResult result;
        synchronized (lock) {
            state.failures.sort(Comparator.comparingInt(BulkFailure::batchIndex));
            result = new BulkResult(state.indexed, state.batches, state.failures);
        }
        if (!result.failures().isEmpty() && !continueOnError) {
            throw new BulkException(result);
        }
        return result;
    }

    private static void dispatch(
            NativeNamespace ns,
            PendingBatch batch,
            Object lock,
            SharedState state,
            Semaphore sem,
            @Nullable ExecutorService executor,
            List<Future<?>> futures,
            boolean continueOnError,
            @Nullable CallOptions callOpts) {
        if (batch.isEmpty()) {
            return;
        }
        try {
            sem.acquire();
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            throw new KoshaConnectionException("POST", ns.path("documents"), "interrupted during bulk dispatch", 0, ie);
        }

        final int batchIndex;
        final long flightId;
        final Inflight flight;
        synchronized (lock) {
            if (state.stopped) {
                sem.release();
                return;
            }
            batchIndex = state.batches++;
            flightId = state.nextFlightId++;
            flight = new Inflight(new HashSet<>(batch.order));
            state.inflight.put(flightId, flight);
        }

        List<WireModels.V1Document> list = new ArrayList<>(batch.order.size());
        for (String id : batch.order) {
            WireModels.V1Document d = batch.docs.get(id);
            if (d != null) {
                list.add(d);
            }
        }
        List<String> ids = List.copyOf(batch.order);

        Runnable task = () -> {
            try {
                WireModels.V1IndexDocumentsResponse resp = ns.upsert(list, callOpts);
                long count = resp.indexedCount != null ? resp.indexedCount : list.size();
                synchronized (lock) {
                    state.indexed += count;
                    state.inflight.remove(flightId);
                }
            } catch (KoshaException err) {
                synchronized (lock) {
                    state.failures.add(new BulkFailure(batchIndex, ids, err));
                    if (!continueOnError) {
                        state.stopped = true;
                    }
                    state.inflight.remove(flightId);
                }
            } catch (RuntimeException err) {
                KoshaException wrapped = new KoshaConnectionException(
                        "POST", ns.path("documents"), err.toString(), 1, err);
                synchronized (lock) {
                    state.failures.add(new BulkFailure(batchIndex, ids, wrapped));
                    if (!continueOnError) {
                        state.stopped = true;
                    }
                    state.inflight.remove(flightId);
                }
            } finally {
                flight.done.countDown();
                sem.release();
            }
        };

        if (executor == null) {
            task.run();
        } else {
            futures.add(executor.submit(task));
        }
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            throw new KoshaConnectionException("POST", "documents", "interrupted waiting for in-flight batch", 0, ie);
        }
    }

    private static void awaitFuture(Future<?> future) {
        try {
            future.get();
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            throw new KoshaConnectionException("POST", "documents", "interrupted waiting for bulk batches", 0, ie);
        } catch (ExecutionException ee) {
            Throwable cause = ee.getCause();
            if (cause instanceof KoshaException ke) {
                throw ke;
            }
            if (cause instanceof RuntimeException re) {
                throw re;
            }
            throw new KoshaConnectionException("POST", "documents", "bulk worker failed", 0, cause);
        }
    }
}
