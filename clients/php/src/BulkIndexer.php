<?php

declare(strict_types=1);

namespace Decover\Kosha;

/**
 * Byte- and count-capped bulk document indexer with duplicate-ID coalescing,
 * in-flight ID ordering barriers, and bounded `curl_multi` concurrency.
 */
final class BulkIndexer
{
    public const DEFAULT_MAX_DOCS_PER_BATCH = 500;
    public const DEFAULT_MAX_BYTES_PER_BATCH = 8 * 1024 * 1024;
    public const DEFAULT_CONCURRENCY = 2;

    /**
     * Request body is `{"documents":[d1,d2,...]}`: 16 bytes of envelope plus each
     * document and the commas between them. Sizing each doc as `strlen($json) + 1`
     * counts one extra comma, so the envelope adds 15 bytes.
     */
    public const ENVELOPE_BYTES = 15;

    private const ALLOWED_KEYS = [
        'maxDocsPerBatch' => true,
        'maxBytesPerBatch' => true,
        'concurrency' => true,
        'onError' => true,
        'max_docs_per_batch' => true,
        'max_bytes_per_batch' => true,
        'on_error' => true,
    ];

    /**
     * Indexes an iterable of wire documents (`['id' => ..., 'fields' => [...]]`).
     *
     * @param iterable<array<string, mixed>> $documents
     * @param array<string, mixed> $bulkOpts
     * @param array<string, mixed> $callOpts
     *
     * @throws BulkException When `onError` is `'stop'` and any batch fails
     * @throws KoshaConfigException
     */
    public static function index(
        Transport $transport,
        string $namespaceName,
        iterable $documents,
        array $bulkOpts = [],
        array $callOpts = [],
    ): BulkResult {
        Transport::validateCallOpts($callOpts);

        $unknown = [];
        foreach (array_keys($bulkOpts) as $k) {
            if (!isset(self::ALLOWED_KEYS[(string) $k])) {
                $unknown[] = (string) $k;
            }
        }
        if ($unknown !== []) {
            throw new KoshaConfigException('bulkIndex: unsupported option(s) ' . implode(', ', $unknown));
        }

        $maxDocs = self::positiveIntOpt($bulkOpts, 'maxDocsPerBatch', 'max_docs_per_batch', self::DEFAULT_MAX_DOCS_PER_BATCH);
        $maxBytes = self::positiveIntOpt($bulkOpts, 'maxBytesPerBatch', 'max_bytes_per_batch', self::DEFAULT_MAX_BYTES_PER_BATCH);
        $concurrency = self::positiveIntOpt($bulkOpts, 'concurrency', 'concurrency', self::DEFAULT_CONCURRENCY);

        $onError = $bulkOpts['onError'] ?? $bulkOpts['on_error'] ?? 'stop';
        if ($onError !== 'stop' && $onError !== 'continue') {
            $rendered = @json_encode($onError);
            throw new KoshaConfigException("onError must be \"stop\" or \"continue\", got {$rendered}");
        }

        $path = '/v1/namespaces/' . rawurlencode($namespaceName) . '/documents';
        $result = new BulkResult();
        $stopped = false;

        /** @var array<string, array{id: string, doc: array<string, mixed>, bytes: int}> $current */
        $current = [];
        $currentBytes = 0;

        /** @var list<array{batchIndex: int, docs: list<array<string, mixed>>, ids: list<string>}> $wave */
        $wave = [];
        /** @var array<string, true> $waveIds */
        $waveIds = [];

        $flushWave = static function () use (
            &$wave,
            &$waveIds,
            &$stopped,
            $result,
            $transport,
            $path,
            $concurrency,
            $onError,
            $callOpts,
        ): void {
            if ($wave === []) {
                return;
            }

            $requests = [];
            foreach ($wave as $idx => $batch) {
                $requests[$idx] = [
                    'method' => 'POST',
                    'path' => $path,
                    'body' => ['documents' => $batch['docs']],
                    'callOpts' => $callOpts,
                ];
            }

            $outcomes = $transport->requestMany($requests, $concurrency);

            foreach ($wave as $idx => $batch) {
                $outcome = $outcomes[$idx];
                if ($outcome['ok']) {
                    $resp = $outcome['data'];
                    $count = is_array($resp) && isset($resp['indexed_count']) && is_int($resp['indexed_count'])
                        ? $resp['indexed_count']
                        : count($batch['docs']);
                    $result->indexed += $count;
                } else {
                    $result->failures[] = new BulkFailure(
                        batchIndex: $batch['batchIndex'],
                        ids: $batch['ids'],
                        error: $outcome['error'],
                    );
                    if ($onError === 'stop') {
                        $stopped = true;
                    }
                }
            }

            $wave = [];
            $waveIds = [];
        };

        $enqueueCurrent = static function () use (
            &$current,
            &$currentBytes,
            &$wave,
            &$waveIds,
            &$stopped,
            $result,
            $concurrency,
            $flushWave,
        ): void {
            if ($stopped || $current === []) {
                $current = [];
                $currentBytes = 0;
                return;
            }

            $docs = [];
            $ids = [];
            foreach ($current as $entry) {
                $docs[] = $entry['doc'];
                $ids[] = $entry['id'];
                $waveIds["\0" . $entry['id']] = true;
            }
            $current = [];
            $currentBytes = 0;

            $batchIndex = $result->batches++;
            $wave[] = [
                'batchIndex' => $batchIndex,
                'docs' => $docs,
                'ids' => $ids,
            ];

            if (count($wave) >= $concurrency) {
                $flushWave();
            }
        };

        foreach ($documents as $doc) {
            if ($stopped) {
                break;
            }
            if (!is_array($doc) || !isset($doc['id']) || !is_string($doc['id']) || $doc['id'] === '') {
                throw new KoshaConfigException('every wire document must have a non-empty string "id"');
            }

            $id = $doc['id'];
            // Prefix key with NUL byte so PHP never coerces numeric string IDs to integers.
            $mapKey = "\0" . $id;

            try {
                $encoded = json_encode($doc, JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES | JSON_THROW_ON_ERROR);
            } catch (\JsonException $e) {
                throw new KoshaConfigException("failed to encode document \"{$id}\": {$e->getMessage()}");
            }
            $bytes = strlen($encoded) + 1;

            if (isset($current[$mapKey])) {
                $existing = $current[$mapKey];
                if (self::ENVELOPE_BYTES + $currentBytes - $existing['bytes'] + $bytes > $maxBytes) {
                    // The replacement no longer fits: drop the earlier occurrence (last wins)
                    // and place this one like a new id so the batch never exceeds maxBytes.
                    unset($current[$mapKey]);
                    $currentBytes -= $existing['bytes'];
                } else {
                    $current[$mapKey] = ['id' => $id, 'doc' => $doc, 'bytes' => $bytes];
                    $currentBytes += $bytes - $existing['bytes'];
                    continue;
                }
            }

            if (
                $current !== []
                && (count($current) >= $maxDocs || self::ENVELOPE_BYTES + $currentBytes + $bytes > $maxBytes)
            ) {
                $enqueueCurrent();
                if ($stopped) {
                    break;
                }
            }

            // Duplicate-ID ordering barrier: if an earlier batch in the active concurrent
            // wave writes the same ID, flush that wave first so the later write always wins.
            if (isset($waveIds[$mapKey])) {
                if ($current !== []) {
                    $enqueueCurrent();
                }
                $flushWave();
                if ($stopped) {
                    break;
                }
            }

            $current[$mapKey] = ['id' => $id, 'doc' => $doc, 'bytes' => $bytes];
            $currentBytes += $bytes;
        }

        if (!$stopped && $current !== []) {
            $enqueueCurrent();
        }
        if ($wave !== []) {
            $flushWave();
        }

        usort($result->failures, static fn (BulkFailure $a, BulkFailure $b): int => $a->batchIndex <=> $b->batchIndex);

        if ($result->failures !== [] && $onError === 'stop') {
            throw new BulkException($result);
        }

        return $result;
    }

    /**
     * @param array<string, mixed> $opts
     */
    private static function positiveIntOpt(array $opts, string $camel, string $snake, int $default): int
    {
        $hasCamel = array_key_exists($camel, $opts);
        $hasSnake = $snake !== $camel && array_key_exists($snake, $opts);
        if (!$hasCamel && !$hasSnake) {
            return $default;
        }
        $v = $hasCamel ? $opts[$camel] : $opts[$snake];
        if (!is_int($v) || $v < 1) {
            $rendered = @json_encode($v);
            throw new KoshaConfigException("{$camel} must be an integer >= 1, got {$rendered}");
        }
        return $v;
    }
}
