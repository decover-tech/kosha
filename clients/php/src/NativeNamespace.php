<?php

declare(strict_types=1);

namespace Decover\Kosha;

/**
 * Wire-level namespace handle accepting `/v1` field arrays and raw request bodies.
 *
 * Accessible via `Kosha::nativeNamespace($name)` or `$ns->native()`.
 */
final class NativeNamespace
{
    public function __construct(
        private readonly Transport $transport,
        private readonly string $name,
    ) {
        if (trim($name) === '') {
            throw new KoshaConfigException('namespace name is empty');
        }
    }

    public function name(): string
    {
        return $this->name;
    }

    /**
     * @param array<string, mixed>|object $schema
     * @param array<string, mixed> $callOpts
     *
     * @return array<string, mixed>
     */
    public function putSchema(array|object $schema, array $callOpts = []): array
    {
        $payload = $schema === [] ? new \stdClass() : $schema;
        /** @var array<string, mixed> */
        return $this->transport->request('POST', $this->path('schema'), $payload, $callOpts);
    }

    /**
     * @param array<string, mixed> $callOpts
     *
     * @return array<string, mixed>
     */
    public function getSchema(array $callOpts = []): array
    {
        /** @var array<string, mixed> */
        return $this->transport->request('GET', $this->path('schema'), null, $callOpts);
    }

    /**
     * Configures the shard count (`1 <= $shards <= 256`) on an empty namespace before its first write.
     *
     * @param array<string, mixed> $callOpts
     *
     * @return array<string, mixed>
     */
    public function setShards(int $shards, array $callOpts = []): array
    {
        if ($shards < 1 || $shards > 256) {
            throw new KoshaConfigException("shards must be an integer between 1 and 256, got {$shards}");
        }
        /** @var array<string, mixed> */
        return $this->transport->request('POST', $this->path('shards'), ['shards' => $shards], $callOpts);
    }

    /**
     * Inserts each wire document, or replaces the stored one with the same id in full.
     *
     * @param list<array<string, mixed>> $documents
     * @param array<string, mixed> $callOpts
     *
     * @return array<string, mixed>
     */
    public function upsert(array $documents, array $callOpts = []): array
    {
        /** @var array<string, mixed> */
        return $this->transport->request('POST', $this->path('documents'), ['documents' => array_values($documents)], $callOpts);
    }

    /**
     * Merges partial wire documents onto stored copies by id; unknown ids are inserted.
     *
     * @param list<array<string, mixed>> $documents
     * @param array<string, mixed> $callOpts
     *
     * @return array<string, mixed>
     */
    public function merge(array $documents, array $callOpts = []): array
    {
        /** @var array<string, mixed> */
        return $this->transport->request('POST', $this->path('replace'), ['documents' => array_values($documents)], $callOpts);
    }

    /**
     * @param array<string, mixed>|object $request
     * @param array<string, mixed> $callOpts
     *
     * @return array<string, mixed>
     */
    public function search(array|object $request, array $callOpts = []): array
    {
        $payload = $request === [] ? new \stdClass() : $request;
        /** @var array<string, mixed> */
        return $this->transport->request('POST', $this->path('search'), $payload, $callOpts);
    }

    /**
     * Iterates every hit of `$request` page by page using `search_after`.
     *
     * @param array<string, mixed> $request
     * @param array<string, mixed> $callOpts
     *
     * @return \Generator<int, array<string, mixed>>
     */
    public function searchAll(array $request, ?int $pageSize = null, array $callOpts = []): \Generator
    {
        return Paginator::searchAll($this, $request, $pageSize, $callOpts);
    }

    /**
     * Indexes many wire documents in byte/count-capped batches with bounded concurrency.
     *
     * @param iterable<array<string, mixed>> $documents
     * @param array<string, mixed> $bulkOpts
     * @param array<string, mixed> $callOpts
     */
    public function bulkIndex(iterable $documents, array $bulkOpts = [], array $callOpts = []): BulkResult
    {
        return BulkIndexer::index($this->transport, $this->name, $documents, $bulkOpts, $callOpts);
    }

    /**
     * @param list<string> $ids
     * @param array<string, mixed> $callOpts
     *
     * @return array<string, mixed>
     */
    public function exists(array $ids, array $callOpts = []): array
    {
        /** @var array<string, mixed> */
        return $this->transport->request('POST', $this->path('exists'), ['ids' => array_values($ids)], $callOpts);
    }

    /**
     * @param array<string, mixed>|object $request
     * @param array<string, mixed> $callOpts
     *
     * @return array<string, mixed>
     */
    public function deleteByQuery(array|object $request, array $callOpts = []): array
    {
        $payload = $request === [] ? new \stdClass() : $request;
        /** @var array<string, mixed> */
        return $this->transport->request('POST', $this->path('delete'), $payload, $callOpts);
    }

    /**
     * @param array<string, mixed> $callOpts
     *
     * @return array<string, mixed>
     */
    public function flush(array $callOpts = []): array
    {
        /** @var array<string, mixed> */
        return $this->transport->request('POST', $this->path('flush'), new \stdClass(), $callOpts);
    }

    /**
     * @param array<string, mixed> $callOpts
     *
     * @return array<string, mixed>
     */
    public function stats(array $callOpts = []): array
    {
        /** @var array<string, mixed> */
        return $this->transport->request('GET', $this->path('stats'), null, $callOpts);
    }

    private function path(?string $action = null): string
    {
        $base = '/v1/namespaces/' . rawurlencode($this->name);
        return $action !== null ? "{$base}/{$action}" : $base;
    }
}
