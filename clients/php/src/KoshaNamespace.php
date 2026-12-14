<?php

declare(strict_types=1);

namespace Decover\Kosha;

/**
 * Immutable handle on a single Kosha namespace that reads and writes ordinary documents
 * (clients/SDK.md). Creating one sends no network requests.
 */
final class KoshaNamespace
{
    public const MAX_SEARCH_MANY_CONCURRENCY = 32;

    private const SEARCH_KEYS = [
        'filter' => true,
        'fields' => true,
        'select' => true,
        'limit' => true,
        'offset' => true,
        'sort' => true,
        'highlight' => true,
        'highlightTags' => true,
        'highlight_tags' => true,
        'operator' => true,
        'rerank' => true,
        'consistency' => true,
        'exactTotal' => true,
        'exact_total' => true,
        'timings' => true,
    ];

    private const SEMANTIC_KEYS = [
        'text' => true,
        'vector' => true,
        'k' => true,
        'numCandidates' => true,
        'num_candidates' => true,
        'filter' => true,
        'select' => true,
        'rerank' => true,
        'consistency' => true,
    ];

    private const HYBRID_KEYS = [
        'vector' => true,
        'semanticText' => true,
        'semantic_text' => true,
        'k' => true,
        'limit' => true,
        'filter' => true,
        'select' => true,
        'rerank' => true,
        'rankConstant' => true,
        'rank_constant' => true,
        'consistency' => true,
    ];

    private const RERANK_KEYS = [
        'provider' => true,
        'model' => true,
        'field' => true,
        'query' => true,
        'top_n' => true,
        'timeout_ms' => true,
    ];

    private const CALL_OPT_KEYS = [
        'timeoutMs' => true,
        'maxAttempts' => true,
        'retryNonIdempotent' => true,
        'headers' => true,
        'timeout_ms' => true,
        'max_attempts' => true,
        'retry_non_idempotent' => true,
    ];

    /** @var array<string, string> */
    private readonly array $types;
    private readonly ?string $consistency;

    /**
     * @param array<string, string> $types
     */
    public function __construct(
        private readonly Transport $transport,
        private readonly NativeNamespace $native,
        array $types = [],
        ?string $consistency = null,
    ) {
        $this->types = Documents::normalizeTypes($types);
        $this->consistency = self::validateConsistency($consistency);
    }

    public function name(): string
    {
        return $this->native->name();
    }

    /**
     * @return array<string, string>
     */
    public function types(): array
    {
        return $this->types;
    }

    public function consistency(): ?string
    {
        return $this->consistency;
    }

    /**
     * Wire-level escape hatch accepting field arrays and raw `/v1` request bodies.
     */
    public function native(): NativeNamespace
    {
        return $this->native;
    }

    /**
     * Returns a new immutable handle merging additional field types or overriding consistency.
     *
     * @param array<string, string> $types
     */
    public function withOptions(array $types = [], ?string $consistency = null): self
    {
        $mergedTypes = array_merge($this->types, Documents::normalizeTypes($types));
        $effectiveConsistency = $consistency ?? $this->consistency;
        return new self($this->transport, $this->native, $mergedTypes, $effectiveConsistency);
    }

    // --- Setup ---

    /**
     * Creates this namespace; returns `['created' => false]` if it already exists when `$existOk` is true.
     *
     * @param array<string, mixed>|null $schema
     * @param array<string, mixed> $callOpts
     *
     * @return array{created: bool}
     */
    public function create(?array $schema = null, bool $existOk = true, array $callOpts = []): array
    {
        $body = ['namespace' => $this->name()];
        if ($schema !== null) {
            $body['schema'] = $schema === [] ? new \stdClass() : $schema;
        }
        try {
            $this->transport->request('POST', '/v1/namespaces', $body, $callOpts);
            return ['created' => true];
        } catch (KoshaException $e) {
            if (
                $existOk
                && $e->status === 409
                && ($e->codeName === 'already_exists' || $e->codeName === 'unknown')
            ) {
                return ['created' => false];
            }
            throw $e;
        }
    }

    /**
     * @param array<string, mixed> $callOpts
     *
     * @return array<string, mixed>
     */
    public function getSchema(array $callOpts = []): array
    {
        return $this->native->getSchema($callOpts);
    }

    /**
     * @param array<string, mixed> $schema
     * @param array<string, mixed> $callOpts
     *
     * @return array<string, mixed>
     */
    public function putSchema(array $schema, array $callOpts = []): array
    {
        return $this->native->putSchema($schema, $callOpts);
    }

    /**
     * Configures shard count (`1 <= $shards <= 256`) before the first write.
     *
     * @param array<string, mixed> $callOpts
     *
     * @return array<string, mixed>
     */
    public function setShards(int $shards, array $callOpts = []): array
    {
        return $this->native->setShards($shards, $callOpts);
    }

    /**
     * Deletes this namespace and all of its documents.
     *
     * @param array<string, mixed> $callOpts
     *
     * @return array<string, mixed>
     */
    public function drop(array $callOpts = []): array
    {
        /** @var array<string, mixed> */
        return $this->transport->request('DELETE', $this->path(), null, $callOpts);
    }

    // --- Writes ---

    /**
     * Writes whole ordinary documents (single document or list of documents).
     *
     * @param array<int|string, mixed> $docs
     * @param array<string, mixed> $callOpts
     *
     * @return array{written: int}
     */
    public function upsert(array $docs, array $callOpts = []): array
    {
        $wireDocs = $this->encodeDocs($docs, partial: false);
        $resp = $this->native->upsert($wireDocs, $callOpts);
        $written = isset($resp['indexed_count']) && is_int($resp['indexed_count'])
            ? $resp['indexed_count']
            : count($wireDocs);
        return ['written' => $written];
    }

    /**
     * Merges partial ordinary documents into stored documents; `null` values are rejected.
     *
     * @param array<int|string, mixed> $docs
     * @param array<string, mixed> $callOpts
     *
     * @return array{written: int}
     */
    public function update(array $docs, array $callOpts = []): array
    {
        $wireDocs = $this->encodeDocs($docs, partial: true);
        $resp = $this->native->merge($wireDocs, $callOpts);
        $written = isset($resp['indexed_count']) && is_int($resp['indexed_count'])
            ? $resp['indexed_count']
            : count($wireDocs);
        return ['written' => $written];
    }

    /**
     * Upserts any number of ordinary documents in byte/count-capped batches.
     *
     * @param iterable<array<string, mixed>|\stdClass> $docs
     * @param array<string, mixed> $bulkOpts
     * @param array<string, mixed> $callOpts
     */
    public function bulkUpsert(iterable $docs, array $bulkOpts = [], array $callOpts = []): BulkResult
    {
        $types = $this->types;
        $encoded = (static function () use ($docs, $types): \Generator {
            foreach ($docs as $doc) {
                yield Documents::encodeDocument($doc, $types, partial: false);
            }
        })();

        return $this->native->bulkIndex($encoded, $bulkOpts, $callOpts);
    }

    /**
     * Deletes documents by ID (single ID or list of IDs).
     *
     * @param string|int|list<string|int> $ids
     * @param array<string, mixed> $callOpts
     *
     * @return array{deleted: int}
     */
    public function delete(string|int|array $ids, array $callOpts = []): array
    {
        $idList = self::normalizeIdList($ids);
        $resp = $this->native->deleteByQuery(['filter' => ['terms' => ['id' => $idList]]], $callOpts);
        return ['deleted' => isset($resp['deleted']) ? (int) $resp['deleted'] : 0];
    }

    /**
     * Deletes every document matching `$filter`.
     *
     * @param array<string, mixed> $filter
     * @param array<string, mixed> $callOpts
     *
     * @return array{deleted: int}
     */
    public function deleteWhere(array $filter, array $callOpts = []): array
    {
        if ($filter === [] || array_is_list($filter)) {
            throw new KoshaConfigException('deleteWhere needs a non-empty filter object');
        }
        $resp = $this->native->deleteByQuery(['filter' => F::normalizeFilter($filter)], $callOpts);
        return ['deleted' => isset($resp['deleted']) ? (int) $resp['deleted'] : 0];
    }

    /**
     * Persists buffered writes now. Never needed before a strong read.
     *
     * @param array<string, mixed> $callOpts
     *
     * @return array<string, mixed>
     */
    public function flush(array $callOpts = []): array
    {
        return $this->native->flush($callOpts);
    }

    /**
     * @param array<string, mixed> $callOpts
     *
     * @return array<string, mixed>
     */
    public function stats(array $callOpts = []): array
    {
        return $this->native->stats($callOpts);
    }

    // --- Reads ---

    /**
     * Returns the stored ordinary document for `$id`, or `null` if not found.
     *
     * @param list<string>|null $select
     * @param array<string, mixed> $callOpts
     *
     * @return array<string, mixed>|null
     */
    public function get(
        string|int $id,
        ?array $select = null,
        ?string $consistency = null,
        array $callOpts = [],
    ): ?array {
        $docId = Documents::documentId(['id' => $id]);
        $body = [
            'query_text' => '',
            'filter' => ['match_all' => new \stdClass()],
            'max_results' => 1,
            'sort' => [['_id' => ['order' => 'desc']]],
            'search_after' => [$docId . "\0"],
        ];

        if ($select !== null) {
            $inc = self::validateStrings('select', $select);
            if (!in_array('id', $inc, true)) {
                $inc[] = 'id';
            }
            $body['source_includes'] = $inc;
        }
        if (self::validateConsistency($consistency) !== null) {
            $body['consistency'] = $consistency;
        }

        $resp = $this->native->search($this->withDefaultConsistency($body), $callOpts);
        $results = isset($resp['results']) && is_array($resp['results']) ? $resp['results'] : [];
        foreach ($results as $hit) {
            if (is_array($hit) && ($hit['doc_id'] ?? null) === $docId) {
                return Documents::decodeHit($hit)['document'];
            }
        }
        return null;
    }

    /**
     * Checks which IDs exist in this namespace.
     *
     * @param string|int|list<string|int> $ids
     * @param array<string, mixed> $callOpts
     *
     * @return array<string, mixed>
     */
    public function exists(string|int|array $ids, array $callOpts = []): array
    {
        return $this->native->exists(self::normalizeIdList($ids), $callOpts);
    }

    /**
     * Lexical (BM25) search; requires no embeddings.
     *
     * @param array<string, mixed> $options
     * @param array<string, mixed> $callOpts
     *
     * @return array<string, mixed>
     */
    public function search(string $text = '', array $options = [], array $callOpts = []): array
    {
        $body = $this->withDefaultConsistency(self::buildSearchBody($text, $options));
        return Documents::decodeSearch($this->native->search($body, $callOpts));
    }

    /**
     * kNN vector search by `vector`, or by `text` embedded using the namespace's configured model.
     *
     * @param array<string, mixed> $options
     * @param array<string, mixed> $callOpts
     *
     * @return array<string, mixed>
     */
    public function semanticSearch(string $field, array $options, array $callOpts = []): array
    {
        self::checkKeys('semanticSearch', $options, self::SEMANTIC_KEYS);
        $k = $options['k'] ?? 10;
        $kInt = self::intAtLeast('k', $k, 1);

        $searchOpts = ['limit' => $kInt];
        if (array_key_exists('select', $options)) {
            $searchOpts['select'] = $options['select'];
        }
        if (array_key_exists('rerank', $options)) {
            $searchOpts['rerank'] = $options['rerank'];
        }
        if (array_key_exists('consistency', $options)) {
            $searchOpts['consistency'] = $options['consistency'];
        }

        $body = self::buildSearchBody('', $searchOpts);
        unset($body['filter']);

        $numCandidates = $options['numCandidates'] ?? $options['num_candidates'] ?? null;
        $body['knn'] = self::buildKnn(
            $field,
            $options['text'] ?? null,
            $options['vector'] ?? null,
            $kInt,
            $numCandidates,
            $options['filter'] ?? null,
        );
        $body['mode'] = 'semantic';

        return Documents::decodeSearch($this->native->search($this->withDefaultConsistency($body), $callOpts));
    }

    /**
     * Lexical + kNN search fused with Reciprocal Rank Fusion (RRF).
     *
     * @param array<string, mixed> $options
     * @param array<string, mixed> $callOpts
     *
     * @return array<string, mixed>
     */
    public function hybridSearch(string $text, string $field, array $options = [], array $callOpts = []): array
    {
        self::checkKeys('hybridSearch', $options, self::HYBRID_KEYS);
        if ($text === '') {
            throw new KoshaConfigException('hybrid search needs the lexical text');
        }

        $hasVector = array_key_exists('vector', $options) && $options['vector'] !== null;
        $semanticText = $options['semanticText'] ?? $options['semantic_text'] ?? null;
        if ($hasVector && $semanticText !== null) {
            throw new KoshaConfigException('hybridSearch accepts at most one of vector and semanticText');
        }

        $searchOpts = ['limit' => $options['limit'] ?? 10];
        foreach (['filter', 'select', 'rerank', 'consistency'] as $k) {
            if (array_key_exists($k, $options)) {
                $searchOpts[$k] = $options[$k];
            }
        }

        $body = self::buildSearchBody($text, $searchOpts);
        $effectiveSemanticText = $hasVector ? null : ($semanticText ?? $text);
        $k = self::intAtLeast('k', $options['k'] ?? 50, 1);

        $body['knn'] = self::buildKnn(
            $field,
            $effectiveSemanticText,
            $hasVector ? $options['vector'] : null,
            $k,
            null,
            $options['filter'] ?? null,
        );
        $body['mode'] = 'hybrid';

        $rankConstant = $options['rankConstant'] ?? $options['rank_constant'] ?? null;
        if ($rankConstant !== null) {
            $body['rank'] = ['rrf' => ['rank_constant' => self::intAtLeast('rankConstant', $rankConstant, 1)]];
        }

        return Documents::decodeSearch($this->native->search($this->withDefaultConsistency($body), $callOpts));
    }

    /**
     * Counts matching documents. `exact: false` may stop at the server's cap (lower bound).
     *
     * @param array<string, mixed>|null $filter
     * @param array<string, mixed> $callOpts
     *
     * @return array{count: int, exact: bool, diagnostics: array<string, mixed>}
     */
    public function count(
        ?array $filter = null,
        bool $exact = true,
        string $text = '',
        ?string $consistency = null,
        array $callOpts = [],
    ): array {
        $opts = ['limit' => 0];
        if ($filter !== null) {
            $opts['filter'] = $filter;
        }
        if ($consistency !== null) {
            $opts['consistency'] = $consistency;
        }
        $body = self::buildSearchBody($text, $opts);
        $body['exact_total_hits'] = $exact;

        $res = Documents::decodeSearch($this->native->search($this->withDefaultConsistency($body), $callOpts));
        return [
            'count' => $res['total'],
            'exact' => $res['total_exact'],
            'diagnostics' => $res['diagnostics'],
        ];
    }

    /**
     * Runs named aggregations (`F::terms`, `F::histogram`, `F::dateHistogram`, `F::metric`).
     *
     * @param array<string, array<string, mixed>> $aggs
     * @param array<string, mixed>|null $filter
     * @param array<string, mixed> $callOpts
     *
     * @return array<string, mixed>
     */
    public function aggregate(
        array $aggs,
        ?array $filter = null,
        string $text = '',
        ?string $consistency = null,
        array $callOpts = [],
    ): array {
        if ($aggs === [] || array_is_list($aggs)) {
            throw new KoshaConfigException('aggregate needs a non-empty map of named aggregations');
        }
        $opts = ['limit' => 0];
        if ($filter !== null) {
            $opts['filter'] = $filter;
        }
        if ($consistency !== null) {
            $opts['consistency'] = $consistency;
        }
        $body = self::buildSearchBody($text, $opts);
        $body['aggs'] = $aggs;

        return Documents::decodeSearch($this->native->search($this->withDefaultConsistency($body), $callOpts));
    }

    /**
     * Yields every matching hit page by page using a stable sort cursor (not a snapshot).
     *
     * @param array<string, mixed> $options
     * @param array<string, mixed> $callOpts
     *
     * @return \Generator<int, array<string, mixed>>
     */
    public function iterate(
        string $text = '',
        array $options = [],
        int $pageSize = 500,
        array $callOpts = [],
    ): \Generator {
        foreach (['offset', 'rerank', 'highlight', 'highlightTags', 'highlight_tags', 'limit'] as $bad) {
            if (array_key_exists($bad, $options) && $options[$bad] !== null) {
                throw new KoshaConfigException("iterate pages with a cursor; {$bad} is not supported (use search)");
            }
        }

        $effectivePageSize = self::intAtLeast('pageSize', $pageSize, 1);
        $opts = $options;
        $opts['limit'] = $effectivePageSize;
        $body = $this->withDefaultConsistency(self::buildSearchBody($text, $opts));

        // Eagerly validate pagination rules before returning the generator.
        $rawGen = Paginator::searchAll($this->native, $body, $effectivePageSize, $callOpts);

        return (static function () use ($rawGen): \Generator {
            foreach ($rawGen as $rawHit) {
                yield Documents::decodeHit($rawHit);
            }
        })();
    }

    /**
     * Runs N independent searches with bounded client-side concurrency (up to 32).
     *
     * Uses `curl_multi` when backed by CurlTransport. Outcomes are always returned
     * in input order with per-query error isolation:
     * `['index' => int, 'ok' => true, 'result' => array]` or
     * `['index' => int, 'ok' => false, 'error' => KoshaException]`.
     *
     * @param list<string|array<string, mixed>> $queries
     * @param array<string, mixed> $callOpts
     *
     * @return list<array{index: int, ok: true, result: array<string, mixed>}|array{index: int, ok: false, error: KoshaException}>
     */
    public function searchMany(array $queries, int $concurrency = 4, array $callOpts = []): array
    {
        Transport::validateCallOpts($callOpts);
        $limit = self::intAtLeast('concurrency', $concurrency, 1);
        if ($limit > self::MAX_SEARCH_MANY_CONCURRENCY) {
            throw new KoshaConfigException('concurrency is at most ' . self::MAX_SEARCH_MANY_CONCURRENCY);
        }

        $searchPath = $this->path('search');
        $requests = [];
        $idx = 0;

        foreach ($queries as $q) {
            if (is_string($q)) {
                $text = $q;
                $searchOpts = [];
                $qCallOpts = $callOpts;
            } elseif (is_array($q) && !array_is_list($q)) {
                $text = '';
                if (array_key_exists('text', $q)) {
                    if (!is_string($q['text'])) {
                        throw new KoshaConfigException('searchMany query "text" must be a string');
                    }
                    $text = $q['text'];
                }
                $searchOpts = [];
                $qCallOpts = $callOpts;
                foreach ($q as $k => $v) {
                    if ($k === 'text') {
                        continue;
                    }
                    if (isset(self::CALL_OPT_KEYS[(string) $k])) {
                        $qCallOpts[$k] = $v;
                    } else {
                        $searchOpts[$k] = $v;
                    }
                }
            } else {
                throw new KoshaConfigException('searchMany queries must be strings or associative option arrays');
            }

            $body = $this->withDefaultConsistency(self::buildSearchBody($text, $searchOpts));
            $requests[$idx] = [
                'method' => 'POST',
                'path' => $searchPath,
                'body' => $body,
                'callOpts' => $qCallOpts,
            ];
            $idx++;
        }

        $rawOutcomes = $this->transport->requestMany($requests, $limit);
        $out = [];
        foreach ($rawOutcomes as $i => $outcome) {
            if ($outcome['ok']) {
                $data = is_array($outcome['data']) ? $outcome['data'] : [];
                $out[] = [
                    'index' => (int) $i,
                    'ok' => true,
                    'result' => Documents::decodeSearch($data),
                ];
            } else {
                $out[] = [
                    'index' => (int) $i,
                    'ok' => false,
                    'error' => $outcome['error'],
                ];
            }
        }
        return $out;
    }

    // --- Branches ---

    /**
     * Creates a copy-on-write branch and returns its handle.
     *
     * @param array<string, mixed> $callOpts
     */
    public function createBranch(string $name, array $callOpts = []): self
    {
        if (trim($name) === '') {
            throw new KoshaConfigException('branch name is empty');
        }
        $this->transport->request('POST', $this->path('branch'), ['name' => $name], $callOpts);
        return new self(
            $this->transport,
            new NativeNamespace($this->transport, $name),
            $this->types,
            $this->consistency,
        );
    }

    /**
     * Lists branches of this namespace.
     *
     * @param array<string, mixed> $callOpts
     *
     * @return list<array<string, mixed>>
     */
    public function listBranches(array $callOpts = []): array
    {
        $resp = $this->transport->request('GET', $this->path('branches'), null, $callOpts);
        if (is_array($resp) && isset($resp['branches']) && is_array($resp['branches'])) {
            /** @var list<array<string, mixed>> */
            return array_values($resp['branches']);
        }
        return [];
    }

    /**
     * Deletes this namespace, which must be a branch.
     *
     * @param array<string, mixed> $callOpts
     *
     * @return array<string, mixed>
     */
    public function deleteBranch(array $callOpts = []): array
    {
        /** @var array<string, mixed> */
        return $this->transport->request('DELETE', $this->path('branch'), null, $callOpts);
    }

    // --- Internal helpers ---

    /**
     * Builds the native `/v1` search request body from ordinary search options.
     *
     * @param array<string, mixed> $options
     *
     * @return array<string, mixed>
     */
    public static function buildSearchBody(string $text, array $options = []): array
    {
        self::checkKeys('search', $options, self::SEARCH_KEYS);

        $limit = self::intAtLeast('limit', $options['limit'] ?? 10, 0);
        $body = [
            'query_text' => $text,
            'max_results' => $limit,
        ];

        if (array_key_exists('filter', $options) && $options['filter'] !== null) {
            $body['filter'] = F::normalizeFilter($options['filter']);
        } elseif ($text === '') {
            $body['filter'] = ['match_all' => new \stdClass()];
        }

        if (array_key_exists('fields', $options) && $options['fields'] !== null) {
            $body['fields'] = self::validateStrings('fields', $options['fields']);
        }
        if (array_key_exists('select', $options) && $options['select'] !== null) {
            $body['source_includes'] = self::validateStrings('select', $options['select']);
        }

        $offset = self::intAtLeast('offset', $options['offset'] ?? 0, 0);
        if ($offset > 0) {
            $body['from'] = $offset;
        }

        if (array_key_exists('sort', $options) && $options['sort'] !== null) {
            $body['sort'] = self::normalizeSort($options['sort']);
        }

        $hasHighlight = array_key_exists('highlight', $options) && $options['highlight'] !== null;
        if ($hasHighlight) {
            $hlFields = [];
            foreach (self::validateStrings('highlight', $options['highlight'], nonEmpty: true) as $f) {
                $hlFields[$f] = new \stdClass();
            }
            $body['highlight'] = ['fields' => $hlFields];
        }

        $tags = $options['highlightTags'] ?? $options['highlight_tags'] ?? null;
        if ($tags !== null) {
            if (!$hasHighlight) {
                throw new KoshaConfigException('highlightTags needs highlight (the fields to highlight)');
            }
            if (!is_array($tags) || !array_is_list($tags) || count($tags) !== 2 || !is_string($tags[0]) || !is_string($tags[1])) {
                throw new KoshaConfigException('highlightTags is [pre, post], e.g. ["<mark>", "</mark>"]');
            }
            $body['highlight']['pre_tags'] = [$tags[0]];
            $body['highlight']['post_tags'] = [$tags[1]];
        }

        if (array_key_exists('operator', $options) && $options['operator'] !== null) {
            $op = $options['operator'];
            if ($op !== 'and' && $op !== 'or') {
                $rendered = @json_encode($op);
                throw new KoshaConfigException("operator is \"and\" or \"or\", got {$rendered}");
            }
            $body['operator'] = $op;
        }

        if (array_key_exists('rerank', $options) && $options['rerank'] !== null) {
            $rerank = $options['rerank'];
            if (!is_array($rerank) || ($rerank !== [] && array_is_list($rerank))) {
                throw new KoshaConfigException('rerank must be an associative array like ["provider" => ..., "model" => ..., "field" => ...]');
            }
            self::checkKeys('rerank', $rerank, self::RERANK_KEYS);
            $body['rerank'] = $rerank;
        }

        if (array_key_exists('consistency', $options) && $options['consistency'] !== null) {
            $body['consistency'] = self::validateConsistency($options['consistency']);
        }

        $exactTotal = $options['exactTotal'] ?? $options['exact_total'] ?? false;
        if ($exactTotal) {
            $body['exact_total_hits'] = true;
        }

        if (!empty($options['timings'])) {
            $body['timings'] = true;
        }

        return $body;
    }

    /**
     * @param array<int|string, mixed> $docs
     *
     * @return list<array{id: string, fields: list<array{name: string, field_type: string, value: string}>}>
     */
    private function encodeDocs(array $docs, bool $partial): array
    {
        if ($docs === []) {
            return [];
        }
        $list = array_is_list($docs) ? $docs : [$docs];
        $encoded = [];
        foreach ($list as $d) {
            if (!is_array($d) && !$d instanceof \stdClass) {
                throw new KoshaConfigException('a document must be an associative array or object');
            }
            $encoded[] = Documents::encodeDocument($d, $this->types, $partial);
        }
        return $encoded;
    }

    /**
     * @param array<string, mixed> $body
     *
     * @return array<string, mixed>
     */
    private function withDefaultConsistency(array $body): array
    {
        if ($this->consistency !== null && !isset($body['consistency'])) {
            $body['consistency'] = $this->consistency;
        }
        return $body;
    }

    private function path(?string $action = null): string
    {
        $base = '/v1/namespaces/' . rawurlencode($this->name());
        return $action !== null ? "{$base}/{$action}" : $base;
    }

    /**
     * @param array<string, mixed> $opts
     * @param array<string, true> $allowed
     */
    private static function checkKeys(string $what, array $opts, array $allowed): void
    {
        $unknown = [];
        foreach (array_keys($opts) as $k) {
            if (!isset($allowed[(string) $k])) {
                $unknown[] = (string) $k;
            }
        }
        if ($unknown !== []) {
            throw new KoshaConfigException("{$what}: unsupported option(s) " . implode(', ', $unknown));
        }
    }

    private static function intAtLeast(string $name, mixed $v, int $min): int
    {
        if (!is_int($v) || $v < $min) {
            $rendered = @json_encode($v);
            throw new KoshaConfigException("{$name} must be an integer >= {$min}, got {$rendered}");
        }
        return $v;
    }

    /**
     * @return list<string>
     */
    private static function validateStrings(string $name, mixed $v, bool $nonEmpty = false): array
    {
        if (!is_array($v) || !array_is_list($v) || ($nonEmpty && $v === [])) {
            throw new KoshaConfigException("{$name} must be " . ($nonEmpty ? 'a non-empty' : 'an') . ' array of non-empty strings');
        }
        foreach ($v as $item) {
            if (!is_string($item) || $item === '') {
                throw new KoshaConfigException("{$name} must be " . ($nonEmpty ? 'a non-empty' : 'an') . ' array of non-empty strings');
            }
        }
        /** @var list<string> $v */
        return $v;
    }

    private static function validateConsistency(mixed $v): ?string
    {
        if ($v === null) {
            return null;
        }
        if ($v !== 'strong' && $v !== 'eventual') {
            throw new KoshaConfigException('consistency must be "strong" or "eventual"');
        }
        return $v;
    }

    /**
     * @return list<array<string, mixed>>
     */
    private static function normalizeSort(mixed $v): array
    {
        $entries = (is_array($v) && array_is_list($v)) ? $v : [$v];
        $out = [];
        foreach ($entries as $e) {
            if (is_string($e)) {
                $desc = str_starts_with($e, '-');
                $field = $desc ? substr($e, 1) : $e;
                if ($field === '') {
                    throw new KoshaConfigException('sort entries are "field", "-field" or ["field" => ["order" => ...]]');
                }
                $out[] = [$field => ['order' => $desc ? 'desc' : 'asc']];
            } elseif (is_array($e) && !array_is_list($e) && count($e) === 1) {
                $out[] = $e;
            } else {
                $rendered = @json_encode($e);
                throw new KoshaConfigException("sort entries are \"field\", \"-field\" or [\"field\" => [\"order\" => ...]], got {$rendered}");
            }
        }
        return $out;
    }

    /**
     * @return array<string, mixed>
     */
    private static function buildKnn(
        string $field,
        mixed $text,
        mixed $vector,
        int $k,
        mixed $numCandidates,
        mixed $filter,
    ): array {
        if ($field === '') {
            throw new KoshaConfigException('semantic search needs the vector field name');
        }
        if (($text === null) === ($vector === null)) {
            throw new KoshaConfigException(
                'semantic search needs exactly one of text (embedded by the namespace\'s configured model; see putSchema) and vector'
            );
        }

        $out = ['field' => $field, 'k' => $k];
        if ($text !== null) {
            if (!is_string($text) || $text === '') {
                throw new KoshaConfigException('semantic text must be a non-empty string');
            }
            $out['query_text'] = $text;
        } else {
            if (!is_array($vector) || $vector === [] || !array_is_list($vector)) {
                throw new KoshaConfigException('vector must be a non-empty array of finite numbers');
            }
            foreach ($vector as $x) {
                if ((!is_int($x) && !is_float($x)) || !is_finite((float) $x)) {
                    throw new KoshaConfigException('vector must be a non-empty array of finite numbers');
                }
            }
            $out['vector'] = $vector;
        }

        if ($numCandidates !== null) {
            $out['num_candidates'] = self::intAtLeast('numCandidates', $numCandidates, 1);
        }
        if ($filter !== null) {
            $out['filter'] = F::normalizeFilter($filter);
        }

        return $out;
    }

    /**
     * @param string|int|list<string|int> $ids
     *
     * @return list<string>
     */
    private static function normalizeIdList(string|int|array $ids): array
    {
        $raw = is_array($ids) ? $ids : [$ids];
        if ($raw === []) {
            throw new KoshaConfigException('pass at least one id');
        }
        $out = [];
        foreach ($raw as $id) {
            $out[] = Documents::documentId(['id' => $id]);
        }
        return $out;
    }
}
