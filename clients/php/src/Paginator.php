<?php

declare(strict_types=1);

namespace Decover\Kosha;

/**
 * Stable cursor pagination (`search_after`) over Kosha search requests.
 */
final class Paginator
{
    private const ID_ASC = ['_id' => ['order' => 'asc']];

    /**
     * Extracts the field name from a sort entry (`'date'` or `['date' => ['order' => 'desc']]`).
     */
    public static function sortKey(mixed $entry): string
    {
        if (is_string($entry) && $entry !== '') {
            return ltrim($entry, '-');
        }
        if (is_array($entry) && !array_is_list($entry) && count($entry) === 1) {
            $key = (string) array_key_first($entry);
            if ($key !== '') {
                return $key;
            }
        }
        $rendered = @json_encode($entry, JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE);
        throw new KoshaConfigException("searchAll: unsupported sort entry {$rendered}");
    }

    /**
     * Builds the normalized paged search request with `_id` tie-break and
     * sort fields preserved in `source_includes` / stripped from `source_excludes`.
     *
     * @param array<string, mixed> $request
     *
     * @return array{body: array<string, mixed>, keys: list<string>, descending: list<bool>}
     */
    public static function pagedRequest(array $request, int $pageSize): array
    {
        if (array_key_exists('from', $request) && $request['from'] !== null) {
            throw new KoshaConfigException('searchAll pages with search_after; do not set from');
        }
        if (array_key_exists('search_after', $request) && $request['search_after'] !== null) {
            throw new KoshaConfigException('searchAll sets search_after itself');
        }
        if (array_key_exists('rerank', $request) && $request['rerank'] !== null) {
            throw new KoshaConfigException('searchAll cannot page a reranked search');
        }
        $mode = $request['mode'] ?? null;
        if (
            (array_key_exists('knn', $request) && $request['knn'] !== null)
            || (array_key_exists('rank', $request) && $request['rank'] !== null)
            || $mode === 'semantic'
            || $mode === 'hybrid'
        ) {
            throw new KoshaConfigException('searchAll cannot page a kNN or hybrid search');
        }
        if ($pageSize < 1) {
            throw new KoshaConfigException('pageSize must be a positive integer');
        }

        $rawSort = $request['sort'] ?? [];
        if (!is_array($rawSort)) {
            throw new KoshaConfigException('sort must be an array');
        }

        $sort = [];
        $keys = [];
        $descending = [];

        foreach ($rawSort as $entry) {
            if (is_string($entry)) {
                $desc = str_starts_with($entry, '-');
                $field = $desc ? substr($entry, 1) : $entry;
                if ($field === '') {
                    throw new KoshaConfigException("searchAll: unsupported sort entry \"{$entry}\"");
                }
                $sort[] = [$field => ['order' => $desc ? 'desc' : 'asc']];
                $keys[] = $field;
                $descending[] = $desc;
            } else {
                $key = self::sortKey($entry);
                /** @var array<string, mixed> $entry */
                $spec = $entry[$key] ?? null;
                $desc = is_array($spec) && (($spec['order'] ?? null) === 'desc');
                $sort[] = $entry;
                $keys[] = $key;
                $descending[] = $desc;
            }
        }

        if ($keys === [] || $keys[count($keys) - 1] !== '_id') {
            $sort[] = self::ID_ASC;
            $keys[] = '_id';
            $descending[] = false;
        }

        $body = $request;
        $body['sort'] = $sort;
        $body['max_results'] = $pageSize;

        if (isset($request['source_includes']) && is_array($request['source_includes'])) {
            $include = [];
            foreach ($request['source_includes'] as $f) {
                $include[(string) $f] = true;
            }
            foreach ($keys as $k) {
                if ($k !== '_id' && $k !== '_score') {
                    $include[$k] = true;
                }
            }
            $body['source_includes'] = array_keys($include);
        }

        if (isset($request['source_excludes']) && is_array($request['source_excludes'])) {
            $keySet = array_flip($keys);
            $filtered = [];
            foreach ($request['source_excludes'] as $f) {
                if (!isset($keySet[(string) $f])) {
                    $filtered[] = $f;
                }
            }
            $body['source_excludes'] = $filtered;
        }

        return ['body' => $body, 'keys' => $keys, 'descending' => $descending];
    }

    /**
     * Selects the sort value for a stored field: for a JSON list (multi-valued keyword),
     * returns its smallest element ascending or largest element descending using
     * pure lexicographical comparison (`strcmp`), mirroring server `list_elements`.
     */
    public static function sortValueOf(string $value, bool $descending): string
    {
        $trimmed = trim($value);
        if (!str_starts_with($value, '[') || !str_ends_with($trimmed, ']')) {
            return $value;
        }
        try {
            $parsed = json_decode($trimmed, true, 512, JSON_THROW_ON_ERROR);
        } catch (\JsonException) {
            return $value;
        }
        if (!is_array($parsed) || !array_is_list($parsed)) {
            return $value;
        }

        $elements = [];
        foreach ($parsed as $el) {
            if (is_string($el)) {
                $elements[] = $el;
            } elseif (is_bool($el)) {
                $elements[] = $el ? 'true' : 'false';
            } elseif (is_int($el) || is_float($el)) {
                $elements[] = Documents::numberText('sort', $el);
            }
        }

        if ($elements === []) {
            return '';
        }

        $best = $elements[0];
        $count = count($elements);
        for ($i = 1; $i < $count; $i++) {
            $cmp = strcmp($elements[$i], $best);
            if ($descending ? $cmp > 0 : $cmp < 0) {
                $best = $elements[$i];
            }
        }
        return $best;
    }

    /**
     * Builds the `search_after` cursor after a wire hit.
     *
     * @param array<string, mixed> $hit
     * @param list<string> $keys
     * @param list<bool> $descending
     *
     * @return list<string>
     */
    public static function cursorFor(array $hit, array $keys, array $descending = []): array
    {
        if (isset($hit['sort']) && is_array($hit['sort']) && count($hit['sort']) === count($keys)) {
            $cursor = [];
            foreach ($hit['sort'] as $v) {
                if ($v === null) {
                    $cursor[] = '';
                } elseif (is_bool($v)) {
                    $cursor[] = $v ? 'true' : 'false';
                } elseif (is_int($v) || is_float($v)) {
                    $cursor[] = Documents::numberText('sort', $v);
                } else {
                    $cursor[] = (string) $v;
                }
            }
            return $cursor;
        }

        $fields = isset($hit['fields']) && is_array($hit['fields']) ? $hit['fields'] : [];
        $cursor = [];
        foreach ($keys as $i => $k) {
            if ($k === '_id') {
                $cursor[] = isset($hit['doc_id']) ? (string) $hit['doc_id'] : '';
                continue;
            }
            if ($k === '_score') {
                $score = $hit['score'] ?? 0;
                $cursor[] = (is_int($score) || is_float($score))
                    ? Documents::numberText('_score', $score)
                    : (string) $score;
                continue;
            }

            $found = null;
            foreach ($fields as $f) {
                if (is_array($f) && ($f['name'] ?? null) === $k && array_key_exists('value', $f)) {
                    $found = (string) $f['value'];
                    break;
                }
            }

            $cursor[] = $found === null
                ? ''
                : self::sortValueOf($found, $descending[$i] ?? false);
        }

        return $cursor;
    }

    /**
     * Iterates every wire hit of a search request page by page using `search_after`.
     *
     * Validates the request eagerly before returning the Generator.
     *
     * @param array<string, mixed> $request
     * @param array<string, mixed> $callOpts
     *
     * @return \Generator<int, array<string, mixed>>
     */
    public static function searchAll(
        NativeNamespace $ns,
        array $request,
        ?int $pageSize = null,
        array $callOpts = [],
    ): \Generator {
        $effectivePageSize = $pageSize ?? (isset($request['max_results']) ? (int) $request['max_results'] : 500);
        $prepared = self::pagedRequest($request, $effectivePageSize);

        return (static function () use ($ns, $prepared, $effectivePageSize, $callOpts): \Generator {
            $body = $prepared['body'];
            $keys = $prepared['keys'];
            $descending = $prepared['descending'];
            $cursor = null;

            for (;;) {
                $req = $cursor !== null ? array_merge($body, ['search_after' => $cursor]) : $body;
                $page = $ns->search($req, $callOpts);
                $hits = isset($page['results']) && is_array($page['results']) ? $page['results'] : [];

                foreach ($hits as $hit) {
                    if (is_array($hit)) {
                        yield $hit;
                    }
                }

                if (count($hits) < $effectivePageSize) {
                    return;
                }

                /** @var array<string, mixed> $lastHit */
                $lastHit = $hits[count($hits) - 1];
                $next = self::cursorFor($lastHit, $keys, $descending);
                if ($cursor !== null && $next === $cursor) {
                    throw new KoshaConfigException(
                        'searchAll: the cursor did not advance (is a sort field stored and returned?)'
                    );
                }
                $cursor = $next;
            }
        })();
    }
}
