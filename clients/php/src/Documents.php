<?php

declare(strict_types=1);

namespace Decover\Kosha;

/**
 * Ordinary-document encoding/decoding and normalized search results
 * (clients/SDK.md; pinned by clients/conformance/sdk/documents.json and results.json).
 */
final class Documents
{
    /** Below this length a numeric list is inferred as a Keyword JSON list, not a Vector. */
    public const MIN_VECTOR_DIM = 8;

    /** @var array<string, string> */
    public const FIELD_TYPES = [
        'text' => 'Text',
        'keyword' => 'Keyword',
        'integer' => 'Integer',
        'float' => 'Float',
        'date' => 'Date',
        'boolean' => 'Boolean',
        'vector' => 'Vector',
        'geo_point' => 'GeoPoint',
    ];

    /** @var list<string> */
    public const DIAGNOSTIC_KEYS = [
        'consistency_fallback',
        'exhaustive_search_count',
        'knn_degraded_segments',
        'knn_filtered_candidates',
        'knn_mode',
        'prefix_expansions_truncated',
        'rerank_degraded',
        'rerank_degraded_reason',
        'timings',
    ];

    /**
     * Normalizes declared field type maps: `['status' => 'keyword']` -> `['status' => 'Keyword']`.
     *
     * @param array<string, string> $types
     *
     * @return array<string, string>
     */
    public static function normalizeTypes(array $types): array
    {
        $out = [];
        $wireValues = array_flip(self::FIELD_TYPES);
        foreach ($types as $name => $kind) {
            if (!is_string($name) || $name === '') {
                throw new KoshaConfigException('declared type field names must be non-empty strings');
            }
            if (!is_string($kind) || $kind === '') {
                throw new KoshaConfigException("field \"{$name}\": type must be a non-empty string");
            }
            $key = str_replace('-', '_', strtolower($kind));
            if (isset(self::FIELD_TYPES[$key])) {
                $out[$name] = self::FIELD_TYPES[$key];
            } elseif (isset($wireValues[$kind])) {
                $out[$name] = $kind;
            } else {
                $allowed = implode(', ', array_keys(self::FIELD_TYPES));
                throw new KoshaConfigException("field \"{$name}\": unknown type \"{$kind}\" (one of {$allowed})");
            }
        }
        return $out;
    }

    /**
     * Shortest round-trip numeric representation; integral floats omit `.0`
     * so all SDKs agree on wire formatting.
     */
    public static function numberText(string $name, int|float $value): string
    {
        if (is_int($value)) {
            return (string) $value;
        }
        if (!is_finite($value)) {
            $label = is_nan($value) ? 'NAN' : ($value > 0 ? 'INF' : '-INF');
            throw new KoshaConfigException("field \"{$name}\": {$label} is not a finite number");
        }
        if ($value == 0.0) {
            return '0';
        }
        if (floor($value) == $value && abs($value) < 1e21) {
            return sprintf('%.0f', $value);
        }
        return json_encode($value, JSON_THROW_ON_ERROR);
    }

    public static function dateText(\DateTimeInterface $date): string
    {
        $micros = $date->format('u');
        if ($micros !== '000000') {
            $frac = rtrim($micros, '0');
            $tz = $date->getOffset() === 0 ? 'Z' : $date->format('P');
            return $date->format('Y-m-d\TH:i:s') . '.' . $frac . $tz;
        }
        return $date->getOffset() === 0
            ? $date->format('Y-m-d\TH:i:s\Z')
            : $date->format(\DateTimeInterface::ATOM);
    }

    /**
     * Extracts and validates the required `"id"` of an ordinary document.
     */
    public static function documentId(mixed $doc): string
    {
        if ($doc instanceof \stdClass) {
            $arr = get_object_vars($doc);
        } elseif (is_array($doc)) {
            if ($doc !== [] && array_is_list($doc)) {
                throw new KoshaConfigException('a document must be an associative array or object');
            }
            $arr = $doc;
        } else {
            throw new KoshaConfigException('a document must be an associative array or object');
        }

        if (!array_key_exists('id', $arr)) {
            throw new KoshaConfigException('every document needs a non-empty string or integer "id", got null');
        }

        $id = $arr['id'];
        if (is_string($id) && $id !== '') {
            return $id;
        }
        if (is_int($id)) {
            return (string) $id;
        }

        $rendered = json_encode($id, JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE);
        throw new KoshaConfigException("every document needs a non-empty string or integer \"id\", got {$rendered}");
    }

    /**
     * Encodes one ordinary value as a wire field `['name', 'field_type', 'value']`.
     *
     * @return array{name: string, field_type: string, value: string}
     */
    public static function encodeValue(string $name, mixed $value, ?string $declared = null): array
    {
        if ($declared !== null) {
            $wireType = self::normalizeTypes([$name => $declared])[$name];
            return [
                'name' => $name,
                'field_type' => $wireType,
                'value' => self::encodeDeclared($name, $value, $wireType),
            ];
        }

        if (is_bool($value)) {
            return ['name' => $name, 'field_type' => 'Boolean', 'value' => $value ? 'true' : 'false'];
        }
        if (is_int($value) || is_float($value)) {
            return ['name' => $name, 'field_type' => 'Float', 'value' => self::numberText($name, $value)];
        }
        if (is_string($value)) {
            return ['name' => $name, 'field_type' => 'Text', 'value' => $value];
        }
        if ($value instanceof \DateTimeInterface) {
            return ['name' => $name, 'field_type' => 'Date', 'value' => self::dateText($value)];
        }
        if (is_array($value)) {
            if (array_is_list($value) && count($value) >= self::MIN_VECTOR_DIM && self::isNumericList($value)) {
                return ['name' => $name, 'field_type' => 'Vector', 'value' => self::vectorText($name, $value)];
            }
            return ['name' => $name, 'field_type' => 'Keyword', 'value' => self::jsonValue($name, $value)];
        }
        if ($value instanceof \stdClass) {
            return ['name' => $name, 'field_type' => 'Keyword', 'value' => self::jsonValue($name, $value)];
        }

        $type = get_debug_type($value);
        throw new KoshaConfigException(
            "field \"{$name}\": unsupported value of type {$type}; use a string, number, boolean, DateTimeInterface, array or stdClass, or declare the field's type"
        );
    }

    /**
     * Encodes an ordinary document into a wire document `['id' => ..., 'fields' => [...]]`.
     *
     * `null` values are omitted on full writes (`$partial = false`) and rejected on
     * partial updates (`$partial = true`).
     *
     * @param array<string, mixed>|\stdClass $doc
     * @param array<string, string> $types
     *
     * @return array{id: string, fields: list<array{name: string, field_type: string, value: string}>}
     */
    public static function encodeDocument(array|\stdClass $doc, array $types = [], bool $partial = false): array
    {
        $normalizedTypes = $types === [] ? [] : self::normalizeTypes($types);
        $id = self::documentId($doc);
        $arr = $doc instanceof \stdClass ? get_object_vars($doc) : $doc;

        $fields = [];
        foreach ($arr as $rawName => $value) {
            $name = (string) $rawName;
            if ($name === 'id') {
                continue;
            }
            if ($name === '') {
                throw new KoshaConfigException('field names must be non-empty strings');
            }
            if ($value === null) {
                if ($partial) {
                    throw new KoshaConfigException(
                        "document \"{$id}\": update() cannot remove field \"{$name}\"; upsert the whole document instead"
                    );
                }
                continue;
            }
            $fields[] = self::encodeValue($name, $value, $normalizedTypes[$name] ?? null);
        }

        // Promote id as a Keyword field so filters, delete(ids) and get() can select it.
        $fields[] = ['name' => 'id', 'field_type' => 'Keyword', 'value' => $id];

        return ['id' => $id, 'fields' => $fields];
    }

    /**
     * Decodes a wire field value back into an ordinary PHP value.
     */
    public static function decodeValue(mixed $value, ?string $kind): mixed
    {
        if (!is_string($value)) {
            return $value;
        }

        switch ($kind) {
            case 'Integer':
                if (preg_match('/^-?\d+$/', $value) === 1) {
                    $int = filter_var($value, FILTER_VALIDATE_INT);
                    return $int !== false ? $int : (float) $value;
                }
                return $value;

            case 'Float':
                if (preg_match('/^-?\d+$/', $value) === 1) {
                    $int = filter_var($value, FILTER_VALIDATE_INT);
                    return $int !== false ? $int : (float) $value;
                }
                if (is_numeric($value)) {
                    $f = (float) $value;
                    return is_finite($f) ? $f : $value;
                }
                return $value;

            case 'Boolean':
                return $value === 'true';

            case 'Vector':
            case 'Keyword':
            case 'GeoPoint':
                $trimmed = trim($value);
                if ($trimmed !== '' && ($trimmed[0] === '[' || $trimmed[0] === '{')) {
                    try {
                        return json_decode($trimmed, true, 512, JSON_THROW_ON_ERROR);
                    } catch (\JsonException) {
                        return $value;
                    }
                }
                return $value;

            default:
                return $value;
        }
    }

    /**
     * Decodes wire field entries into an ordinary document array.
     *
     * @param list<array<string, mixed>>|null $fields
     *
     * @return array<string, mixed>
     */
    public static function decodeFields(?string $docId, ?array $fields): array
    {
        $out = $docId === null ? [] : ['id' => $docId];
        foreach ($fields ?? [] as $f) {
            if (!is_array($f)) {
                continue;
            }
            $name = $f['name'] ?? null;
            if (!is_string($name) || $name === '' || ($name === 'id' && $docId !== null)) {
                continue;
            }
            $ft = isset($f['field_type']) && is_string($f['field_type']) ? $f['field_type'] : null;
            $out[$name] = self::decodeValue($f['value'] ?? null, $ft);
        }
        return $out;
    }

    /**
     * Normalizes a single wire hit into `['id', 'score', 'document', ...]`.
     *
     * @param array<string, mixed> $raw
     *
     * @return array<string, mixed>
     */
    public static function decodeHit(array $raw): array
    {
        $id = isset($raw['doc_id']) ? (string) $raw['doc_id'] : '';
        $fields = isset($raw['fields']) && is_array($raw['fields']) ? $raw['fields'] : [];
        $hit = [
            'id' => $id,
            'score' => $raw['score'] ?? null,
            'document' => self::decodeFields($id, $fields),
        ];

        foreach (['highlight', 'rank_details', 'fused_score', 'rerank_score', 'sort'] as $key) {
            if (isset($raw[$key])) {
                $hit[$key] = $raw[$key];
            }
        }

        return $hit;
    }

    /**
     * Normalizes a wire `/v1` search response into the shared SDK result model.
     *
     * @param array<string, mixed> $raw
     *
     * @return array{
     *   hits: list<array<string, mixed>>,
     *   total: int,
     *   total_exact: bool,
     *   diagnostics: array<string, mixed>,
     *   aggregations?: array<string, mixed>
     * }
     */
    public static function decodeSearch(array $raw): array
    {
        $rawResults = isset($raw['results']) && is_array($raw['results']) ? $raw['results'] : [];
        $hits = [];
        foreach ($rawResults as $h) {
            if (is_array($h)) {
                $hits[] = self::decodeHit($h);
            }
        }

        $diagnostics = [];
        foreach (self::DIAGNOSTIC_KEYS as $key) {
            if (isset($raw[$key])) {
                $diagnostics[$key] = $raw[$key];
            }
        }

        $relation = isset($raw['total_hits_relation']) && is_string($raw['total_hits_relation'])
            ? $raw['total_hits_relation']
            : 'eq';

        $out = [
            'hits' => $hits,
            'total' => isset($raw['total_hits']) ? (int) $raw['total_hits'] : count($hits),
            'total_exact' => $relation !== 'gte',
            'diagnostics' => $diagnostics,
        ];

        if (isset($raw['aggregations']) && is_array($raw['aggregations'])) {
            $out['aggregations'] = $raw['aggregations'];
        }

        return $out;
    }

    private static function encodeDeclared(string $name, mixed $v, string $kind): string
    {
        switch ($kind) {
            case 'Text':
                if (is_string($v)) {
                    return $v;
                }
                break;

            case 'Keyword':
                if (is_string($v)) {
                    return $v;
                }
                if (is_array($v) || $v instanceof \stdClass) {
                    return self::jsonValue($name, $v);
                }
                break;

            case 'Integer':
                if (is_int($v)) {
                    return (string) $v;
                }
                if (is_float($v) && is_finite($v) && floor($v) == $v && abs($v) < 1e21) {
                    return $v == 0.0 ? '0' : sprintf('%.0f', $v);
                }
                break;

            case 'Float':
                if (is_int($v) || is_float($v)) {
                    return self::numberText($name, $v);
                }
                break;

            case 'Boolean':
                if (is_bool($v)) {
                    return $v ? 'true' : 'false';
                }
                break;

            case 'Date':
                if ($v instanceof \DateTimeInterface) {
                    return self::dateText($v);
                }
                if (is_string($v) && $v !== '') {
                    return $v;
                }
                break;

            case 'Vector':
                if (is_array($v) && $v !== [] && array_is_list($v)) {
                    if (self::isNumericList($v)) {
                        return self::vectorText($name, $v);
                    }
                    $allNestedNumeric = true;
                    foreach ($v as $sub) {
                        if (!is_array($sub) || $sub === [] || !array_is_list($sub) || !self::isNumericList($sub)) {
                            $allNestedNumeric = false;
                            break;
                        }
                    }
                    if ($allNestedNumeric) {
                        $parts = [];
                        foreach ($v as $sub) {
                            /** @var list<int|float> $sub */
                            $parts[] = self::vectorText($name, $sub);
                        }
                        return '[' . implode(',', $parts) . ']';
                    }
                }
                break;

            case 'GeoPoint':
                if (is_string($v) && $v !== '') {
                    return $v;
                }
                if (
                    is_array($v)
                    && !array_is_list($v)
                    && isset($v['lat'], $v['lon'])
                    && (is_int($v['lat']) || is_float($v['lat']))
                    && (is_int($v['lon']) || is_float($v['lon']))
                ) {
                    return self::jsonValue($name, ['lat' => $v['lat'], 'lon' => $v['lon']]);
                }
                if (is_array($v) && array_is_list($v) && count($v) === 2 && self::isNumericList($v)) {
                    return self::jsonValue($name, $v);
                }
                break;
        }

        $rendered = @json_encode($v, JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE);
        if ($rendered === false) {
            $rendered = get_debug_type($v);
        }
        throw new KoshaConfigException("field \"{$name}\" is declared {$kind} but the value is {$rendered}");
    }

    /**
     * @param list<mixed> $values
     */
    private static function isNumericList(array $values): bool
    {
        foreach ($values as $x) {
            if (!is_int($x) && !is_float($x)) {
                return false;
            }
        }
        return true;
    }

    /**
     * @param list<int|float> $values
     */
    private static function vectorText(string $name, array $values): string
    {
        $parts = [];
        foreach ($values as $x) {
            $parts[] = self::numberText($name, $x);
        }
        return '[' . implode(',', $parts) . ']';
    }

    private static function jsonValue(string $name, mixed $value): string
    {
        $sanitized = self::sanitizeForJson($name, $value);
        try {
            return json_encode(
                $sanitized,
                JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE | JSON_THROW_ON_ERROR,
            );
        } catch (\JsonException $e) {
            throw new KoshaConfigException("field \"{$name}\": {$e->getMessage()}");
        }
    }

    private static function sanitizeForJson(string $name, mixed $v): mixed
    {
        if (is_float($v)) {
            if (!is_finite($v)) {
                $label = is_nan($v) ? 'NAN' : ($v > 0 ? 'INF' : '-INF');
                throw new KoshaConfigException("field \"{$name}\": {$label} is not a finite number");
            }
            if ($v == 0.0) {
                return 0;
            }
            return $v;
        }
        if (is_int($v) || is_string($v) || is_bool($v) || $v === null) {
            return $v;
        }
        if ($v instanceof \DateTimeInterface) {
            return self::dateText($v);
        }
        if (is_array($v)) {
            $out = [];
            foreach ($v as $k => $item) {
                $out[$k] = self::sanitizeForJson($name, $item);
            }
            return $out;
        }
        if ($v instanceof \stdClass) {
            $out = new \stdClass();
            foreach (get_object_vars($v) as $k => $item) {
                $out->{$k} = self::sanitizeForJson($name, $item);
            }
            return $out;
        }

        $type = get_debug_type($v);
        throw new KoshaConfigException("field \"{$name}\": unsupported value of type {$type}");
    }
}
