<?php

declare(strict_types=1);

namespace Decover\Kosha;

/**
 * Typed static builders for native Kosha filters and aggregations.
 *
 * Filter values travel as strings on the `/v1` wire.
 */
final class F
{
    private const VALUE_CLAUSES = [
        'term' => true,
        'terms' => true,
        'range' => true,
        'prefix' => true,
    ];

    private const RANGE_BOUNDS = [
        'gt' => true,
        'gte' => true,
        'lt' => true,
        'lte' => true,
    ];

    private const METRICS = [
        'min' => true,
        'max' => true,
        'sum' => true,
        'avg' => true,
        'value_count' => true,
        'cardinality' => true,
    ];

    /**
     * Exact match on a keyword, number, boolean, or date field.
     *
     * @return array<string, mixed>
     */
    public static function eq(string $field, string|int|float|bool|\DateTimeInterface $value): array
    {
        return ['term' => [self::field($field) => self::value($value)]];
    }

    /**
     * Matches documents whose field equals any of the given values.
     *
     * @param list<string|int|float|bool|\DateTimeInterface> $values
     *
     * @return array<string, mixed>
     */
    public static function anyOf(string $field, array $values): array
    {
        if ($values === []) {
            throw new KoshaConfigException('anyOf needs at least one value');
        }
        $encoded = [];
        foreach ($values as $v) {
            $encoded[] = self::value($v);
        }
        return ['terms' => [self::field($field) => $encoded]];
    }

    /**
     * Range filter on a numeric, date, or keyword field.
     *
     * Accepts named bounds (`F::range('year', gte: 2020, lt: 2025)`) or an
     * associative bounds array (`F::range('year', ['gte' => 2020, 'lt' => 2025])`).
     *
     * @param array<string, string|int|float|bool|\DateTimeInterface>|string|int|float|bool|\DateTimeInterface|null $gt
     * @param array<string, string|int|float|bool|\DateTimeInterface>|null $bounds
     *
     * @return array<string, mixed>
     */
    public static function range(
        string $field,
        array|string|int|float|bool|\DateTimeInterface|null $gt = null,
        string|int|float|bool|\DateTimeInterface|null $gte = null,
        string|int|float|bool|\DateTimeInterface|null $lt = null,
        string|int|float|bool|\DateTimeInterface|null $lte = null,
        ?array $bounds = null,
    ): array {
        $rawBounds = [];
        if (is_array($gt)) {
            $rawBounds = $gt;
        } elseif ($bounds !== null) {
            $rawBounds = $bounds;
        } else {
            if ($gt !== null) {
                $rawBounds['gt'] = $gt;
            }
            if ($gte !== null) {
                $rawBounds['gte'] = $gte;
            }
            if ($lt !== null) {
                $rawBounds['lt'] = $lt;
            }
            if ($lte !== null) {
                $rawBounds['lte'] = $lte;
            }
        }

        $out = [];
        foreach ($rawBounds as $k => $v) {
            if (!isset(self::RANGE_BOUNDS[(string) $k])) {
                throw new KoshaConfigException("range: unsupported bound \"{$k}\" (expected gt, gte, lt, lte)");
            }
            if ($v !== null) {
                $out[(string) $k] = self::value($v);
            }
        }

        if ($out === []) {
            throw new KoshaConfigException('range needs at least one of gt, gte, lt, lte');
        }

        return ['range' => [self::field($field) => $out]];
    }

    /**
     * Prefix match on a keyword or text field.
     *
     * @return array<string, mixed>
     */
    public static function prefix(string $field, string $value): array
    {
        return ['prefix' => [self::field($field) => self::value($value)]];
    }

    /**
     * Matches documents where `$field` is present.
     *
     * @return array<string, mixed>
     */
    public static function exists(string $field): array
    {
        return ['exists' => ['field' => self::field($field)]];
    }

    /**
     * Matches documents where `$field` is absent.
     *
     * @return array<string, mixed>
     */
    public static function missing(string $field): array
    {
        return ['bool' => ['must_not' => [['exists' => ['field' => self::field($field)]]]]];
    }

    /**
     * Boolean AND across one or more clauses.
     *
     * @param array<string, mixed> ...$clauses
     *
     * @return array<string, mixed>
     */
    public static function allOf(array ...$clauses): array
    {
        return ['bool' => ['must' => self::clauses($clauses)]];
    }

    /**
     * Boolean OR across one or more clauses (`minimum_should_match: 1`).
     *
     * @param array<string, mixed> ...$clauses
     *
     * @return array<string, mixed>
     */
    public static function either(array ...$clauses): array
    {
        return ['bool' => ['should' => self::clauses($clauses), 'minimum_should_match' => 1]];
    }

    /**
     * Boolean NOT across one or more clauses.
     *
     * @param array<string, mixed> ...$clauses
     *
     * @return array<string, mixed>
     */
    public static function not(array ...$clauses): array
    {
        return ['bool' => ['must_not' => self::clauses($clauses)]];
    }

    /**
     * Geo-distance filter (e.g. `distance: "10km"`).
     *
     * @return array<string, mixed>
     */
    public static function geoDistance(string $field, float $lat, float $lon, string $distance): array
    {
        if (!is_finite($lat) || !is_finite($lon)) {
            throw new KoshaConfigException('geoDistance lat and lon must be finite numbers');
        }
        if (trim($distance) === '') {
            throw new KoshaConfigException('geoDistance distance must be a non-empty string');
        }
        return [
            'geo_distance' => [
                'distance' => $distance,
                self::field($field) => ['lat' => $lat, 'lon' => $lon],
            ],
        ];
    }

    /**
     * Terms bucket aggregation.
     *
     * @param array<string, array<string, mixed>>|null $sub
     *
     * @return array<string, mixed>
     */
    public static function terms(string $field, int $size = 10, ?array $sub = null): array
    {
        if ($size < 1) {
            throw new KoshaConfigException("terms aggregation size must be >= 1, got {$size}");
        }
        return self::agg('terms', ['field' => self::field($field), 'size' => $size], $sub);
    }

    /**
     * Numeric histogram aggregation.
     *
     * @param array<string, array<string, mixed>>|null $sub
     *
     * @return array<string, mixed>
     */
    public static function histogram(string $field, int|float $interval, ?array $sub = null): array
    {
        if (!is_finite((float) $interval) || $interval <= 0) {
            throw new KoshaConfigException('histogram interval must be a positive finite number');
        }
        return self::agg('histogram', ['field' => self::field($field), 'interval' => $interval], $sub);
    }

    /**
     * Date histogram aggregation; requires exactly one of `$fixedInterval` or `$calendarInterval`.
     *
     * @param array<string, array<string, mixed>>|null $sub
     *
     * @return array<string, mixed>
     */
    public static function dateHistogram(
        string $field,
        ?string $fixedInterval = null,
        ?string $calendarInterval = null,
        ?string $timeZone = null,
        ?array $sub = null,
    ): array {
        if (($fixedInterval === null) === ($calendarInterval === null)) {
            throw new KoshaConfigException('dateHistogram needs exactly one of fixedInterval and calendarInterval');
        }
        $body = ['field' => self::field($field)];
        if ($fixedInterval !== null) {
            $body['fixed_interval'] = $fixedInterval;
        }
        if ($calendarInterval !== null) {
            $body['calendar_interval'] = $calendarInterval;
        }
        if ($timeZone !== null) {
            $body['time_zone'] = $timeZone;
        }
        return self::agg('date_histogram', $body, $sub);
    }

    /**
     * Metric aggregation (`min`, `max`, `sum`, `avg`, `value_count`, `cardinality`).
     *
     * @return array<string, mixed>
     */
    public static function metric(string $kind, string $field): array
    {
        if (!isset(self::METRICS[$kind])) {
            throw new KoshaConfigException("unknown metric \"{$kind}\"");
        }
        return [$kind => ['field' => self::field($field)]];
    }

    /**
     * Normalizes a hand-written filter by stringifying scalar values inside
     * `term`, `terms`, `range`, and `prefix` clauses.
     */
    public static function normalizeFilter(mixed $clause): mixed
    {
        if ($clause instanceof \stdClass) {
            return $clause;
        }
        if (!is_array($clause)) {
            return $clause;
        }
        if ($clause === []) {
            return [];
        }
        if (array_is_list($clause)) {
            return array_map([self::class, 'normalizeFilter'], $clause);
        }

        $out = [];
        foreach ($clause as $k => $v) {
            if (is_string($k) && isset(self::VALUE_CLAUSES[$k]) && is_array($v) && !array_is_list($v)) {
                $inner = [];
                foreach ($v as $f => $x) {
                    if (is_array($x) && array_is_list($x)) {
                        $inner[$f] = array_map([self::class, 'value'], $x);
                    } elseif (is_array($x)) {
                        $bounds = [];
                        foreach ($x as $b => $y) {
                            $bounds[$b] = isset(self::RANGE_BOUNDS[(string) $b]) ? self::value($y) : $y;
                        }
                        $inner[$f] = $bounds;
                    } else {
                        $inner[$f] = self::value($x);
                    }
                }
                $out[$k] = $inner;
            } elseif ($k === 'match_all' && $v === []) {
                $out[$k] = new \stdClass();
            } else {
                $out[$k] = self::normalizeFilter($v);
            }
        }
        return $out;
    }

    private static function value(mixed $v): string
    {
        if (is_bool($v)) {
            return $v ? 'true' : 'false';
        }
        if (is_int($v) || is_float($v)) {
            return Documents::numberText('filter', $v);
        }
        if (is_string($v)) {
            return $v;
        }
        if ($v instanceof \DateTimeInterface) {
            return Documents::dateText($v);
        }
        $rendered = @json_encode($v, JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE);
        throw new KoshaConfigException("filter value {$rendered} must be a string, number, boolean or DateTimeInterface");
    }

    private static function field(string $name): string
    {
        if ($name === '') {
            throw new KoshaConfigException('filter field must be a non-empty string');
        }
        return $name;
    }

    /**
     * @param list<array<string, mixed>> $clauses
     *
     * @return list<array<string, mixed>>
     */
    private static function clauses(array $clauses): array
    {
        if ($clauses === []) {
            throw new KoshaConfigException('a boolean filter needs at least one clause');
        }
        foreach ($clauses as $c) {
            if ($c === [] || array_is_list($c) || count($c) !== 1) {
                $rendered = @json_encode($c, JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE);
                throw new KoshaConfigException("not a filter clause: {$rendered}");
            }
        }
        return array_values($clauses);
    }

    /**
     * @param array<string, mixed> $body
     * @param array<string, array<string, mixed>>|null $sub
     *
     * @return array<string, mixed>
     */
    private static function agg(string $kind, array $body, ?array $sub): array
    {
        $out = [$kind => $body];
        if ($sub !== null && $sub !== []) {
            $out['aggs'] = $sub;
        }
        return $out;
    }
}
