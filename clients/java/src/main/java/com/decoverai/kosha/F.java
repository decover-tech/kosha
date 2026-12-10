package com.decoverai.kosha;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.jspecify.annotations.Nullable;

/**
 * Fluent builders for native Kosha filter and aggregation clauses ({@code clients/SDK.md}).
 *
 * <p>Scalar filter values are formatted as wire strings (numbers without {@code .0}
 * when integral, booleans as {@code "true"}/{@code "false"}, temporals as ISO-8601).
 */
public final class F {
    private static final Set<String> VALUE_CLAUSES = Set.of("term", "terms", "range", "prefix");
    private static final Set<String> RANGE_BOUNDS = Set.of("gt", "gte", "lt", "lte");
    private static final Set<String> VALID_METRICS = Set.of(
            "min", "max", "sum", "avg", "value_count", "cardinality");

    private F() {}

    /** Matches documents whose {@code field} equals {@code value}. */
    public static Map<String, Object> eq(String field, Object value) {
        requireField(field);
        return Map.of("term", Map.of(field, toFilterString(value)));
    }

    /** Matches documents whose {@code field} equals any of {@code values}. */
    public static Map<String, Object> anyOf(String field, Collection<?> values) {
        requireField(field);
        if (values == null || values.isEmpty()) {
            throw new KoshaConfigException("anyOf needs at least one value");
        }
        List<String> strValues = new ArrayList<>(values.size());
        for (Object v : values) {
            strValues.add(toFilterString(v));
        }
        return Map.of("terms", Map.of(field, List.copyOf(strValues)));
    }

    /** Matches documents whose {@code field} equals any of {@code values}. */
    public static Map<String, Object> anyOf(String field, Object... values) {
        if (values == null || values.length == 0) {
            throw new KoshaConfigException("anyOf needs at least one value");
        }
        return anyOf(field, Arrays.asList(values));
    }

    /** Matches documents whose {@code field} falls within {@code bounds}. */
    public static Map<String, Object> range(String field, Bounds bounds) {
        requireField(field);
        if (bounds == null) {
            throw new KoshaConfigException("range needs bounds");
        }
        Map<String, Object> b = new LinkedHashMap<>();
        if (bounds.gt() != null) {
            b.put("gt", bounds.gt());
        }
        if (bounds.gte() != null) {
            b.put("gte", bounds.gte());
        }
        if (bounds.lt() != null) {
            b.put("lt", bounds.lt());
        }
        if (bounds.lte() != null) {
            b.put("lte", bounds.lte());
        }
        if (b.isEmpty()) {
            throw new KoshaConfigException("range needs at least one of gt, gte, lt, lte");
        }
        return Map.of("range", Map.of(field, b));
    }

    /** Matches keyword values starting with {@code value}. */
    public static Map<String, Object> prefix(String field, String value) {
        requireField(field);
        return Map.of("prefix", Map.of(field, toFilterString(value)));
    }

    /** Matches documents that contain {@code field}. */
    public static Map<String, Object> exists(String field) {
        requireField(field);
        return Map.of("exists", Map.of("field", field));
    }

    /** Matches documents missing {@code field}. */
    public static Map<String, Object> missing(String field) {
        requireField(field);
        return Map.of("bool", Map.of("must_not", List.of(exists(field))));
    }

    /** Matches documents satisfying every clause ({@code AND}). */
    @SafeVarargs
    public static Map<String, Object> allOf(Map<String, Object>... clauses) {
        return allOf(clauses == null ? List.of() : Arrays.asList(clauses));
    }

    /** Matches documents satisfying every clause ({@code AND}). */
    public static Map<String, Object> allOf(List<Map<String, Object>> clauses) {
        List<Map<String, Object>> validated = requireClauses(clauses);
        return Map.of("bool", Map.of("must", validated));
    }

    /** Matches documents satisfying at least one clause ({@code OR}). */
    @SafeVarargs
    public static Map<String, Object> either(Map<String, Object>... clauses) {
        return either(clauses == null ? List.of() : Arrays.asList(clauses));
    }

    /** Matches documents satisfying at least one clause ({@code OR}). */
    public static Map<String, Object> either(List<Map<String, Object>> clauses) {
        List<Map<String, Object>> validated = requireClauses(clauses);
        Map<String, Object> boolBody = new LinkedHashMap<>();
        boolBody.put("should", validated);
        boolBody.put("minimum_should_match", 1);
        return Map.of("bool", boolBody);
    }

    /** Matches documents satisfying none of {@code clauses} ({@code NOT}). */
    @SafeVarargs
    public static Map<String, Object> not(Map<String, Object>... clauses) {
        return not(clauses == null ? List.of() : Arrays.asList(clauses));
    }

    /** Matches documents satisfying none of {@code clauses} ({@code NOT}). */
    public static Map<String, Object> not(List<Map<String, Object>> clauses) {
        List<Map<String, Object>> validated = requireClauses(clauses);
        return Map.of("bool", Map.of("must_not", validated));
    }

    /** Matches geo points within {@code distance} (e.g. {@code "5km"}) of {@code lat}/{@code lon}. */
    public static Map<String, Object> geoDistance(String field, double lat, double lon, String distance) {
        requireField(field);
        if (!Double.isFinite(lat) || !Double.isFinite(lon)) {
            throw new KoshaConfigException("geoDistance lat/lon must be finite numbers");
        }
        if (distance == null || distance.isEmpty()) {
            throw new KoshaConfigException("geoDistance needs a non-empty distance");
        }
        Map<String, Object> coords = new LinkedHashMap<>();
        coords.put("lat", lat);
        coords.put("lon", lon);
        Map<String, Object> inner = new LinkedHashMap<>();
        inner.put("distance", distance);
        inner.put(field, coords);
        return Map.of("geo_distance", inner);
    }

    /** Terms aggregation bucketing by {@code field} with default size 10. */
    public static Map<String, Object> terms(String field) {
        return terms(field, 10, null);
    }

    /** Terms aggregation bucketing by {@code field}. */
    public static Map<String, Object> terms(String field, int size) {
        return terms(field, size, null);
    }

    /** Terms aggregation bucketing by {@code field} with optional sub-aggregations. */
    public static Map<String, Object> terms(
            String field,
            int size,
            @Nullable Map<String, Map<String, Object>> sub) {
        requireField(field);
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("field", field);
        body.put("size", size);
        return withSub("terms", body, sub);
    }

    /** Numeric histogram aggregation bucketing {@code field} by {@code interval}. */
    public static Map<String, Object> histogram(String field, double interval) {
        return histogram(field, interval, null);
    }

    /** Numeric histogram aggregation bucketing {@code field} by {@code interval} with optional sub-aggregations. */
    public static Map<String, Object> histogram(
            String field,
            double interval,
            @Nullable Map<String, Map<String, Object>> sub) {
        requireField(field);
        if (!Double.isFinite(interval) || interval <= 0.0) {
            throw new KoshaConfigException("histogram interval must be a positive finite number");
        }
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("field", field);
        body.put("interval", interval);
        return withSub("histogram", body, sub);
    }

    /** Date histogram aggregation bucketing {@code field} by {@code fixedInterval} or {@code calendarInterval}. */
    public static Map<String, Object> dateHistogram(
            String field,
            @Nullable String fixedInterval,
            @Nullable String calendarInterval) {
        return dateHistogram(field, fixedInterval, calendarInterval, null, null);
    }

    /** Date histogram aggregation with optional {@code timeZone} and sub-aggregations. */
    public static Map<String, Object> dateHistogram(
            String field,
            @Nullable String fixedInterval,
            @Nullable String calendarInterval,
            @Nullable String timeZone,
            @Nullable Map<String, Map<String, Object>> sub) {
        requireField(field);
        boolean hasFixed = fixedInterval != null && !fixedInterval.isEmpty();
        boolean hasCal = calendarInterval != null && !calendarInterval.isEmpty();
        if (hasFixed == hasCal) {
            throw new KoshaConfigException(
                    "dateHistogram needs exactly one of fixedInterval and calendarInterval");
        }
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("field", field);
        if (hasFixed) {
            body.put("fixed_interval", fixedInterval);
        }
        if (hasCal) {
            body.put("calendar_interval", calendarInterval);
        }
        if (timeZone != null && !timeZone.isEmpty()) {
            body.put("time_zone", timeZone);
        }
        return withSub("date_histogram", body, sub);
    }

    /**
     * Metric aggregation ({@code "min"}, {@code "max"}, {@code "sum"}, {@code "avg"},
     * {@code "value_count"}, {@code "cardinality"}).
     */
    public static Map<String, Object> metric(String kind, String field) {
        requireField(field);
        if (kind == null || !VALID_METRICS.contains(kind)) {
            throw new KoshaConfigException("unknown metric \"" + kind + "\"");
        }
        return Map.of(kind, Map.of("field", field));
    }

    /**
     * Normalizes a hand-written filter map by coercing numbers, booleans, and temporals inside
     * value clauses ({@code term}, {@code terms}, {@code range}, {@code prefix}) to wire strings.
     */
    @SuppressWarnings("unchecked")
    public static Map<String, Object> normalizeFilter(Map<String, Object> filter) {
        if (filter == null) {
            throw new KoshaConfigException("filter must not be null");
        }
        return (Map<String, Object>) normalizeAny(filter);
    }

    private static @Nullable Object normalizeAny(@Nullable Object node) {
        if (node instanceof List<?> list) {
            List<Object> out = new ArrayList<>(list.size());
            for (Object item : list) {
                out.add(normalizeAny(item));
            }
            return out;
        }
        if (!(node instanceof Map<?, ?> map)) {
            return node;
        }
        Map<String, Object> out = new LinkedHashMap<>(map.size());
        for (Map.Entry<?, ?> entry : map.entrySet()) {
            String key = String.valueOf(entry.getKey());
            Object val = entry.getValue();
            if (VALUE_CLAUSES.contains(key) && val instanceof Map<?, ?> inner) {
                Map<String, Object> normInner = new LinkedHashMap<>(inner.size());
                for (Map.Entry<?, ?> fieldEntry : inner.entrySet()) {
                    String f = String.valueOf(fieldEntry.getKey());
                    Object x = fieldEntry.getValue();
                    if (x instanceof Collection<?> col) {
                        List<String> vs = new ArrayList<>(col.size());
                        for (Object item : col) {
                            vs.add(toFilterString(item));
                        }
                        normInner.put(f, vs);
                    } else if (x instanceof Map<?, ?> boundsMap) {
                        Map<String, Object> normBounds = new LinkedHashMap<>(boundsMap.size());
                        for (Map.Entry<?, ?> bEntry : boundsMap.entrySet()) {
                            String b = String.valueOf(bEntry.getKey());
                            Object y = bEntry.getValue();
                            normBounds.put(b, RANGE_BOUNDS.contains(b) ? toFilterString(y) : y);
                        }
                        normInner.put(f, normBounds);
                    } else {
                        normInner.put(f, toFilterString(x));
                    }
                }
                out.put(key, normInner);
            } else {
                out.put(key, normalizeAny(val));
            }
        }
        return out;
    }

    static String toFilterString(@Nullable Object value) {
        if (value instanceof String s) {
            return s;
        }
        if (value instanceof Boolean b) {
            return b.toString();
        }
        if (value instanceof Number n) {
            return Documents.formatNumber("filter", n);
        }
        String iso = Documents.formatTemporal(value);
        if (iso != null) {
            return iso;
        }
        throw new KoshaConfigException(
                "filter value must be a string, number, boolean, or date/time, got " + value);
    }

    private static void requireField(@Nullable String field) {
        if (field == null || field.isEmpty()) {
            throw new KoshaConfigException("filter field must be a non-empty string");
        }
    }

    private static List<Map<String, Object>> requireClauses(List<Map<String, Object>> clauses) {
        if (clauses == null || clauses.isEmpty()) {
            throw new KoshaConfigException("a boolean filter needs at least one clause");
        }
        List<Map<String, Object>> out = new ArrayList<>(clauses.size());
        for (Map<String, Object> c : clauses) {
            if (c == null || c.size() != 1) {
                throw new KoshaConfigException("not a valid filter clause: " + c);
            }
            out.add(c);
        }
        return List.copyOf(out);
    }

    private static Map<String, Object> withSub(
            String kind,
            Map<String, Object> body,
            @Nullable Map<String, Map<String, Object>> sub) {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put(kind, body);
        if (sub != null && !sub.isEmpty()) {
            out.put("aggs", sub);
        }
        return out;
    }
}
