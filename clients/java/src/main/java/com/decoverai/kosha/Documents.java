package com.decoverai.kosha;

import com.decoverai.kosha.generated.WireModels;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.lang.reflect.Array;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.jspecify.annotations.Nullable;

/**
 * Ordinary-document mapping and search result normalization
 * ({@code clients/SDK.md}, pinned by {@code clients/conformance/sdk/*.json}).
 */
public final class Documents {
    /** Minimum length for a numeric list to be inferred as a {@code Vector}. */
    public static final int MIN_VECTOR_DIM = 8;

    private static final double MAX_EXACT_DOUBLE_INT = (double) (1L << 53);
    private static final TypeReference<Map<String, Object>> MAP_TYPE = new TypeReference<>() {};
    private static final TypeReference<List<Object>> LIST_TYPE = new TypeReference<>() {};

    private Documents() {}

    /**
     * Converts a map of field-name to type-name strings (e.g. {@code "status" -> "keyword"})
     * into validated {@link FieldType} values. Throws {@link KoshaConfigException} on unknown names.
     */
    public static Map<String, FieldType> normalizeTypes(@Nullable Map<String, String> types) {
        if (types == null || types.isEmpty()) {
            return Map.of();
        }
        Map<String, FieldType> out = new HashMap<>(types.size());
        for (Map.Entry<String, String> entry : types.entrySet()) {
            FieldType ft = FieldType.parse(entry.getValue());
            if (ft == null) {
                throw new KoshaConfigException(
                        "field \"" + entry.getKey() + "\": unknown type \"" + entry.getValue() + "\"");
            }
            out.put(entry.getKey(), ft);
        }
        return Collections.unmodifiableMap(out);
    }

    /**
     * Extracts a document's {@code "id"} as a non-empty string, or throws {@link KoshaConfigException}.
     */
    public static String documentId(Map<String, ?> doc) {
        if (doc == null) {
            throw new KoshaConfigException("document must not be null");
        }
        Object rawId = doc.get("id");
        if (rawId instanceof String s) {
            if (!s.isEmpty()) {
                return s;
            }
        } else if (rawId instanceof Number n) {
            String intText = integerText(n);
            if (intText != null) {
                return intText;
            }
        }
        throw new KoshaConfigException(
                "every document needs a non-empty string or integer \"id\", got " + rawId);
    }

    /**
     * Encodes an ordinary document map into a wire {@link WireModels.V1Document}.
     *
     * <p>{@code null} field values are omitted when {@code partial} is {@code false} (upsert)
     * and rejected with {@link KoshaConfigException} when {@code partial} is {@code true} (update).
     */
    public static WireModels.V1Document encodeDocument(
            Map<String, ?> doc,
            @Nullable Map<String, FieldType> types,
            boolean partial) {
        String id = documentId(doc);
        Map<String, FieldType> effectiveTypes = types == null ? Map.of() : types;

        List<String> names = new ArrayList<>(doc.keySet().size());
        for (Object k : doc.keySet()) {
            if (!(k instanceof String key) || key.isEmpty()) {
                throw new KoshaConfigException("field names must be non-empty strings");
            }
            if (!"id".equals(key)) {
                names.add(key);
            }
        }
        Collections.sort(names);

        List<WireModels.V1Field> fields = new ArrayList<>(names.size() + 1);
        for (String name : names) {
            Object val = doc.get(name);
            if (val == null) {
                if (partial) {
                    throw new KoshaConfigException(
                            "document \"" + id + "\": update cannot remove field \"" + name
                                    + "\"; upsert the whole document instead");
                }
                continue;
            }
            fields.add(encodeValue(name, val, effectiveTypes.get(name)));
        }

        // Promote id as a Keyword field so filters, delete(ids), and get can select it.
        fields.add(new WireModels.V1Field()
                .withName("id")
                .withFieldType(FieldType.KEYWORD.wireName())
                .withValue(id));

        return new WireModels.V1Document()
                .withId(id)
                .withFields(fields);
    }

    /**
     * Maps a single ordinary value to a wire {@link WireModels.V1Field}.
     */
    public static WireModels.V1Field encodeValue(
            String name,
            @Nullable Object value,
            @Nullable FieldType declared) {
        if (name == null || name.isEmpty()) {
            throw new KoshaConfigException("field names must be non-empty strings");
        }
        if (value == null) {
            throw new KoshaConfigException("field \"" + name + "\": null value cannot be encoded");
        }
        if (declared != null) {
            String encoded = encodeDeclared(name, value, declared);
            return new WireModels.V1Field()
                    .withName(name)
                    .withFieldType(declared.wireName())
                    .withValue(encoded);
        }
        return encodeInferred(name, value);
    }

    private static WireModels.V1Field encodeInferred(String name, Object v) {
        if (v instanceof Boolean b) {
            return field(name, FieldType.BOOLEAN, b.toString());
        }
        if (v instanceof Number n) {
            return field(name, FieldType.FLOAT, formatNumber(name, n));
        }
        if (v instanceof String s) {
            return field(name, FieldType.TEXT, s);
        }
        String isoDate = formatTemporal(v);
        if (isoDate != null) {
            return field(name, FieldType.DATE, isoDate);
        }
        if (v instanceof Map<?, ?> map) {
            Object clean = sanitizeJsonValue(name, map);
            return field(name, FieldType.KEYWORD, toCompactJson(name, clean));
        }
        if (isListOrArray(v)) {
            List<Number> nums = extractNumbers(name, v);
            if (nums != null && nums.size() >= MIN_VECTOR_DIM) {
                return field(name, FieldType.VECTOR, vectorText(name, nums));
            }
            Object clean = sanitizeJsonValue(name, v);
            return field(name, FieldType.KEYWORD, toCompactJson(name, clean));
        }
        throw new KoshaConfigException(
                "field \"" + name + "\": unsupported value type " + v.getClass().getName());
    }

    private static String encodeDeclared(String name, Object v, FieldType kind) {
        switch (kind) {
            case TEXT -> {
                if (v instanceof String s) {
                    return s;
                }
            }
            case KEYWORD -> {
                if (v instanceof String s) {
                    return s;
                }
                if (v instanceof Map<?, ?> || isListOrArray(v)) {
                    Object clean = sanitizeJsonValue(name, v);
                    return toCompactJson(name, clean);
                }
            }
            case INTEGER -> {
                if (v instanceof Number n) {
                    String t = integerText(n);
                    if (t != null) {
                        return t;
                    }
                }
            }
            case FLOAT -> {
                if (v instanceof Number n) {
                    return formatNumber(name, n);
                }
            }
            case BOOLEAN -> {
                if (v instanceof Boolean b) {
                    return b.toString();
                }
            }
            case DATE -> {
                if (v instanceof String s && !s.isEmpty()) {
                    return s;
                }
                String iso = formatTemporal(v);
                if (iso != null) {
                    return iso;
                }
            }
            case VECTOR -> {
                if (isListOrArray(v)) {
                    List<Number> nums = extractNumbers(name, v);
                    if (nums != null) {
                        return vectorText(name, nums);
                    }
                    // Multi-vector (2D numeric array) support.
                    List<Object> outer = toList(v);
                    if (!outer.isEmpty()) {
                        List<String> parts = new ArrayList<>(outer.size());
                        boolean allNumericLists = true;
                        for (Object item : outer) {
                            List<Number> inner = isListOrArray(item) ? extractNumbers(name, item) : null;
                            if (inner == null) {
                                allNumericLists = false;
                                break;
                            }
                            parts.add(vectorText(name, inner));
                        }
                        if (allNumericLists) {
                            return "[" + String.join(",", parts) + "]";
                        }
                    }
                }
            }
            case GEO_POINT -> {
                if (v instanceof String s && !s.isEmpty()) {
                    return s;
                }
                if (v instanceof Map<?, ?> map) {
                    Object lat = map.get("lat");
                    Object lon = map.get("lon");
                    if (lat instanceof Number latNum && lon instanceof Number lonNum) {
                        formatNumber(name, latNum);
                        formatNumber(name, lonNum);
                        Map<String, Object> clean = new LinkedHashMap<>();
                        clean.put("lat", normalizeJsonNumber(name, latNum));
                        clean.put("lon", normalizeJsonNumber(name, lonNum));
                        return toCompactJson(name, clean);
                    }
                }
                if (isListOrArray(v)) {
                    List<Number> nums = extractNumbers(name, v);
                    if (nums != null && nums.size() == 2) {
                        return vectorText(name, nums);
                    }
                }
            }
        }
        throw new KoshaConfigException(
                "field \"" + name + "\" is declared " + kind.wireName() + " but the value is " + v);
    }

    private static WireModels.V1Field field(String name, FieldType type, String value) {
        return new WireModels.V1Field()
                .withName(name)
                .withFieldType(type.wireName())
                .withValue(value);
    }

    /** Formats Java temporal types to ISO-8601 strings; returns {@code null} for non-temporal objects. */
    static @Nullable String formatTemporal(@Nullable Object v) {
        if (v instanceof Instant instant) {
            return instant.toString();
        }
        if (v instanceof LocalDate localDate) {
            return localDate.toString();
        }
        if (v instanceof OffsetDateTime odt) {
            return odt.format(DateTimeFormatter.ISO_OFFSET_DATE_TIME);
        }
        if (v instanceof ZonedDateTime zdt) {
            return zdt.toOffsetDateTime().format(DateTimeFormatter.ISO_OFFSET_DATE_TIME);
        }
        if (v instanceof Date date) {
            return date.toInstant().toString();
        }
        return null;
    }

    static String formatDouble(String fieldName, double d) {
        if (!Double.isFinite(d)) {
            throw new KoshaConfigException("field \"" + fieldName + "\": " + d + " is not a finite number");
        }
        if (d == 0.0) {
            return "0";
        }
        if (Math.rint(d) == d && Math.abs(d) < 1e21) {
            return BigDecimal.valueOf(d).toBigInteger().toString();
        }
        return Double.toString(d);
    }

    static String formatNumber(String fieldName, Number n) {
        if (n instanceof Byte || n instanceof Short || n instanceof Integer || n instanceof Long || n instanceof BigInteger) {
            return n.toString();
        }
        if (n instanceof BigDecimal bd) {
            BigDecimal stripped = bd.stripTrailingZeros();
            if (stripped.compareTo(BigDecimal.ZERO) == 0) {
                return "0";
            }
            if (stripped.scale() <= 0 && stripped.abs().compareTo(BigDecimal.valueOf(1e21)) < 0) {
                return stripped.toBigInteger().toString();
            }
            return stripped.toPlainString();
        }
        if (n instanceof Float f) {
            if (!Float.isFinite(f)) {
                throw new KoshaConfigException("field \"" + fieldName + "\": " + f + " is not a finite number");
            }
            return formatDouble(fieldName, f.doubleValue());
        }
        return formatDouble(fieldName, n.doubleValue());
    }

    private static @Nullable String integerText(Number n) {
        if (n instanceof Byte || n instanceof Short || n instanceof Integer || n instanceof Long || n instanceof BigInteger) {
            return n.toString();
        }
        if (n instanceof BigDecimal bd) {
            BigDecimal stripped = bd.stripTrailingZeros();
            if (stripped.compareTo(BigDecimal.ZERO) == 0) {
                return "0";
            }
            if (stripped.scale() <= 0 && stripped.abs().compareTo(BigDecimal.valueOf(1e21)) < 0) {
                return stripped.toBigInteger().toString();
            }
            return null;
        }
        double d = n.doubleValue();
        if (Double.isFinite(d) && Math.rint(d) == d && Math.abs(d) < 1e21) {
            return d == 0.0 ? "0" : BigDecimal.valueOf(d).toBigInteger().toString();
        }
        return null;
    }

    private static boolean isListOrArray(@Nullable Object v) {
        return v instanceof Collection<?> || (v != null && v.getClass().isArray());
    }

    private static List<Object> toList(Object v) {
        if (v instanceof Collection<?> col) {
            return new ArrayList<>(col);
        }
        int len = Array.getLength(v);
        List<Object> out = new ArrayList<>(len);
        for (int i = 0; i < len; i++) {
            out.add(Array.get(v, i));
        }
        return out;
    }

    /**
     * Returns all elements as a non-empty list of finite numbers, or {@code null} if
     * the collection/array is empty or contains non-numeric elements. Rejects NaN/Infinity.
     */
    private static @Nullable List<Number> extractNumbers(String fieldName, Object v) {
        List<Object> items = toList(v);
        if (items.isEmpty()) {
            return null;
        }
        List<Number> nums = new ArrayList<>(items.size());
        for (Object item : items) {
            if (item instanceof Number n) {
                // Validate finiteness eagerly.
                if (n instanceof Double d && !Double.isFinite(d)) {
                    throw new KoshaConfigException("field \"" + fieldName + "\": " + d + " is not a finite number");
                }
                if (n instanceof Float f && !Float.isFinite(f)) {
                    throw new KoshaConfigException("field \"" + fieldName + "\": " + f + " is not a finite number");
                }
                nums.add(n);
            } else {
                return null;
            }
        }
        return nums;
    }

    private static String vectorText(String fieldName, List<Number> nums) {
        StringBuilder sb = new StringBuilder();
        sb.append('[');
        for (int i = 0; i < nums.size(); i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append(formatNumber(fieldName, nums.get(i)));
        }
        sb.append(']');
        return sb.toString();
    }

    private static Object normalizeJsonNumber(String fieldName, Number n) {
        if (n instanceof Byte || n instanceof Short || n instanceof Integer || n instanceof Long || n instanceof BigInteger) {
            return n;
        }
        if (n instanceof BigDecimal) {
            return n;
        }
        double d = n.doubleValue();
        if (!Double.isFinite(d)) {
            throw new KoshaConfigException("field \"" + fieldName + "\": " + d + " is not a finite number");
        }
        if (d == 0.0) {
            return 0L;
        }
        if (Math.rint(d) == d && Math.abs(d) <= MAX_EXACT_DOUBLE_INT) {
            return (long) d;
        }
        return d;
    }

    private static @Nullable Object sanitizeJsonValue(String fieldName, @Nullable Object v) {
        if (v == null || v instanceof String || v instanceof Boolean) {
            return v;
        }
        if (v instanceof Number n) {
            return normalizeJsonNumber(fieldName, n);
        }
        String iso = formatTemporal(v);
        if (iso != null) {
            return iso;
        }
        if (v instanceof Map<?, ?> map) {
            Map<String, Object> out = new LinkedHashMap<>(map.size());
            for (Map.Entry<?, ?> e : map.entrySet()) {
                if (!(e.getKey() instanceof String k)) {
                    throw new KoshaConfigException("field \"" + fieldName + "\": nested map keys must be strings");
                }
                out.put(k, sanitizeJsonValue(fieldName, e.getValue()));
            }
            return out;
        }
        if (isListOrArray(v)) {
            List<Object> items = toList(v);
            List<Object> out = new ArrayList<>(items.size());
            for (Object item : items) {
                out.add(sanitizeJsonValue(fieldName, item));
            }
            return out;
        }
        throw new KoshaConfigException(
                "field \"" + fieldName + "\": unsupported nested value type " + v.getClass().getName());
    }

    private static String toCompactJson(String fieldName, Object value) {
        try {
            return Json.MAPPER.writeValueAsString(value);
        } catch (JsonProcessingException e) {
            throw new KoshaConfigException("field \"" + fieldName + "\": " + e.getMessage(), e);
        }
    }

    /**
     * Maps a wire field value string back to an ordinary Java value.
     */
    public static Object decodeValue(String value, @Nullable String fieldType) {
        if (fieldType == null) {
            return value;
        }
        return switch (fieldType) {
            case WireModels.V1_FIELD_FIELD_TYPE_INTEGER, WireModels.V1_FIELD_FIELD_TYPE_FLOAT -> {
                String trimmed = value.trim();
                if (!trimmed.isEmpty()) {
                    try {
                        yield Long.parseLong(trimmed);
                    } catch (NumberFormatException ignored) {
                        // Fall through to double parsing.
                    }
                    try {
                        double d = Double.parseDouble(trimmed);
                        if (Double.isFinite(d)) {
                            if (Math.rint(d) == d && Math.abs(d) <= MAX_EXACT_DOUBLE_INT) {
                                yield (long) d;
                            }
                            yield d;
                        }
                    } catch (NumberFormatException ignored) {
                        // Return raw string below.
                    }
                }
                yield value;
            }
            case WireModels.V1_FIELD_FIELD_TYPE_BOOLEAN -> "true".equals(value);
            case WireModels.V1_FIELD_FIELD_TYPE_VECTOR,
                    WireModels.V1_FIELD_FIELD_TYPE_KEYWORD,
                    WireModels.V1_FIELD_FIELD_TYPE_GEO_POINT -> {
                String trimmed = value.trim();
                if (trimmed.startsWith("[") || trimmed.startsWith("{")) {
                    try {
                        Object parsed = Json.MAPPER.readValue(trimmed, Object.class);
                        if (parsed != null) {
                            yield parsed;
                        }
                    } catch (IOException ignored) {
                        // Invalid JSON stays a plain string.
                    }
                }
                yield value;
            }
            default -> value;
        };
    }

    /**
     * Maps wire fields back to an ordinary mutable {@link Map} carrying {@code "id"}.
     */
    public static Map<String, Object> decodeFields(
            String docId,
            @Nullable List<WireModels.V1Field> fields) {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("id", docId);
        if (fields != null) {
            for (WireModels.V1Field f : fields) {
                if (f == null || f.name == null || f.name.isEmpty() || "id".equals(f.name)) {
                    continue;
                }
                String raw = f.value == null ? "" : f.value;
                out.put(f.name, decodeValue(raw, f.fieldType));
            }
        }
        return out;
    }

    /**
     * Normalizes a wire {@link WireModels.V1ScoredDocument} into a {@link SearchHit}.
     */
    public static SearchHit decodeHit(WireModels.V1ScoredDocument wireHit) {
        String id = wireHit.docId == null ? "" : wireHit.docId;
        Map<String, Object> doc = decodeFields(id, wireHit.fields);
        Map<String, List<String>> highlight = convertHighlight(wireHit.highlight);
        Map<String, Object> rankDetails = wireHit.rankDetails == null
                ? null
                : Json.MAPPER.convertValue(wireHit.rankDetails, MAP_TYPE);
        return new SearchHit(
                id,
                wireHit.score,
                doc,
                highlight,
                rankDetails,
                wireHit.fusedScore,
                wireHit.rerankScore,
                wireHit.sort);
    }

    /**
     * Normalizes a raw {@code /v1} search response JSON payload into a {@link SearchResult}.
     * Unknown future response fields are ignored cleanly while all diagnostics are preserved.
     */
    public static SearchResult decodeSearch(byte[] raw) {
        JsonNode root;
        try {
            root = Json.MAPPER.readTree(raw);
        } catch (IOException e) {
            throw new KoshaConfigException("decoding search response: " + e.getMessage(), e);
        }
        if (root == null || !root.isObject()) {
            throw new KoshaConfigException("decoding search response: expected JSON object");
        }

        List<SearchHit> hits = new ArrayList<>();
        JsonNode resultsNode = root.get("results");
        if (resultsNode != null && resultsNode.isArray()) {
            for (JsonNode hitNode : resultsNode) {
                if (hitNode != null && hitNode.isObject()) {
                    hits.add(decodeHitNode(hitNode));
                }
            }
        }

        JsonNode totalNode = root.get("total_hits");
        long total = (totalNode != null && totalNode.isNumber()) ? totalNode.asLong() : hits.size();

        JsonNode relNode = root.get("total_hits_relation");
        String relation = (relNode != null && relNode.isTextual()) ? relNode.asText() : "";
        boolean totalExact = !"gte".equals(relation);

        Map<String, Object> aggregations = null;
        JsonNode aggNode = root.get("aggregations");
        if (aggNode != null && aggNode.isObject()) {
            aggregations = Json.MAPPER.convertValue(aggNode, MAP_TYPE);
        }

        SearchDiagnostics diagnostics = new SearchDiagnostics(
                textOrNull(root.get("consistency_fallback")),
                longOrNull(root.get("exhaustive_search_count")),
                longOrNull(root.get("knn_degraded_segments")),
                longOrNull(root.get("knn_filtered_candidates")),
                textOrNull(root.get("knn_mode")),
                boolOrNull(root.get("prefix_expansions_truncated")),
                boolOrNull(root.get("rerank_degraded")),
                textOrNull(root.get("rerank_degraded_reason")),
                mapOrNull(root.get("timings")));

        return new SearchResult(hits, total, totalExact, aggregations, diagnostics);
    }

    private static SearchHit decodeHitNode(JsonNode hitNode) {
        String id = textOrNull(hitNode.get("doc_id"));
        if (id == null) {
            id = "";
        }
        Double score = doubleOrNull(hitNode.get("score"));
        List<WireModels.V1Field> wireFields = new ArrayList<>();
        JsonNode fieldsNode = hitNode.get("fields");
        if (fieldsNode != null && fieldsNode.isArray()) {
            for (JsonNode fn : fieldsNode) {
                if (fn != null && fn.isObject()) {
                    wireFields.add(new WireModels.V1Field()
                            .withName(textOrNull(fn.get("name")))
                            .withFieldType(textOrNull(fn.get("field_type")))
                            .withValue(textOrNull(fn.get("value"))));
                }
            }
        }
        Map<String, Object> document = decodeFields(id, wireFields);

        Map<String, List<String>> highlight = null;
        JsonNode hlNode = hitNode.get("highlight");
        if (hlNode != null && hlNode.isObject()) {
            Map<String, Object> rawMap = Json.MAPPER.convertValue(hlNode, MAP_TYPE);
            highlight = convertHighlight(rawMap);
        }

        Map<String, Object> rankDetails = mapOrNull(hitNode.get("rank_details"));
        Double fusedScore = doubleOrNull(hitNode.get("fused_score"));
        Double rerankScore = doubleOrNull(hitNode.get("rerank_score"));

        List<Object> sort = null;
        JsonNode sortNode = hitNode.get("sort");
        if (sortNode != null && sortNode.isArray()) {
            sort = Json.MAPPER.convertValue(sortNode, LIST_TYPE);
        }

        return new SearchHit(id, score, document, highlight, rankDetails, fusedScore, rerankScore, sort);
    }

    private static @Nullable Map<String, List<String>> convertHighlight(@Nullable Map<String, Object> raw) {
        if (raw == null) {
            return null;
        }
        Map<String, List<String>> out = new LinkedHashMap<>(raw.size());
        for (Map.Entry<String, Object> entry : raw.entrySet()) {
            Object val = entry.getValue();
            if (val instanceof List<?> list) {
                List<String> snippets = new ArrayList<>(list.size());
                for (Object item : list) {
                    if (item != null) {
                        snippets.add(item.toString());
                    }
                }
                out.put(entry.getKey(), Collections.unmodifiableList(snippets));
            }
        }
        return out;
    }

    private static @Nullable String textOrNull(@Nullable JsonNode n) {
        return (n != null && n.isTextual()) ? n.asText() : null;
    }

    private static @Nullable Long longOrNull(@Nullable JsonNode n) {
        return (n != null && n.isNumber()) ? n.asLong() : null;
    }

    private static @Nullable Double doubleOrNull(@Nullable JsonNode n) {
        return (n != null && n.isNumber()) ? n.asDouble() : null;
    }

    private static @Nullable Boolean boolOrNull(@Nullable JsonNode n) {
        return (n != null && n.isBoolean()) ? n.asBoolean() : null;
    }

    private static @Nullable Map<String, Object> mapOrNull(@Nullable JsonNode n) {
        return (n != null && n.isObject()) ? Json.MAPPER.convertValue(n, MAP_TYPE) : null;
    }
}
