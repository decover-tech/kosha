package com.decoverai.kosha;

import com.decoverai.kosha.generated.WireModels;
import java.util.Locale;
import org.jspecify.annotations.Nullable;

/**
 * Strongly-typed Kosha field types for ordinary-document type overrides.
 */
public enum FieldType {
    TEXT(WireModels.V1_FIELD_FIELD_TYPE_TEXT),
    KEYWORD(WireModels.V1_FIELD_FIELD_TYPE_KEYWORD),
    INTEGER(WireModels.V1_FIELD_FIELD_TYPE_INTEGER),
    FLOAT(WireModels.V1_FIELD_FIELD_TYPE_FLOAT),
    DATE(WireModels.V1_FIELD_FIELD_TYPE_DATE),
    BOOLEAN(WireModels.V1_FIELD_FIELD_TYPE_BOOLEAN),
    VECTOR(WireModels.V1_FIELD_FIELD_TYPE_VECTOR),
    GEO_POINT(WireModels.V1_FIELD_FIELD_TYPE_GEO_POINT);

    private final String wireName;

    FieldType(String wireName) {
        this.wireName = wireName;
    }

    /** Returns the wire PascalCase name ({@code "Text"}, {@code "Keyword"}, ...). */
    public String wireName() {
        return wireName;
    }

    /**
     * Parses lowercase/hyphenated ({@code "geo_point"}, {@code "geo-point"}) or wire
     * PascalCase ({@code "GeoPoint"}) field type names. Returns {@code null} if unknown.
     */
    public static @Nullable FieldType parse(@Nullable String s) {
        if (s == null || s.isEmpty()) {
            return null;
        }
        String norm = s.toLowerCase(Locale.ROOT).replace('-', '_');
        return switch (norm) {
            case "text" -> TEXT;
            case "keyword" -> KEYWORD;
            case "integer" -> INTEGER;
            case "float" -> FLOAT;
            case "date" -> DATE;
            case "boolean" -> BOOLEAN;
            case "vector" -> VECTOR;
            case "geo_point", "geopoint" -> GEO_POINT;
            default -> null;
        };
    }

    @Override
    public String toString() {
        return wireName;
    }
}
