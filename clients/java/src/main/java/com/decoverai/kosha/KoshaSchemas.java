package com.decoverai.kosha;

import com.decoverai.kosha.generated.WireModels;
import java.util.List;
import java.util.Map;

/**
 * Schema presets for common Kosha workloads ({@code clients/SDK.md}).
 */
public final class KoshaSchemas {
    private KoshaSchemas() {}

    /**
     * Namespace schema preset for natural-language questions and agent memory:
     * {@code default_analyzer: ["standard", "stop", "stem"]} and {@code default_operator: "or"}.
     */
    public static WireModels.V1NamespaceSchema naturalLanguage() {
        return new WireModels.V1NamespaceSchema()
                .withDefaultAnalyzer(List.of("standard", "stop", "stem"))
                .withDefaultOperator(WireModels.V1_NAMESPACE_SCHEMA_DEFAULT_OPERATOR_OR);
    }

    /**
     * Natural-language schema preset merged with explicit field definitions.
     */
    public static WireModels.V1NamespaceSchema naturalLanguage(Map<String, WireModels.V1FieldSchema> fields) {
        return naturalLanguage().withFields(fields);
    }
}
