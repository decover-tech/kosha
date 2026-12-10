package com.decoverai.kosha;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import org.jspecify.annotations.Nullable;

/**
 * Configuration for an immutable {@link Namespace} handle: declared field type
 * overrides and optional default read consistency.
 */
public final class NamespaceOptions {
    private static final NamespaceOptions EMPTY = builder().build();

    private final Map<String, String> types;
    private final @Nullable Consistency consistency;

    private NamespaceOptions(Builder builder) {
        this.types = Collections.unmodifiableMap(new LinkedHashMap<>(builder.types));
        this.consistency = builder.consistency;
    }

    public static NamespaceOptions defaults() {
        return EMPTY;
    }

    public static Builder builder() {
        return new Builder();
    }

    public Map<String, String> types() {
        return types;
    }

    public @Nullable Consistency consistency() {
        return consistency;
    }

    NamespaceOptions merge(NamespaceOptions override) {
        Builder b = builder().types(this.types).types(override.types);
        Consistency c = override.consistency != null ? override.consistency : this.consistency;
        if (c != null) {
            b.consistency(c);
        }
        return b.build();
    }

    public static final class Builder {
        private final Map<String, String> types = new LinkedHashMap<>();
        private @Nullable Consistency consistency;

        private Builder() {}

        public Builder type(String field, String typeName) {
            this.types.put(field, typeName);
            return this;
        }

        public Builder type(String field, FieldType fieldType) {
            this.types.put(field, fieldType.wireName());
            return this;
        }

        public Builder types(Map<String, String> types) {
            if (types != null) {
                this.types.putAll(types);
            }
            return this;
        }

        public Builder consistency(Consistency consistency) {
            this.consistency = consistency;
            return this;
        }

        public NamespaceOptions build() {
            return new NamespaceOptions(this);
        }
    }
}
