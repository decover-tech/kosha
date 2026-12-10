package com.decoverai.kosha;

import org.jspecify.annotations.Nullable;

/**
 * Range bounds for {@link F#range(String, Bounds)}. Any omitted side is unbounded.
 */
public final class Bounds {
    private @Nullable String gt;
    private @Nullable String gte;
    private @Nullable String lt;
    private @Nullable String lte;

    private Bounds() {}

    public static Bounds of() {
        return new Bounds();
    }

    public static Bounds builder() {
        return new Bounds();
    }

    public Bounds gt(Object value) {
        this.gt = F.toFilterString(value);
        return this;
    }

    public Bounds gte(Object value) {
        this.gte = F.toFilterString(value);
        return this;
    }

    public Bounds lt(Object value) {
        this.lt = F.toFilterString(value);
        return this;
    }

    public Bounds lte(Object value) {
        this.lte = F.toFilterString(value);
        return this;
    }

    public @Nullable String gt() {
        return gt;
    }

    public @Nullable String gte() {
        return gte;
    }

    public @Nullable String lt() {
        return lt;
    }

    public @Nullable String lte() {
        return lte;
    }
}
