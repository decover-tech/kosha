package com.decoverai.kosha;

import java.util.Objects;
import org.jspecify.annotations.Nullable;

/**
 * Result of {@link Namespace#count}.
 */
public final class CountResult {
    private final long count;
    private final boolean exact;
    private final SearchDiagnostics diagnostics;

    public CountResult(long count, boolean exact, SearchDiagnostics diagnostics) {
        this.count = count;
        this.exact = exact;
        this.diagnostics = diagnostics;
    }

    public long count() {
        return count;
    }

    /** {@code false} when {@link #count()} is a lower bound. */
    public boolean exact() {
        return exact;
    }

    public SearchDiagnostics diagnostics() {
        return diagnostics;
    }

    @Override
    public boolean equals(@Nullable Object o) {
        if (this == o) return true;
        if (!(o instanceof CountResult that)) return false;
        return count == that.count
                && exact == that.exact
                && Objects.equals(diagnostics, that.diagnostics);
    }

    @Override
    public int hashCode() {
        return Objects.hash(count, exact, diagnostics);
    }
}
