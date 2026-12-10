package com.decoverai.kosha;

import java.util.List;

/**
 * Summary of a bulk upsert or bulk index run.
 */
public final class BulkResult {
    private final long indexed;
    private final int batches;
    private final List<BulkFailure> failures;

    public BulkResult(long indexed, int batches, List<BulkFailure> failures) {
        this.indexed = indexed;
        this.batches = batches;
        this.failures = List.copyOf(failures);
    }

    public long indexed() {
        return indexed;
    }

    public int batches() {
        return batches;
    }

    public List<BulkFailure> failures() {
        return failures;
    }
}
