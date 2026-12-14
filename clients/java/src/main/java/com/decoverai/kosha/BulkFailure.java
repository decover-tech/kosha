package com.decoverai.kosha;

import java.util.List;

/**
 * One failed batch inside a {@link BulkResult}.
 */
public final class BulkFailure {
    private final int batchIndex;
    private final List<String> ids;
    private final KoshaException error;

    public BulkFailure(int batchIndex, List<String> ids, KoshaException error) {
        this.batchIndex = batchIndex;
        this.ids = List.copyOf(ids);
        this.error = error;
    }

    public int batchIndex() {
        return batchIndex;
    }

    public List<String> ids() {
        return ids;
    }

    public KoshaException error() {
        return error;
    }
}
