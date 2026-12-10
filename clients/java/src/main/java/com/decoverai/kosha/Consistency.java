package com.decoverai.kosha;

import com.decoverai.kosha.generated.WireModels;

/**
 * Read-your-writes consistency mode for Kosha search and read operations.
 */
public enum Consistency {
    STRONG(WireModels.KOSHA_SERVICE_SEARCH_BODY_CONSISTENCY_STRONG),
    EVENTUAL(WireModels.KOSHA_SERVICE_SEARCH_BODY_CONSISTENCY_EVENTUAL);

    private final String wireValue;

    Consistency(String wireValue) {
        this.wireValue = wireValue;
    }

    public String wireValue() {
        return wireValue;
    }

    @Override
    public String toString() {
        return wireValue;
    }
}
