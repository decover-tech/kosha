package com.decoverai.kosha;

import com.decoverai.kosha.generated.WireModels;

/**
 * How the terms of a lexical search query combine.
 */
public enum QueryOperator {
    AND(WireModels.KOSHA_SERVICE_SEARCH_BODY_OPERATOR_AND),
    OR(WireModels.KOSHA_SERVICE_SEARCH_BODY_OPERATOR_OR);

    private final String wireValue;

    QueryOperator(String wireValue) {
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
