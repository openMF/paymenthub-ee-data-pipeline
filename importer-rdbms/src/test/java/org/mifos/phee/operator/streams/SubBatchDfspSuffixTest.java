package org.mifos.phee.operator.streams;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

/** PHEE-526: a size-split sub-batch's number was taken as its payee DFSP. */
class SubBatchDfspSuffixTest {

    @Test
    void aDfspNameIsADfspAndASubBatchNumberIsNot() {
        assertTrue(InflightBatchManager.isDfspSuffix("bluebank"));
        assertTrue(InflightBatchManager.isDfspSuffix("dfsp-2"));
        assertFalse(InflightBatchManager.isDfspSuffix("1"));
        assertFalse(InflightBatchManager.isDfspSuffix("12"));
        assertFalse(InflightBatchManager.isDfspSuffix(""));
    }
}
