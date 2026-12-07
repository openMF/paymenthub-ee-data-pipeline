package org.mifos.phee.operator.streams;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

/** PHEE-512: a failed batch was stored with the end event only, not why it failed. */
class FailedBatchNoteTest {

    @Test
    void theNoteSaysWhyWhenTheFlowDoes() {
        assertEquals("Failed Batch Request: Event_BatchFailed (BATCH_ACCOUNT_LOOKUP_FAILED: account-mapper did not answer)",
                RecordParser.failedNote("Event_BatchFailed", "BATCH_ACCOUNT_LOOKUP_FAILED", "account-mapper did not answer"));
        assertEquals("Failed Batch Request: Event_BatchFailed (BATCH_ACCOUNT_LOOKUP_FAILED)",
                RecordParser.failedNote("Event_BatchFailed", "BATCH_ACCOUNT_LOOKUP_FAILED", null));
        assertEquals("Failed Batch Request: Event_BatchFailed", RecordParser.failedNote("Event_BatchFailed", null, "ignored without a code"));
    }

    @Test
    void theNoteFitsTheColumnAndKeepsThePrefixTheBffMatches() {
        String note = RecordParser.failedNote("Event_BatchFailed", "X", "d".repeat(400));
        assertEquals(RecordParser.NOTE_LENGTH, note.length());
        assertTrue(note.startsWith(RecordParser.FAILED_BATCH_NOTE + ": "));
    }
}
