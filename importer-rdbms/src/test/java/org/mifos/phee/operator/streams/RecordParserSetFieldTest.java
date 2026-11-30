package org.mifos.phee.operator.streams;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.math.BigDecimal;
import org.mifos.phee.operator.entity.batch.Batch;
import org.junit.jupiter.api.Test;

/**
 * PHEE-432: Zeebe serialises numbers as decimals ("26.0"); setting them on the batches' Long fields failed with a type
 * mismatch. PHEE-530: the amounts are BigDecimal and keep their cents; the counts are still whole numbers.
 */
class RecordParserSetFieldTest {

    @Test
    void wholeDecimalGoesIntoLongField() {
        Batch batch = new Batch();

        RecordParser.setField(batch, "totalTransactions", "4.0");
        RecordParser.setField(batch, "ongoing", "0.0");
        RecordParser.setField(batch, "completed", "4");

        assertEquals(4L, batch.getTotalTransactions());
        assertEquals(0L, batch.getOngoing());
        assertEquals(4L, batch.getCompleted());
    }

    @Test
    void amountsKeepTheirCents() {
        Batch batch = new Batch();

        RecordParser.setField(batch, "totalAmount", "26.75");
        RecordParser.setField(batch, "approvedAmount", "26.0");
        RecordParser.setField(batch, "failedAmount", "0.20");

        assertEquals(0, new BigDecimal("26.75").compareTo(batch.getTotalAmount()));
        assertEquals(0, new BigDecimal("26").compareTo(batch.getApprovedAmount()));
        assertEquals(0, new BigDecimal("0.20").compareTo(batch.getFailedAmount()));
    }

    @Test
    void aFractionalCountIsRejectedNotRounded() {
        Batch batch = new Batch();

        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> RecordParser.setField(batch, "failed", "10.5"));
        assertEquals("field failed holds a whole number, cannot store 10.5", e.getMessage());
    }

    @Test
    void nonNumericFieldsAreUntouched() {
        Batch batch = new Batch();

        RecordParser.setField(batch, "note", "1.5 of 2");

        assertEquals("1.5 of 2", batch.getNote());
    }
}
