package org.mifos.phee.operator.util;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.math.BigDecimal;
import org.junit.jupiter.api.Test;
import org.mifos.phee.operator.entity.batch.Transaction;

/** PHEE-521: Long.parseLong threw on a decimal batch amount and rolled back the record. */
class BatchFormatToTransferMapperAmountTest {

    private static Transaction row(String amount) {
        Transaction t = new Transaction();
        t.setRequestId("r1");
        t.setAmount(amount);
        return t;
    }

    @Test
    void aDecimalAmountIsKeptAsWritten() {
        assertEquals(new BigDecimal("10.50"), BatchFormatToTransferMapper.mapToTransferEntity(row("10.50")).getAmount());
        assertEquals(new BigDecimal("15"), BatchFormatToTransferMapper.mapToTransferEntity(row(" 15 ")).getAmount());
    }

    @Test
    void noAmountIsNoAmount() {
        assertNull(BatchFormatToTransferMapper.mapToTransferEntity(row(null)).getAmount());
        assertNull(BatchFormatToTransferMapper.mapToTransferEntity(row("")).getAmount());
    }

    @Test
    void anAmountThatIsNotANumberNamesTheRow() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> BatchFormatToTransferMapper.mapToTransferEntity(row("ten")));
        assertEquals("Batch row r1 has an amount that isn't a number: ten", e.getMessage());
    }
}
