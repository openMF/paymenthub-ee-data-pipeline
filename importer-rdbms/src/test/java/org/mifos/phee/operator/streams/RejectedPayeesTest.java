package org.mifos.phee.operator.streams;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.util.Date;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.mifos.phee.operator.entity.transfer.Transfer;
import org.mifos.phee.operator.entity.transfer.TransferStatus;

/** Payees bulk-processor's account lookup left out become failed transfers of the batch (PHEE-542). */
class RejectedPayeesTest {

    private static final String JSON = "[{\"instructionID\":\"r2\",\"payeeFunctionalID\":\"0423999999\",\"status\":\"RJCT\","
            + "\"reasonCode\":\"AC03\",\"failureReason\":\"The payee is not registered in the account mapper\",\"amount\":\"16\","
            + "\"currency\":\"USD\"}]";

    @Test
    void eachRejectedPayeeIsAFailedTransferOfTheBatch() {
        List<Transfer> transfers = InflightBatchManager.rejectedPayeeTransfers(JSON, "batch-1", 42L, new Date(0));

        assertEquals(1, transfers.size());
        Transfer t = transfers.get(0);
        assertEquals("r2", t.getTransactionId());
        assertEquals("batch-1", t.getBatchId());
        assertEquals(TransferStatus.FAILED, t.getStatus());
        assertEquals("0423999999", t.getPayeePartyId());
        assertEquals(new BigDecimal("16"), t.getAmount());
        assertEquals("USD", t.getCurrency());
        assertEquals("RJCT AC03: The payee is not registered in the account mapper", t.getErrorInformation());
        assertEquals(42L, t.getWorkflowInstanceKey());
    }

    @Test
    void aValueThatIsntAListOfThemRecordsNothing() {
        assertTrue(InflightBatchManager.rejectedPayeeTransfers("not json", "b", 1L, new Date()).isEmpty());
        assertTrue(InflightBatchManager.rejectedPayeeTransfers("{}", "b", 1L, new Date()).isEmpty());
        assertTrue(InflightBatchManager.rejectedPayeeTransfers("[{\"payeeFunctionalID\":\"x\"}]", "b", 1L, new Date()).isEmpty());
    }
}
