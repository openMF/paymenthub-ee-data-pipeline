package org.mifos.phee.operator.streams;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.time.Duration;
import java.util.Date;
import org.junit.jupiter.api.Test;
import org.mifos.phee.operator.config.properties.InflightBatchProperties;
import org.mifos.phee.operator.entity.transfer.Transfer;
import org.mifos.phee.operator.entity.transfer.TransferStatus;

/** PHEE-523: the parent batch's pass copied empty fields over the ones the sub-batch's pass had set. */
class UpdateTransferTest {

    private final InflightBatchManager manager = new InflightBatchManager(new InflightBatchProperties(Duration.ofMinutes(10), 100L));

    @Test
    void anEmptyFieldDoesNotClearASetOne() {
        Transfer stored = new Transfer();
        stored.setPayeeDfspId("bluebank");
        stored.setClientCorrelationId("first");
        Transfer fromParentFile = new Transfer();
        fromParentFile.setStatus(TransferStatus.COMPLETED);
        fromParentFile.setCompletedAt(new Date(5000L));
        fromParentFile.setClientCorrelationId("second");

        Transfer merged = manager.updateTransfer(stored, fromParentFile);

        assertEquals("bluebank", merged.getPayeeDfspId());
        assertEquals(TransferStatus.COMPLETED, merged.getStatus());
        assertEquals(new Date(5000L), merged.getCompletedAt());
        assertEquals("first", merged.getClientCorrelationId());
    }

    @Test
    void aSetFieldStillReplacesTheStoredOne() {
        Transfer stored = new Transfer();
        stored.setPayeeDfspId("bluebank");
        Transfer update = new Transfer();
        update.setPayeeDfspId("redbank");

        assertEquals("redbank", manager.updateTransfer(stored, update).getPayeeDfspId());
    }

    @Test
    void aTransferThatIsNoLongerFailedLosesTheOldReason() {
        Transfer stored = new Transfer();
        stored.setStatus(TransferStatus.FAILED);
        stored.setErrorInformation(InflightBatchManager.NOT_IN_FINAL_FILE);
        Transfer update = new Transfer();
        update.setStatus(TransferStatus.COMPLETED);

        Transfer merged = manager.updateTransfer(stored, update);

        assertEquals(TransferStatus.COMPLETED, merged.getStatus());
        assertEquals(null, merged.getErrorInformation());
    }
}
