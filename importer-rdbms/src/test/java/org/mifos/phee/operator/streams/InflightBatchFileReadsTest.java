package org.mifos.phee.operator.streams;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.lang.reflect.Field;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.mifos.phee.operator.config.properties.ApplicationProperties;
import org.mifos.phee.operator.config.properties.InflightBatchProperties;
import org.mifos.phee.operator.entity.batch.Batch;
import org.mifos.phee.operator.entity.batch.Transaction;
import org.mifos.phee.operator.file.CsvFileService;
import org.mifos.phee.operator.file.FileTransferService;

/**
 * PHEE-520: every element completion of a batch workflow downloaded the batch file and re-saved its
 * transfers, about 40 times per batch on Gazelle. It's read when its name is first known and when the process ends.
 */
class InflightBatchFileReadsTest {

    /** Counts downloads; can fail the next one. */
    static final class CountingFiles implements FileTransferService {
        int downloads;
        boolean failNext;

        @Override
        public String downloadFile(String fileName, String bucketName) {
            downloads++;
            if (failNext) {
                failNext = false;
                return null;
            }
            return "/tmp/batch.csv";
        }
    }

    /** No transactions: the test is about how often the file is read, not about the transfers. */
    static final class EmptyCsv extends CsvFileService {
        @Override
        public List<Transaction> getTransactionList(String filename) {
            return List.of();
        }
    }

    private final CountingFiles files = new CountingFiles();
    private final InflightBatchManager manager = new InflightBatchManager(new InflightBatchProperties(Duration.ofMinutes(10), 100L));

    InflightBatchFileReadsTest() throws Exception {
        set("fileTransferService", files);
        set("csvFileService", new EmptyCsv());
        set("applicationProperties", new ApplicationProperties("paymenthub-ee"));
    }

    private void set(String name, Object value) throws Exception {
        Field field = InflightBatchManager.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(manager, value);
    }

    @Test
    void theFileIsReadOnceWhileTheBatchRunsAndOnceWhenItEnds() {
        Batch batch = new Batch(7L);
        manager.storeBatchFileName(7L, "batch.csv");

        for (int element = 0; element < 40; element++) {
            manager.checkWorkerIdAndUpdateTransferData(batch, 7L, 1000L + element, false);
        }
        assertEquals(1, files.downloads);

        manager.checkWorkerIdAndUpdateTransferData(batch, 7L, 2000L, true);
        assertEquals(2, files.downloads);
    }

    @Test
    void untilTheFileNameIsKnownNothingIsRead() {
        Batch batch = new Batch(8L);
        manager.checkWorkerIdAndUpdateTransferData(batch, 8L, 1000L, false);
        assertEquals(0, files.downloads);

        manager.storeBatchFileName(8L, "batch.csv");
        manager.checkWorkerIdAndUpdateTransferData(batch, 8L, 1001L, false);
        manager.checkWorkerIdAndUpdateTransferData(batch, 8L, 1002L, false);
        assertEquals(1, files.downloads);
    }

    @Test
    void aFailedDownloadIsTriedAgainAtTheNextElement() {
        Batch batch = new Batch(9L);
        manager.storeBatchFileName(9L, "batch.csv");
        files.failNext = true;

        manager.checkWorkerIdAndUpdateTransferData(batch, 9L, 1000L, false);
        manager.checkWorkerIdAndUpdateTransferData(batch, 9L, 1001L, false);
        manager.checkWorkerIdAndUpdateTransferData(batch, 9L, 1002L, false);
        assertEquals(2, files.downloads, "the failed read, then one that worked");
    }
}
