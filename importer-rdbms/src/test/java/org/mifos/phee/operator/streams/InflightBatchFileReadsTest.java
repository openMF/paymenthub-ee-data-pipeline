package org.mifos.phee.operator.streams;

import static org.junit.jupiter.api.Assertions.assertEquals;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.lang.reflect.Field;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.mifos.phee.operator.config.properties.ApplicationProperties;
import org.mifos.phee.operator.config.properties.InflightBatchProperties;
import org.mifos.phee.operator.entity.batch.Batch;
import org.mifos.phee.operator.entity.batch.BatchRepository;
import org.mifos.phee.operator.entity.batch.Transaction;
import org.mifos.phee.operator.file.CsvFileService;
import org.mifos.phee.operator.entity.transfer.Transfer;
import org.mifos.phee.operator.entity.transfer.TransferRepository;
import org.mifos.phee.operator.entity.transfer.TransferStatus;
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
        set("transferRepository", repository(new LinkedHashMap<>()));
        set("batchRepository", batches(List.of()));
    }

    /** The batch rows: only the sub-batch lookup and save are used here. */
    private static BatchRepository batches(List<Batch> subBatches) {
        return (BatchRepository) Proxy.newProxyInstance(BatchRepository.class.getClassLoader(), new Class<?>[] {BatchRepository.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "findAllByBatchIdAndSubBatchIdIsNotNull" -> subBatches;
                    case "save" -> args[0];
                    case "toString" -> "BatchRepository stub";
                    default -> null;
                });
    }

    @Test
    void aCurrencyAlreadySetIsKept_andASubBatchsOwnIsntOverwritten() throws Exception {
        RowsCsv csv = new RowsCsv();
        csv.rows = List.of(closedLoop("r1"));
        set("csvFileService", csv);
        Batch subBatch = new Batch(70L);
        subBatch.setBatchId("B-7");
        subBatch.setSubBatchId("S1");
        subBatch.setCurrency("KES");
        set("batchRepository", batches(List.of(subBatch)));
        Batch batch = new Batch(7L);
        batch.setCurrency("EUR");
        manager.storeBatchFileName(7L, "batch.csv");
        manager.storeBatchId(7L, "B-7");

        manager.checkWorkerIdAndUpdateTransferData(batch, 7L, 1000L, false);

        assertEquals("EUR", batch.getCurrency());
        assertEquals("KES", subBatch.getCurrency());
    }

    @Test
    void aBatchWithoutAnIdTouchesNoSubBatch() throws Exception {
        RowsCsv csv = new RowsCsv();
        csv.rows = List.of(closedLoop("r1"));
        set("csvFileService", csv);
        Batch subBatch = new Batch(70L);
        subBatch.setSubBatchId("S1");
        set("batchRepository", batches(List.of(subBatch)));
        Batch batch = new Batch(7L);
        manager.storeBatchFileName(7L, "batch.csv");

        manager.checkWorkerIdAndUpdateTransferData(batch, 7L, 1000L, false);

        assertEquals("USD", batch.getCurrency());
        assertNull(subBatch.getCurrency());
    }

    /** PHEE-529: the batch takes its file's currency, and passes it to a sub-batch that has none yet. */
    @Test
    void theBatchAndItsSubBatchesGetTheFilesCurrency() throws Exception {
        RowsCsv csv = new RowsCsv();
        csv.rows = List.of(closedLoop("r1"), closedLoop("r2"));
        set("csvFileService", csv);
        Batch subBatch = new Batch(70L);
        subBatch.setBatchId("B-7");
        subBatch.setSubBatchId("S1");
        set("batchRepository", batches(List.of(subBatch)));
        Batch batch = new Batch(7L);
        manager.storeBatchFileName(7L, "batch.csv");
        manager.storeBatchId(7L, "B-7");

        manager.checkWorkerIdAndUpdateTransferData(batch, 7L, 1000L, false);

        assertEquals("USD", batch.getCurrency());
        assertEquals("USD", subBatch.getCurrency());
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

    // ── with transfers: what the two passes write ──

    /** The CSV rows a test hands back, changeable between passes (bulk-processor rewrites the file). */
    static final class RowsCsv extends CsvFileService {
        List<Transaction> rows = List.of();

        @Override
        public List<Transaction> getTransactionList(String filename) {
            return rows;
        }
    }

    private static Transaction closedLoop(String requestId) {
        Transaction t = new Transaction();
        t.setRequestId(requestId);
        t.setPaymentMode("closedloop");
        t.setAmount("10");
        t.setCurrency("USD");
        t.setPayeeIdentifierType("MSISDN");
        t.setPayeeIdentifier("0495822412");
        return t;
    }

    /** Saved transfers by transaction ID: a stand-in for the JPA repository. */
    private static TransferRepository repository(Map<String, Transfer> saved) {
        return (TransferRepository) Proxy.newProxyInstance(TransferRepository.class.getClassLoader(), new Class<?>[] {TransferRepository.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "save" -> {
                        Transfer t = (Transfer) args[0];
                        saved.put(t.getTransactionId(), t);
                        yield t;
                    }
                    case "findByTransactionIdAndBatchId" -> Optional.ofNullable(saved.get((String) args[0]));
                    case "findAllByWorkflowInstanceKeyAndCompletedAtIsNull" -> {
                        List<Transfer> open = new ArrayList<>();
                        for (Transfer t : saved.values()) {
                            if (args[0].equals(t.getWorkflowInstanceKey()) && t.getCompletedAt() == null) {
                                open.add(t);
                            }
                        }
                        yield open;
                    }
                    case "toString" -> "TransferRepository stub";
                    default -> throw new UnsupportedOperationException(method.getName());
                });
    }

    @Test
    void transfersAreOpenWhileTheBatchRunsAndCompleteAtItsEnd_andOnesDroppedFromTheFileAreClosed() throws Exception {
        Map<String, Transfer> saved = new LinkedHashMap<>();
        RowsCsv csv = new RowsCsv();
        set("csvFileService", csv);
        set("transferRepository", repository(saved));
        Batch batch = new Batch(7L);
        manager.storeBatchFileName(7L, "batch.csv");
        manager.storeBatchId(7L, "B-7");

        csv.rows = List.of(closedLoop("r1"), closedLoop("r2"));
        manager.checkWorkerIdAndUpdateTransferData(batch, 7L, 1000L, false);
        assertEquals(2, saved.size());
        assertNull(saved.get("r1").getCompletedAt(), "an element's completion isn't the transfer's");

        csv.rows = List.of(closedLoop("r1")); // account lookup dropped r2's payee
        manager.checkWorkerIdAndUpdateTransferData(batch, 7L, 5000L, true);

        assertEquals(new Date(5000L), saved.get("r1").getCompletedAt());
        assertEquals(TransferStatus.FAILED, saved.get("r2").getStatus());
        assertEquals(new Date(5000L), saved.get("r2").getCompletedAt());
        assertEquals(InflightBatchManager.NOT_IN_FINAL_FILE, saved.get("r2").getErrorInformation());
    }

    @Test
    void aBatchThatKeepsGettingRecordsKeepsItsFileNamePastTheExpiryPeriod() {
        AtomicLong nanos = new AtomicLong();
        InflightBatchManager ticking = new InflightBatchManager(new InflightBatchProperties(Duration.ofMinutes(10), 100L), nanos::get, Runnable::run);
        ticking.storeBatchFileName(5L, "batch.csv");
        ticking.storeBatchId(5L, "B-5");
        Batch batch = new Batch(5L);
        try {
            Field f = InflightBatchManager.class.getDeclaredField("fileTransferService");
            f.setAccessible(true);
            f.set(ticking, files);
            f = InflightBatchManager.class.getDeclaredField("csvFileService");
            f.setAccessible(true);
            f.set(ticking, new EmptyCsv());
            f = InflightBatchManager.class.getDeclaredField("applicationProperties");
            f.setAccessible(true);
            f.set(ticking, new ApplicationProperties("paymenthub-ee"));
        } catch (ReflectiveOperationException e) {
            throw new AssertionError(e);
        }

        for (int element = 0; element < 6; element++) { // an hour of elements, 9 minutes apart
            ticking.checkWorkerIdAndUpdateTransferData(batch, 5L, (long) element, false);
            nanos.addAndGet(Duration.ofMinutes(9).toNanos());
        }

        assertEquals("batch.csv", ticking.getBatchFileName(5L));
        assertEquals("B-5", ticking.getBatchId(5L));
        assertNotNull(ticking.getBatchFileName(5L));
    }

    // ── PHEE-522, PHEE-527: after a restart, the file name and batch ID come from the workflow's stored variables ──

    /** Stored variables, by (workflow instance key, name). */
    private static org.mifos.phee.operator.entity.variable.VariableRepository variables(Map<String, String> byKeyAndName) {
        return (org.mifos.phee.operator.entity.variable.VariableRepository) Proxy.newProxyInstance(
                org.mifos.phee.operator.entity.variable.VariableRepository.class.getClassLoader(),
                new Class<?>[] {org.mifos.phee.operator.entity.variable.VariableRepository.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "findFirstByWorkflowInstanceKeyAndNameOrderByTimestampDesc" ->
                            Optional.ofNullable(byKeyAndName.get(args[0] + "/" + args[1]))
                                    .map(v -> new org.mifos.phee.operator.entity.variable.Variable().withWorkflowInstanceKey((Long) args[0])
                                            .withName((String) args[1]).withValue(v));
                    case "hashCode" -> System.identityHashCode(proxy);
                    case "equals" -> proxy == args[0];
                    case "toString" -> "VariableRepository fake";
                    default -> throw new UnsupportedOperationException(method.getName());
                });
    }

    @Test
    void afterARestartTheFileNameAndBatchIdComeFromTheWorkflowsStoredVariables() throws Exception {
        set("variableRepository", variables(Map.of("11/filename", "abc_batch.csv", "11/batchId", "B-11")));
        Batch batch = new Batch(11L); // the cache is empty, as after a restart

        manager.checkWorkerIdAndUpdateTransferData(batch, 11L, 5000L, true);

        assertEquals(1, files.downloads);
        assertEquals("abc_batch.csv", manager.getBatchFileName(11L));
        assertEquals("B-11", manager.getBatchId(11L));
    }

    @Test
    void theBatchRowsRequestFileIsNotUsed_aSiblingWorkflowMayHaveWrittenIt() throws Exception {
        set("variableRepository", variables(Map.of()));
        Batch parent = new Batch(12L);
        parent.setRequestFile("sibling_sub-batch-2.csv"); // written by another workflow sharing the row

        manager.checkWorkerIdAndUpdateTransferData(parent, 12L, 5000L, true);

        assertEquals(0, files.downloads);
        assertNull(manager.getBatchFileName(12L));
    }

    @Test
    void theCacheIsUsedFirst() throws Exception {
        set("variableRepository", variables(Map.of("14/filename", "stale.csv")));
        manager.storeBatchFileName(14L, "current.csv");

        assertEquals("current.csv", manager.getBatchFileName(14L));
    }
}
