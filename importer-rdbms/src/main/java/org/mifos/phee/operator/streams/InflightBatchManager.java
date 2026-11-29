package org.mifos.phee.operator.streams;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Ticker;
import com.jayway.jsonpath.DocumentContext;
import org.mifos.phee.operator.config.TransferTransformerConfig;
import org.mifos.phee.operator.entity.batch.Batch;
import org.mifos.phee.operator.entity.batch.BatchRepository;
import org.mifos.phee.operator.entity.batch.Transaction;
import org.mifos.phee.operator.entity.tenant.ThreadLocalContextUtil;
import org.mifos.phee.operator.entity.transfer.Transfer;
import org.mifos.phee.operator.entity.transfer.TransferRepository;
import org.mifos.phee.operator.entity.transfer.TransferStatus;
import org.mifos.phee.operator.file.CsvFileService;
import org.mifos.phee.operator.file.FileTransferService;
import org.mifos.phee.operator.util.BatchFormatToTransferMapper;
import org.mifos.phee.operator.util.PaymentModeEnum;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.mifos.phee.operator.config.properties.ApplicationProperties;
import org.mifos.phee.operator.config.properties.InflightBatchProperties;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.util.Date;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Executor;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.mifos.phee.operator.util.OperatorUtils.strip;

@Component
public class InflightBatchManager {

    @Autowired
    BatchRepository batchRepository;

    @Autowired
    TransferRepository transferRepository;
    @Autowired
    TransferTransformerConfig transferTransformerConfig;

    @Autowired
    private FileTransferService fileTransferService;

    @Autowired
    private CsvFileService csvFileService;

    @Autowired
    private ApplicationProperties applicationProperties;

    // Bounded, so the importer doesn't keep an entry for every batch it has seen since it started.
    // Entries aren't removed when a workflow completes: other records of the same workflow can still
    // be processed after the completion record.
    private final Cache<Long, String> workflowKeyBatchFileNameAssociations;

    private final Cache<Long, String> workflowKeyBatchIdAssociations;

    /**
     * Batch workflows whose transfers have been listed from the batch file. The file is read when its name is first
     * known, so the transfers appear while the batch runs, and again when the process completes, for their final
     * state. It used to be downloaded and every transfer re-saved on every element completion: about 40 times per
     * batch on Gazelle (PHEE-520).
     */
    private final Cache<Long, Boolean> workflowKeysWithTransfersListed;

    private final Logger logger = LoggerFactory.getLogger(this.getClass());

    @Autowired
    public InflightBatchManager(InflightBatchProperties properties) {
        this(properties, Ticker.systemTicker(), Runnable::run);
    }

    InflightBatchManager(InflightBatchProperties properties, Ticker ticker, Executor executor) {
        this.workflowKeyBatchFileNameAssociations = newCache(properties, ticker, executor);
        this.workflowKeyBatchIdAssociations = newCache(properties, ticker, executor);
        this.workflowKeysWithTransfersListed = newCache(properties, ticker, executor);
    }

    private static <V> Cache<Long, V> newCache(InflightBatchProperties properties, Ticker ticker, Executor executor) {
        return Caffeine.newBuilder().expireAfterAccess(properties.expireAfterAccess()).maximumSize(properties.maximumSize())
                .ticker(ticker).executor(executor).build();
    }

    public Batch retrieveOrCreateBatch(String bpmn, DocumentContext record) {
        Long processInstanceKey = record.read("$.value.processInstanceKey", Long.class);
        Optional<TransferTransformerConfig.Flow> config = transferTransformerConfig.findFlow(bpmn);

        Optional<Batch> batchOptional = batchRepository.findByWorkflowInstanceKey(processInstanceKey);
        if (batchOptional.isEmpty()) {
            logger.debug("Creating new Batch for processInstanceKey: {}", processInstanceKey);
            String batchId = getBatchId(processInstanceKey);

            if (batchId != null && batchRepository.findByBatchIdAndSubBatchIdIsNull(batchId).isEmpty()) {
                Batch batch = new Batch(processInstanceKey);
                batchRepository.save(batch);
                return batch;
            }
            else if (batchId != null) {
                Batch batch = batchRepository.findByBatchIdAndSubBatchIdIsNull(batchId).orElse(null);
                assert batch != null;
                return batch;
            }
            else{
                Batch batch = new Batch(processInstanceKey);
                batchRepository.save(batch);
                return batch;
            }
        } else {
            logger.debug("Found existing Batch for processInstanceKey: {}", processInstanceKey);
        }

        return batchOptional.orElse(null);
    }


    /**
     * Lists the batch's transfers from its file: once, when the file name is first known, and again when the process
     * completes ({@code processEnd}), when the transfers get their final state and completion time.
     */
    public void checkWorkerIdAndUpdateTransferData(Batch batch, Long workflowInstanceKey, Long timestamp, boolean processEnd) {
        if (!processEnd && workflowKeysWithTransfersListed.getIfPresent(workflowInstanceKey) != null) {
            return; // listed already; the process's completion updates them
        }
        if (updateTransferTableForBatch(batch, workflowInstanceKey, processEnd ? timestamp : null)) {
            workflowKeysWithTransfersListed.put(workflowInstanceKey, Boolean.TRUE);
        }
    }

    /** @return whether the batch file was read; false when its name isn't known yet or it couldn't be downloaded */
    private boolean updateTransferTableForBatch(Batch batch, Long workflowInstanceKey, Long completeTimestamp) {
        String filename = getBatchFileName(workflowInstanceKey);
        logger.debug("Filename {}", filename);
        if (filename == null) {
            return false;
        }
        String regex = ".*_sub-batch-([\\w-]+)\\.csv"; //payee DFSP Id for sub batch are extracted from the sub batch file name when party lookup is enabled and it is successful
        Pattern pattern = Pattern.compile(regex);
        Matcher matcher = pattern.matcher(filename);


        filename = strip(filename);
        String localFilePath = fileTransferService.downloadFile(filename, applicationProperties.bucketName());
        if (localFilePath == null) {
            logger.error("Null localFilePath, Error updating transfer table for batch with instance key {} and batch filename {}",
                    workflowInstanceKey, filename);
            return false;
        }
        List<Transaction> transactionList = csvFileService.getTransactionList(filename);
        if (transactionList == null) {
            return false; // unreadable (logged by the CSV service): tried again at the next element
        }
        for (Transaction transaction : transactionList) {
            Transfer transfer = BatchFormatToTransferMapper.mapToTransferEntity(transaction);
            transfer.setWorkflowInstanceKey(workflowInstanceKey);
            // completed only when the process is: an element's completion isn't the transfer's
            transfer.setCompletedAt(completeTimestamp == null ? null : new Date(completeTimestamp));
            transfer.setTransactionId(transaction.getRequestId());
            transfer.setClientCorrelationId(UUID.randomUUID().toString());
            if (matcher.matches()) {
                String payeeDfspId = matcher.group(1);
                transfer.setPayeeDfspId(payeeDfspId);
            }

            transfer.setPayerDfspId(ThreadLocalContextUtil.getTenantName());
            String batchId = getBatchId(workflowInstanceKey);
            if(transaction.getBatchId() == null || transaction.getBatchId().isEmpty())
            {
                transfer.setBatchId(batchId);
            }else {
                transfer.setBatchId(transaction.getBatchId());
            }
            transfer.setPayeeFeeCurrency(transaction.getCurrency());
            transfer.setPayeeFee(BigDecimal.ZERO);
            transfer.setPayerFeeCurrency(transaction.getCurrency());
            transfer.setPayerFee(BigDecimal.ZERO);
            if(transaction.getPaymentMode().equals(PaymentModeEnum.CLOSED_LOOP.getValue())) {

                BatchFormatToTransferMapper.updateTransferUsingBatchDetails(transfer, batch);
                transfer = updatedExistingRecord(transfer, batchId);
                transferRepository.save(transfer);
            }
            logger.debug("Saved transfer with batchId: {}", transfer.getBatchId());
        }
        return true;
    }

    public Transfer updatedExistingRecord(Transfer transfer, String batchId) {
        // Attempt to find an existing transfer with the provided batchId
        Optional<Transfer> existingTransferOpt = transferRepository.findByTransactionIdAndBatchId(transfer.getTransactionId(), batchId);

        // If not found, attempt to find with the transfer's own batchId
        Transfer existingTransfer = existingTransferOpt.orElseGet(() ->
                transferRepository.findByTransactionIdAndBatchId(transfer.getTransactionId(), transfer.getBatchId())
                        .orElse(null));

        // If still not found, return the original transfer
        if (existingTransfer == null) {
            return transfer;
        }

        // If found, update the existing transfer with the provided transfer's details and return
        return updateTransfer(existingTransfer, transfer);
    }

    public Transfer updateTransfer(Transfer transfer1, Transfer transfer2) {
        transfer1.setWorkflowInstanceKey(transfer2.getWorkflowInstanceKey());
        transfer1.setTransactionId(transfer2.getTransactionId());
        transfer1.setStartedAt(transfer2.getStartedAt());
        transfer1.setCompletedAt(transfer2.getCompletedAt());
        transfer1.setStatus(transfer2.getStatus());
        transfer1.setStatusDetail(transfer2.getStatusDetail());
        transfer1.setPayeeDfspId(transfer2.getPayeeDfspId());
        transfer1.setPayeePartyId(transfer2.getPayeePartyId());
        transfer1.setPayeePartyIdType(transfer2.getPayeePartyIdType());
        transfer1.setPayeeFee(transfer2.getPayeeFee());
        transfer1.setPayeeFeeCurrency(transfer2.getPayeeFeeCurrency());
        transfer1.setPayeeQuoteCode(transfer2.getPayeeQuoteCode());
        transfer1.setPayerDfspId(transfer2.getPayerDfspId());
        transfer1.setPayerPartyId(transfer2.getPayerPartyId());
        transfer1.setPayerPartyIdType(transfer2.getPayerPartyIdType());
        transfer1.setPayerFee(transfer2.getPayerFee());
        transfer1.setPayerFeeCurrency(transfer2.getPayerFeeCurrency());
        transfer1.setPayerQuoteCode(transfer2.getPayerQuoteCode());
        transfer1.setAmount(transfer2.getAmount());
        transfer1.setCurrency(transfer2.getCurrency());
        transfer1.setDirection(transfer2.getDirection());
        transfer1.setErrorInformation(transfer2.getErrorInformation());
        transfer1.setBatchId(transfer2.getBatchId());
        transfer1.setClientCorrelationId(transfer2.getClientCorrelationId());
        return transfer1;
    }

    public void updateTransferTableWithFailedTransaction(Long workflowInstanceKey, String filename) {
            logger.debug("Filename {}", filename);
            if (filename == null) {
                return;
            }
            filename = strip(filename);
            String localFilePath = fileTransferService.downloadFile(filename, applicationProperties.bucketName());
            List<Transaction> transactionList = csvFileService.getTransactionList(localFilePath);
            for (Transaction transaction : transactionList) {
                Transfer transfer = BatchFormatToTransferMapper.mapToTransferEntity(transaction);
                transfer.setStatus(TransferStatus.FAILED);
                transfer.setWorkflowInstanceKey(workflowInstanceKey);;
                String batchId = getBatchId(workflowInstanceKey);
                if(transaction.getBatchId() == null || transaction.getBatchId().isEmpty())
                {
                    transfer.setBatchId(batchId);
                }else {
                    transfer.setBatchId(transaction.getBatchId());
                }
                transfer.setStartedAt(new Date());
                transfer.setCompletedAt(new Date());
                transfer.setErrorInformation(transaction.getNote());
                transfer.setClientCorrelationId(UUID.randomUUID().toString());
                transfer.setTransactionId(transaction.getRequestId());
                logger.debug("Inserting failed txn: {}", transfer);
                logger.debug("Inserting failed txn with note: {}", transaction.getNote());
                transfer = updatedExistingRecord(transfer, batchId);
                transferRepository.save(transfer);
            }
        }

    public String getBatchFileName(Long workflowKey) {
        return workflowKeyBatchFileNameAssociations.getIfPresent(workflowKey);
    }

    public void storeBatchId(Long workflowKey, String batchId) {
        workflowKeyBatchIdAssociations.put(workflowKey, batchId);
    }

    public String getBatchId(Long workflowKey) {
        return workflowKeyBatchIdAssociations.getIfPresent(workflowKey);
    }

    public void storeBatchFileName(Long workflowKey, String filename) {
        workflowKeyBatchFileNameAssociations.put(workflowKey, filename);
    }
}
