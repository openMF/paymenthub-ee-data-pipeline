package org.mifos.phee.operator.util;

import org.mifos.phee.operator.entity.batch.Batch;
import org.mifos.phee.operator.entity.batch.Transaction;
import org.mifos.phee.operator.entity.transfer.Transfer;
import org.mifos.phee.operator.entity.transfer.TransferStatus;

import java.math.BigDecimal;
import java.util.Objects;

public final class BatchFormatToTransferMapper {

    private BatchFormatToTransferMapper() {}

    /**
     * The row's amount as written: Long.parseLong threw on a decimal (10.50), which rolled back the record, so a
     * closed-loop batch with one never showed its transfers or its completion (PHEE-521).
     */
    static BigDecimal amount(Transaction transaction) {
        String amount = transaction.getAmount();
        if (amount == null || amount.isBlank()) {
            return null;
        }
        try {
            return new BigDecimal(amount.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Batch row " + transaction.getRequestId() + " has an amount that isn't a number: " + amount, e);
        }
    }

    public static Transfer mapToTransferEntity(Transaction transaction) {
        Transfer transfer = new Transfer();

        transfer.setAmount(amount(transaction));
        // below condition check will make sure backward compatibility with old batch format
        if (transaction.getAccountNumber() != null && !transaction.getAccountNumber().equalsIgnoreCase("")) {
            transfer.setPayeePartyId(transaction.getAccountNumber());
            transfer.setPayeePartyIdType("accountnumber");
        } else {
            transfer.setPayeePartyId(transaction.getPayeeIdentifier());
            transfer.setPayeePartyIdType(transaction.getPayeeIdentifierType());
        }
        // below 2 fields will work only for new CSV specs
        transfer.setPayerPartyIdType(transaction.getPayerIdentifierType());
        transfer.setPayerPartyId(transaction.getPayerIdentifier());
        transfer.setDirection("UNKNOWN");
        transfer.setBatchId(transaction.getBatchId());
        transfer.setCurrency(transaction.getCurrency());
        TransferStatus status;
        if (transaction.getStatus() != null) {
            String st = transaction.getStatus().toUpperCase();
            if (st.contains("SUCCESS") || st.contains("COMPLETED")) {
                status = TransferStatus.COMPLETED;
            } else if (st.equals("FAILED") || st.equals("ERROR")) {
                status = TransferStatus.FAILED;
                transfer.setErrorInformation(transaction.getStatus());
            } else {
                status = TransferStatus.UNKNOWN;
            }
        } else {
            status = TransferStatus.UNKNOWN;
        }
        transfer.setStatus(status);

        return transfer;
    }

    public static Transfer updateTransferUsingBatchDetails(Transfer transfer, Batch batch) {
        if (batch == null) {
            return transfer;
        }

        if (transfer.getStatus() == TransferStatus.UNKNOWN) {
            if (batch.getCompletedAt() != null) {
                transfer.setStatus(TransferStatus.COMPLETED);
            } else {
                if (batch.getTotalTransactions() != null && batch.getCompleted() != null) {
                    if (Objects.equals(batch.getTotalTransactions(), batch.getCompleted())) {
                        transfer.setStatus(TransferStatus.COMPLETED);
                    }
                }
                if (batch.getCompleted() != null && batch.getTotalTransactions() != null
                        && batch.getCompleted().longValue() == batch.getTotalTransactions().longValue()) {
                    transfer.setStatus(TransferStatus.COMPLETED);
                } else if (batch.getOngoing() != null && batch.getOngoing() != 0 && batch.getCompletedAt() == null) {
                    transfer.setStatus(TransferStatus.IN_PROGRESS);
                } else if (batch.getFailed() != null) {
                    transfer.setStatus(TransferStatus.FAILED);
                } else {
                    transfer.setStatus(TransferStatus.IN_PROGRESS);
                }
            }
        }

        if (batch.getStartedAt() != null) {
            transfer.setStartedAt(batch.getStartedAt());
        }

        return transfer;
    }

}
