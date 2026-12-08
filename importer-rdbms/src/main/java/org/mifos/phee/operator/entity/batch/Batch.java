package org.mifos.phee.operator.entity.batch;

import org.mifos.phee.operator.entity.parent.AbstractPersistableCustom;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Table;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import org.eclipse.persistence.annotations.Index;
import java.math.BigDecimal;
import java.util.Date;

@Entity
@Getter
@Setter
@AllArgsConstructor
@NoArgsConstructor
@Table(name = "batches")
public class Batch extends AbstractPersistableCustom<Long> {

    @Column(name = "BATCH_ID")
    private String batchId;

    @Column(name = "SUB_BATCH_ID")
    private String subBatchId;

    @Column(name = "REQUEST_ID")
    private String requestId;

    @Column(name = "REQUEST_FILE")
    private String requestFile;

    @Column(name = "TOTAL_TRANSACTIONS")
    private Long totalTransactions;

    @Column(name = "ONGOING")
    private Long ongoing;

    @Column(name = "FAILED")
    private Long failed;

    @Column(name = "COMPLETED")
    private Long completed;

    @Column(name = "TOTAL_AMOUNT")
    private BigDecimal totalAmount;

    @Column(name = "ONGOING_AMOUNT")
    private BigDecimal ongoingAmount;

    @Column(name = "FAILED_AMOUNT")
    private BigDecimal failedAmount;

    @Column(name = "COMPLETED_AMOUNT")
    private BigDecimal completedAmount;

    @Column(name = "RESULT_FILE")
    private String resultFile;

    @Column(name = "RESULT_GENERATED_AT")
    private Date resultGeneratedAt;

    @Column(name = "NOTE")
    private String note;

    @Column(name = "WORKFLOW_KEY")
    private Long workflowKey;

    @Column(name = "WORKFLOW_INSTANCE_KEY")
    @Index(name = "idx_batches_key")
    private Long workflowInstanceKey;

    @Column(name = "STARTED_AT")
    private Date startedAt;

    @Column(name = "COMPLETED_AT")
    private Date completedAt;

    @Column(name = "PAYMENT_MODE")
    private String paymentMode;

    @Column(name = "REGISTERING_INSTITUTION_ID")
    private String registeringInstitutionId;

    @Column(name = "PAYER_FSP")
    private String payerFsp;

    @Column(name = "CLIENT_CORRELATION_ID")
    private String correlationId;

    @Column(name = "APPROVED_AMOUNT")
    private BigDecimal approvedAmount;

    @Column(name = "APPROVED_COUNT")
    private Long approvedCount;

    /** ISO 4217 code: one per batch, from its file's rows; a sub-batch has its parent's (PHEE-529). */
    @Column(name = "CURRENCY")
    private String currency;

    public Batch(Long workflowInstanceKey) {
        this.workflowInstanceKey = workflowInstanceKey;
    }
}
