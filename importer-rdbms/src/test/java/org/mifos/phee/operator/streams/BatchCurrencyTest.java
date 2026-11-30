package org.mifos.phee.operator.streams;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.util.List;
import org.mifos.phee.operator.entity.batch.Transaction;
import org.junit.jupiter.api.Test;

/** PHEE-529: a batch's currency is its file's one currency. */
class BatchCurrencyTest {

    @Test
    void theRowsCurrencyIsTheBatchs() {
        assertEquals("USD", InflightBatchManager.currencyOf(List.of(row("USD"), row(" USD "), row(null))));
    }

    @Test
    void rowsThatMixCurrenciesLeaveItUnset() {
        assertNull(InflightBatchManager.currencyOf(List.of(row("USD"), row("KES"))));
    }

    @Test
    void rowsWithoutACurrencyLeaveItUnset() {
        assertNull(InflightBatchManager.currencyOf(List.of(row(null), row(""))));
    }

    /** The column is varchar(3); a longer value would fail the importer's whole transaction. */
    @Test
    void aValueThatIsntAnIsoCodeLeavesItUnset() {
        assertNull(InflightBatchManager.currencyOf(List.of(row("USDT"), row("USDT"))));
        assertNull(InflightBatchManager.currencyOf(List.of(row("US$"))));
    }

    /** bulk-processor compares currencies ignoring case; so does the importer, and it stores the upper-case code. */
    @Test
    void caseDoesntMakeASecondCurrency() {
        assertEquals("USD", InflightBatchManager.currencyOf(List.of(row("usd"), row("USD"))));
    }

    private static Transaction row(String currency) {
        Transaction transaction = new Transaction();
        transaction.setCurrency(currency);
        return transaction;
    }
}
