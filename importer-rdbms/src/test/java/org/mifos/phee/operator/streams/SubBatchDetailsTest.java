package org.mifos.phee.operator.streams;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.lang.reflect.Field;
import java.lang.reflect.Proxy;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.mifos.phee.operator.entity.batch.Batch;
import org.mifos.phee.operator.entity.batch.BatchRepository;

/**
 * bulk-processor's sub-batch details become sub-batch rows. PHEE-530: a sub-batch total of 26.75 was truncated
 * to 26 (Long fields, ACCEPT_FLOAT_AS_INT). PHEE-529: a new sub-batch row takes its parent's currency.
 */
class SubBatchDetailsTest {

    private final List<Batch> saved = new ArrayList<>();

    @Test
    void aSubBatchKeepsItsCentsAndTakesItsParentsCurrency() throws Exception {
        parser(parents("USD"), Optional.empty()).parseSubBatchDetails(
                "[{\"batchId\":\"B-7\",\"subBatchId\":\"S1\",\"totalAmount\":26.75,\"ongoingAmount\":26.75}]");

        assertEquals(1, saved.size());
        assertEquals(0, new BigDecimal("26.75").compareTo(saved.get(0).getTotalAmount()));
        assertEquals("USD", saved.get(0).getCurrency());
    }

    @Test
    void withoutAParentCurrencyItStaysUnset() throws Exception {
        parser(parents((String) null), Optional.empty()).parseSubBatchDetails("[{\"batchId\":\"B-7\",\"subBatchId\":\"S1\",\"totalAmount\":5}]");

        assertNull(saved.get(0).getCurrency());
    }

    /** Duplicate parent rows have happened; the lookup takes the first one that has a currency. */
    @Test
    void duplicateParentRowsDontStopTheSubBatch() throws Exception {
        parser(parents(null, "USD"), Optional.empty()).parseSubBatchDetails("[{\"batchId\":\"B-7\",\"subBatchId\":\"S1\",\"totalAmount\":5}]");

        assertEquals("USD", saved.get(0).getCurrency());
    }

    @Test
    void anExistingSubBatchIsNotSavedAgain() throws Exception {
        parser(parents("USD"), Optional.of(new Batch())).parseSubBatchDetails("[{\"batchId\":\"B-7\",\"subBatchId\":\"S1\",\"totalAmount\":5}]");

        assertTrue(saved.isEmpty());
    }

    private static List<Batch> parents(String... currencies) {
        List<Batch> parents = new ArrayList<>();
        for (String currency : currencies) {
            Batch parent = new Batch();
            parent.setBatchId("B-7");
            parent.setCurrency(currency);
            parents.add(parent);
        }
        return parents;
    }

    private RecordParser parser(List<Batch> parents, Optional<Batch> existingSubBatch) throws Exception {
        RecordParser parser = new RecordParser();
        parser.batchRepository = (BatchRepository) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[] { BatchRepository.class },
                (proxy, method, args) -> switch (method.getName()) {
                    case "findBySubBatchId" -> existingSubBatch;
                    case "findAllByBatchIdAndSubBatchIdIsNull" -> parents;
                    case "save" -> {
                        saved.add((Batch) args[0]);
                        yield args[0];
                    }
                    case "toString" -> "BatchRepository fake";
                    default -> throw new UnsupportedOperationException(method.getName());
                });
        // the setting that truncated a decimal into the Long fields
        ObjectMapper mapper = new ObjectMapper().enable(DeserializationFeature.ACCEPT_FLOAT_AS_INT)
                .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);
        Field field = RecordParser.class.getDeclaredField("objectMapper");
        field.setAccessible(true);
        field.set(parser, mapper);
        return parser;
    }
}
