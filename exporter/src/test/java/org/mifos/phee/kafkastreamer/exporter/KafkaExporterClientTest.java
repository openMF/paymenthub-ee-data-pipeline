package org.mifos.phee.kafkastreamer.exporter;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.camunda.zeebe.protocol.record.Record;
import io.camunda.zeebe.protocol.record.RecordType;
import io.camunda.zeebe.protocol.record.ValueType;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

/**
 * PHEE-546: flush() always reported success, so the broker marked records exported that Kafka had rejected,
 * and lost them once it compacted its log. Now the exported position stops below the oldest record Kafka hasn't
 * acknowledged, and rejected records are sent again.
 */
class KafkaExporterClientTest {

    private final MockProducer<String, String> producer = new MockProducer<>(false, new StringSerializer(), new StringSerializer());
    private final KafkaExporterClient client = new KafkaExporterClient(new KafkaExporterConfiguration(),
            LoggerFactory.getLogger(KafkaExporterClientTest.class), producer);

    private static Record<?> record(long position, ValueType valueType) {
        Record<?> record = mock(Record.class);
        when(record.getPosition()).thenReturn(position);
        when(record.getPartitionId()).thenReturn(1);
        when(record.getRecordType()).thenReturn(RecordType.EVENT);
        when(record.getValueType()).thenReturn(valueType);
        when(record.toJson()).thenReturn("{\"position\":" + position + "}");
        return record;
    }

    @Test
    void everythingDeliveredExportsUpToTheLastRecordSeen() {
        client.index(record(10, ValueType.PROCESS_INSTANCE));
        client.index(record(11, ValueType.PROCESS_INSTANCE));
        client.index(record(12, ValueType.SIGNAL)); // not exported, but seen

        assertEquals(12, client.flush());
        assertEquals(0, client.undeliveredCount());
    }

    @Test
    void aRejectedRecordHoldsThePositionAndIsSentAgain() {
        client.index(record(10, ValueType.PROCESS_INSTANCE));
        client.index(record(11, ValueType.PROCESS_INSTANCE));
        client.index(record(12, ValueType.PROCESS_INSTANCE));
        producer.completeNext(); // 10 delivered
        producer.errorNext(new RuntimeException("broker not available")); // 11 rejected; 12 completes on flush

        assertEquals(10, client.flush(), "nothing from 11 on may be marked exported");
        assertEquals(2, client.undeliveredCount(), "11 is sent again; 12 waits behind it");
        assertEquals(4, producer.history().size(), "only 11 is sent twice");

        assertEquals(12, client.flush(), "11 delivered on the second try");
        assertEquals(0, client.undeliveredCount());
    }

    @Test
    void nothingSeenExportsNothing() {
        assertEquals(-1, client.flush());
    }

    @Test
    void aFullBacklogRefusesRecordsSoTheBrokerRetriesThem() {
        for (int i = 0; i < KafkaExporterClient.MAX_UNDELIVERED; i++) {
            client.index(record(i, ValueType.PROCESS_INSTANCE));
        }
        IllegalStateException refused = assertThrows(IllegalStateException.class,
                () -> client.index(record(KafkaExporterClient.MAX_UNDELIVERED, ValueType.PROCESS_INSTANCE)));
        assertTrue(refused.getMessage().contains("will be retried"));
        assertEquals(KafkaExporterClient.MAX_UNDELIVERED - 1, client.flush());
        client.index(record(KafkaExporterClient.MAX_UNDELIVERED, ValueType.PROCESS_INSTANCE)); // room again
    }

    @Test
    void shouldFlushCountsRecordsSentSinceTheLastFlush() {
        KafkaExporterConfiguration configuration = new KafkaExporterConfiguration();
        configuration.bulk.size = 2;
        KafkaExporterClient small = new KafkaExporterClient(configuration, LoggerFactory.getLogger(getClass()), producer);
        small.index(record(1, ValueType.PROCESS_INSTANCE));
        assertEquals(false, small.shouldFlush());
        small.index(record(2, ValueType.PROCESS_INSTANCE));
        assertTrue(small.shouldFlush());
        small.flush();
        assertEquals(false, small.shouldFlush());
    }
}
