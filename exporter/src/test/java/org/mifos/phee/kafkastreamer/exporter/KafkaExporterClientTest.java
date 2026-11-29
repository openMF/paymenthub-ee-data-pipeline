package org.mifos.phee.kafkastreamer.exporter;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.camunda.zeebe.protocol.record.Record;
import io.camunda.zeebe.protocol.record.RecordType;
import io.camunda.zeebe.protocol.record.ValueType;
import java.util.List;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

/**
 * PHEE-546: flush() always reported success, so the broker marked records exported that Kafka had rejected,
 * and lost them once it compacted its log. Now the exported position stops below the oldest record Kafka hasn't
 * acknowledged; a failure that can pass sends it and everything after it again, in order; one that can't is dropped.
 */
class KafkaExporterClientTest {

    private final MockProducer<String, String> producer = new MockProducer<>(false, new StringSerializer(), new StringSerializer());
    private final KafkaExporterConfiguration configuration = new KafkaExporterConfiguration();
    private final KafkaExporterClient client = new KafkaExporterClient(configuration, LoggerFactory.getLogger(getClass()), producer);

    static Record<?> record(long position, ValueType valueType) {
        Record<?> record = mock(Record.class);
        when(record.getPosition()).thenReturn(position);
        when(record.getPartitionId()).thenReturn(1);
        when(record.getRecordType()).thenReturn(RecordType.EVENT);
        when(record.getValueType()).thenReturn(valueType);
        when(record.toJson()).thenReturn("{\"position\":" + position + "}");
        return record;
    }

    private List<String> keysSent() {
        return producer.history().stream().map(r -> r.key()).toList();
    }

    @Test
    void everythingDeliveredExportsUpToTheLastRecordSeen() {
        client.index(record(10, ValueType.PROCESS_INSTANCE));
        client.index(record(11, ValueType.PROCESS_INSTANCE));
        client.index(record(12, ValueType.SIGNAL)); // not exported, but seen
        producer.completeNext();
        producer.completeNext();

        assertEquals(12, client.flush());
        assertEquals(0, client.heldCount());
    }

    @Test
    void flushDoesNotWaitForKafka() {
        client.index(record(10, ValueType.PROCESS_INSTANCE));

        assertEquals(9, client.flush(), "10 is still in flight");
        assertEquals(1, client.heldCount());
    }

    @Test
    void aFailureThatCanPassSendsTheRecordAndEverythingAfterItAgainInOrder() {
        client.index(record(10, ValueType.PROCESS_INSTANCE));
        client.index(record(11, ValueType.PROCESS_INSTANCE));
        client.index(record(12, ValueType.PROCESS_INSTANCE));
        producer.completeNext(); // 10 delivered
        producer.errorNext(new TimeoutException("delivery timeout")); // 11 not
        producer.completeNext(); // 12 delivered, but after 11 was lost

        assertEquals(10, client.flush(), "nothing from 11 on may be marked exported");
        assertEquals(List.of("1-10", "1-11", "1-12", "1-11", "1-12"), keysSent(), "11 and 12 again, in order");

        producer.completeNext();
        producer.completeNext();
        assertEquals(12, client.flush());
        assertEquals(0, client.heldCount());
    }

    @Test
    void aRecordKafkaCanNeverTakeIsDroppedSoExportingGoesOn() {
        client.index(record(10, ValueType.PROCESS_INSTANCE));
        client.index(record(11, ValueType.PROCESS_INSTANCE));
        producer.errorNext(new RecordTooLargeException("too large"));
        producer.completeNext();

        assertEquals(11, client.flush());
        assertEquals(2, producer.history().size(), "not sent again");
        assertTrue(KafkaExporterClient.isPermanent(new RecordTooLargeException("x")));
        assertFalse(KafkaExporterClient.isPermanent(new TimeoutException("x")));
    }

    @Test
    void nothingSeenExportsNothing() {
        assertEquals(-1, client.flush());
    }

    @Test
    void theHeldRecordsAreCappedByCountSoTheBrokerRetries() {
        configuration.bulk.maxHeldRecords = 2;
        client.index(record(1, ValueType.PROCESS_INSTANCE));
        client.index(record(2, ValueType.PROCESS_INSTANCE));

        IllegalStateException refused = assertThrows(IllegalStateException.class, () -> client.index(record(3, ValueType.PROCESS_INSTANCE)));
        assertTrue(refused.getMessage().contains("will be retried"));
        producer.completeNext();
        assertEquals(1, client.flush());
        client.index(record(3, ValueType.PROCESS_INSTANCE)); // room again
    }

    @Test
    void theHeldRecordsAreCappedBySize() {
        configuration.bulk.maxHeldChars = 20; // one record's JSON is 15 chars
        client.index(record(1, ValueType.PROCESS_INSTANCE));
        client.index(record(2, ValueType.PROCESS_INSTANCE));

        assertThrows(IllegalStateException.class, () -> client.index(record(3, ValueType.PROCESS_INSTANCE)));
    }

    @Test
    void shouldFlushCountsRecordsSentSinceTheLastFlush() {
        configuration.bulk.size = 2;
        client.index(record(1, ValueType.PROCESS_INSTANCE));
        assertFalse(client.shouldFlush());
        client.index(record(2, ValueType.PROCESS_INSTANCE));
        assertTrue(client.shouldFlush());
        client.flush();
        assertFalse(client.shouldFlush());
    }
}
