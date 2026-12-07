package org.mifos.phee.kafkastreamer.exporter;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.camunda.zeebe.exporter.api.context.Configuration;
import io.camunda.zeebe.exporter.api.context.Context;
import io.camunda.zeebe.exporter.api.context.Controller;
import io.camunda.zeebe.exporter.api.context.ScheduledTask;
import io.camunda.zeebe.protocol.record.ValueType;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

/** PHEE-546: what the exporter tells the broker. */
class KafkaExporterTest {

    private final MockProducer<String, String> producer = new MockProducer<>(false, new StringSerializer(), new StringSerializer());
    private final KafkaExporterConfiguration configuration = new KafkaExporterConfiguration();
    private final FakeController controller = new FakeController();
    private final KafkaExporter exporter = new KafkaExporter((c, l) -> new KafkaExporterClient(c, l, producer));

    /** Records the positions the exporter reports, and holds the scheduled flush so the test can run it. */
    static final class FakeController implements Controller {
        final List<Long> positions = new ArrayList<>();
        Runnable scheduled;

        @Override
        public void updateLastExportedRecordPosition(long position) {
            positions.add(position);
        }

        @Override
        public void updateLastExportedRecordPosition(long position, byte[] metadata) {
            positions.add(position);
        }

        @Override
        public ScheduledTask scheduleCancellableTask(Duration delay, Runnable task) {
            scheduled = task;
            return () -> {};
        }

        @Override
        public Optional<byte[]> readMetadata() {
            return Optional.empty();
        }
    }

    private void open() throws Exception {
        Context context = mock(Context.class);
        Configuration brokerConfiguration = mock(Configuration.class);
        when(context.getLogger()).thenReturn(LoggerFactory.getLogger(getClass()));
        when(context.getConfiguration()).thenReturn(brokerConfiguration);
        when(brokerConfiguration.instantiate(KafkaExporterConfiguration.class)).thenReturn(configuration);
        exporter.configure(context);
        exporter.open(controller);
    }

    @Test
    void reportsOnlyDeliveredPositionsAndNeverGoesBack() throws Exception {
        open();
        exporter.export(KafkaExporterClientTest.record(5, ValueType.PROCESS_INSTANCE));
        exporter.export(KafkaExporterClientTest.record(6, ValueType.PROCESS_INSTANCE));

        controller.scheduled.run(); // nothing acknowledged yet: 4 is below the first record, still reported once
        producer.completeNext();
        controller.scheduled.run();
        controller.scheduled.run(); // no change: not reported again
        producer.completeNext();
        controller.scheduled.run();

        assertEquals(List.of(4L, 5L, 6L), controller.positions);
    }

    @Test
    void aFullBacklogFlushesOnceThenRefusesTheRecordForTheBrokerToRetry() throws Exception {
        configuration.bulk.maxHeldRecords = 1;
        open();
        exporter.export(KafkaExporterClientTest.record(1, ValueType.PROCESS_INSTANCE));

        assertThrows(IllegalStateException.class, () -> exporter.export(KafkaExporterClientTest.record(2, ValueType.PROCESS_INSTANCE)));
        producer.completeNext();
        exporter.export(KafkaExporterClientTest.record(2, ValueType.PROCESS_INSTANCE)); // the flush inside makes room
        assertEquals(List.of(0L, 1L), controller.positions);
    }

    @Test
    void aConfigurationThatCannotBeReadStopsTheExporter() {
        Context context = mock(Context.class);
        Configuration brokerConfiguration = mock(Configuration.class);
        when(context.getLogger()).thenReturn(LoggerFactory.getLogger(getClass()));
        when(context.getConfiguration()).thenReturn(brokerConfiguration);
        when(brokerConfiguration.instantiate(any())).thenThrow(new IllegalArgumentException("bad bulk.size"));

        assertThrows(IllegalStateException.class, () -> exporter.configure(context));
    }
}
