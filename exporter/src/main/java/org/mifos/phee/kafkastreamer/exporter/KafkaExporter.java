/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Zeebe Community License 1.0. You may not use this file
 * except in compliance with the Zeebe Community License 1.0.
 */
package org.mifos.phee.kafkastreamer.exporter;

import io.camunda.zeebe.exporter.api.Exporter;
import io.camunda.zeebe.exporter.api.context.Context;
import io.camunda.zeebe.exporter.api.context.Controller;
import io.camunda.zeebe.protocol.record.Record;

import org.slf4j.Logger;

import java.time.Duration;
import java.util.function.BiFunction;

public class KafkaExporter implements Exporter {
    private Logger logger;
    private Controller controller;

    private KafkaExporterConfiguration configuration;

    private KafkaExporterClient client;

    private long lastExportedPosition = -1;
    private final BiFunction<KafkaExporterConfiguration, Logger, KafkaExporterClient> clientFactory;

    public KafkaExporter() {
        this(KafkaExporterClient::new);
    }

    /** For tests: a client on a MockProducer. */
    KafkaExporter(BiFunction<KafkaExporterConfiguration, Logger, KafkaExporterClient> clientFactory) {
        this.clientFactory = clientFactory;
    }

    @Override
    public void configure(final Context context) {
        logger = context.getLogger();
        try {
            configuration = context.getConfiguration().instantiate(KafkaExporterConfiguration.class);
        } catch (Exception e) {
            // the broker must see this: carrying on left open() with no configuration (PHEE-546)
            logger.error("Failed to configure KafkaExporter", e);
            throw new IllegalStateException("Failed to configure KafkaExporter", e);
        }
        logger.info("Kafka exporter configured with {}", configuration);
    }

    @Override
    public void open(final Controller controller) {
        logger.info("Kafka exporter opening");
        this.controller = controller;
        client = clientFactory.apply(configuration, logger);
        scheduleDelayedFlush();
        logger.info("Kafka exporter opened");
    }

    @Override
    public void close() {
        try {
            flush();
        } catch (final Exception e) {
            logger.warn("Failed to flush records before closing exporter.", e);
        }

        try {
            client.close();
        } catch (final Exception e) {
            logger.warn("Failed to close Kafka client", e);
        }

        logger.info("Kafka exporter closed");
    }

    @Override
    public void export(Record<?> record) {
        logger.trace("Exporting record {}", record);
        try {
            client.index(record);
        } catch (IllegalStateException backlogFull) {
            // too many records waiting for Kafka: flush once, then try again; if it's still full, the broker
            // retries this record later
            flush();
            client.index(record);
        }

        if (client.shouldFlush()) {
            flush();
        }
        logger.trace("Finish exporting record {}", record);
    }

    private void flushAndReschedule() {
        try {
            flush();
        } catch (final Exception e) {
            logger.error("Unexpected exception occurred on periodically flushing bulk, will retry later.", e);
        }
        scheduleDelayedFlush();
    }

    private void scheduleDelayedFlush() {
        controller.scheduleCancellableTask(Duration.ofSeconds(configuration.bulk.delay), this::flushAndReschedule);
    }

    private void flush() {
        // marks as exported only what Kafka has acknowledged: the broker may compact its log up to it (PHEE-546)
        long position = client.flush();
        if (position > lastExportedPosition) {
            controller.updateLastExportedRecordPosition(position);
            lastExportedPosition = position;
        }
    }
}
