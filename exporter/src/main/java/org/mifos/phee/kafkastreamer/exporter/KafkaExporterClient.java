/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Zeebe Community License 1.0. You may not use this file
 * except in compliance with the Zeebe Community License 1.0.
 */
package org.mifos.phee.kafkastreamer.exporter;

import io.camunda.zeebe.protocol.record.Record;
import io.prometheus.client.Histogram;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.Deque;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;

/**
 * Sends exported records to Kafka and says how far they're delivered.
 *
 * <p>Every record sent is kept until Kafka has acknowledged it. {@link #flush()} returns the position below which
 * every record is delivered: the broker may compact its log up to it, so a position must never be reported for a
 * record Kafka rejected. A rejected record is sent again at the next flush (at least once; the key is
 * partition-position). Before PHEE-546 flush always reported success, and rejected records were lost once
 * the broker compacted its log.
 */
public class KafkaExporterClient {

    public static final String kafkaTopic = "zeebe-export";

    /**
     * Records kept while Kafka hasn't acknowledged them. Past this, {@link #index} refuses records and the broker
     * retries them later, rather than the exporter holding an unbounded backlog while Kafka is down.
     */
    static final int MAX_UNDELIVERED = 10_000;

    private final Logger logger;
    private final KafkaExporterConfiguration configuration;
    private final Producer<String, String> producer;
    private KafkaExporterMetrics metrics;
    private boolean metricsInitialised;

    private record Sent(String key, String json, long position, Future<RecordMetadata> result) {}

    private final Deque<Sent> undelivered = new ArrayDeque<>();
    private int sentSinceFlush;
    /** The last record seen, indexed or skipped: once everything before it is delivered, it's exported. */
    private long lastSeenPosition = -1;

    public KafkaExporterClient(final KafkaExporterConfiguration configuration, final Logger logger) {
        this(configuration, logger, createProducer(configuration, logger));
    }

    /** For tests: a given producer, and no topic creation. */
    KafkaExporterClient(final KafkaExporterConfiguration configuration, final Logger logger, final Producer<String, String> producer) {
        this.configuration = configuration;
        this.logger = logger;
        this.producer = producer;
    }

    private static Producer<String, String> createProducer(final KafkaExporterConfiguration configuration, final Logger logger) {
        Map<String, Object> kafkaProperties = new HashMap<>();
        String clientId = buildKafkaClientId();
        kafkaProperties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, configuration.kafkaUrl);
        kafkaProperties.put(ProducerConfig.CLIENT_ID_CONFIG, clientId);
        kafkaProperties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        kafkaProperties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        KafkaProducer<String, String> producer = new KafkaProducer<>(kafkaProperties);
        try {
            AdminClient adminClient = AdminClient.create(kafkaProperties);
            adminClient.createTopics(Arrays.asList(new NewTopic(kafkaTopic, 1, (short) 1)));
            adminClient.close();
            logger.info("created kafka topic {} successfully", kafkaTopic);
        } catch (Exception e) {
            logger.warn("Failed to create Kafka topic (it exists already?)", e);
        }
        logger.info("configured Kafka producer for {} with client id {}", configuration.kafkaUrl, clientId);
        return producer;
    }

    public static String buildKafkaClientId() {
        return UUID.randomUUID().toString();
    }

    public void close() {
        producer.close();
    }

    /**
     * Sends the record if the configuration exports its type.
     *
     * @throws IllegalStateException when {@link #MAX_UNDELIVERED} records are waiting for Kafka: the broker retries
     *     this record later
     */
    public void index(final Record<?> record) {
        if (!metricsInitialised) {
            try {
                metrics = new KafkaExporterMetrics(record.getPartitionId());
            } catch (Exception e) {
                logger.warn("failed to initialize metrics, continuing without it", e);
            }
            metricsInitialised = true;
        }
        if (configuration.shouldIndexRecord(record)) {
            if (undelivered.size() >= MAX_UNDELIVERED) {
                throw new IllegalStateException(undelivered.size() + " records not yet delivered to Kafka; record "
                        + record.getPosition() + " will be retried");
            }
            // serialize once: toJson() is called for every exported record
            String json = record.toJson();
            logger.trace("sending record to kafka: {}", json);
            String key = idFor(record);
            undelivered.add(new Sent(key, json, record.getPosition(), producer.send(new ProducerRecord<>(kafkaTopic, key, json))));
            sentSinceFlush++;
        } else {
            logger.trace("skipping record: {}", record);
        }
        lastSeenPosition = record.getPosition();
    }

    /**
     * Waits for Kafka to acknowledge what was sent, sends the rejected records again, and returns the position below
     * which every record is delivered.
     *
     * @return the position the broker may mark as exported, or -1 when no record has been seen yet
     */
    public long flush() {
        Histogram.Timer timer = metrics == null ? null : metrics.measureFlushDuration();
        try {
            producer.flush();
            int delivered = 0;
            int resent = 0;
            Deque<Sent> stillWaiting = new ArrayDeque<>(undelivered.size());
            boolean blocked = false;
            for (Sent sent : undelivered) {
                if (succeeded(sent)) {
                    if (!blocked) {
                        delivered++;
                        continue; // everything before it is delivered too: it's done
                    }
                    stillWaiting.add(sent); // delivered, but an earlier record wasn't: keep it to hold the position
                } else {
                    blocked = true;
                    stillWaiting.add(resend(sent));
                    resent++;
                }
            }
            undelivered.clear();
            undelivered.addAll(stillWaiting);
            sentSinceFlush = 0;
            if (metrics != null && delivered > 0) {
                metrics.recordBulkSize(delivered);
            }
            if (resent > 0) {
                logger.warn("Kafka rejected {} exported records; sent them again, {} records waiting", resent, undelivered.size());
            } else if (delivered > 0) {
                logger.debug("flushed {} exported records to Kafka", delivered);
            }
            return exportedPosition();
        } finally {
            if (timer != null) {
                timer.observeDuration();
            }
        }
    }

    /** Below the oldest record Kafka hasn't acknowledged, or the last record seen when everything is delivered. */
    long exportedPosition() {
        Sent oldest = undelivered.peekFirst();
        return oldest == null ? lastSeenPosition : oldest.position() - 1;
    }

    int undeliveredCount() {
        return undelivered.size();
    }

    private boolean succeeded(Sent sent) {
        if (!sent.result().isDone()) {
            return false;
        }
        try {
            sent.result().get();
            return true;
        } catch (ExecutionException e) {
            logger.debug("Kafka rejected record {}: {}", sent.key(), e.getCause() == null ? e : e.getCause().toString());
            return false;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private Sent resend(Sent sent) {
        if (sent.result().isDone()) {
            return new Sent(sent.key(), sent.json(), sent.position(), producer.send(new ProducerRecord<>(kafkaTopic, sent.key(), sent.json())));
        }
        return sent; // still in flight: wait for it
    }

    public boolean shouldFlush() {
        return sentSinceFlush >= configuration.bulk.size;
    }

    protected String idFor(final Record<?> record) {
        return record.getPartitionId() + "-" + record.getPosition();
    }
}
