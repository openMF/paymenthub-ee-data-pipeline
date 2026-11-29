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
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.Deque;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.errors.RecordBatchTooLargeException;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;

/**
 * Sends exported records to Kafka and says how far they're delivered (PHEE-546).
 *
 * <p>Before PHEE-546, flush always reported success, and the broker marked records exported that Kafka had rejected; once
 * it compacted its log they were lost. Now:
 *
 * <ul>
 *   <li>every record sent is held until Kafka acknowledges it, and {@link #flush()} returns the position below the
 *       oldest one that isn't: the broker may compact up to it;
 *   <li>flush only looks at what's done. It never waits for Kafka: it runs on the broker's exporter actor, which
 *       every exporter of the partition shares (Elasticsearch's too);
 *   <li>a record that failed for a reason that can pass (Kafka down, a timeout) is sent again together with every
 *       record after it, in order. The importers then see the newest value last; they already handle duplicates,
 *       which a broker restart also produces;
 *   <li>a record Kafka can never take (too large, unserialisable) is logged, counted and dropped, so one record can't
 *       stop exporting on the partition for good;
 *   <li>the held records are capped by count and by size. Past either cap, {@link #index} refuses records and the
 *       broker retries them.
 * </ul>
 */
public class KafkaExporterClient {

    public static final String kafkaTopic = "zeebe-export";

    private final Logger logger;
    private final KafkaExporterConfiguration configuration;
    private final Producer<String, String> producer;
    private KafkaExporterMetrics metrics;
    private boolean metricsInitialised;

    private record Sent(String key, String json, long position, Future<RecordMetadata> result) {}

    private final Deque<Sent> held = new ArrayDeque<>();
    private long heldChars;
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
        // short, so a Kafka outage fails sends (which are then sent again) instead of blocking the broker's actor
        kafkaProperties.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, configuration.producer.maxBlockMs);
        kafkaProperties.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, configuration.producer.requestTimeoutMs);
        kafkaProperties.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, configuration.producer.deliveryTimeoutMs);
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
        producer.close(Duration.ofMillis(configuration.producer.maxBlockMs));
    }

    /**
     * Sends the record if the configuration exports its type.
     *
     * @throws IllegalStateException when the held records reach either cap: the broker retries this record later
     */
    public void index(final Record<?> record) {
        if (!metricsInitialised) {
            try {
                metrics = new KafkaExporterMetrics(record.getPartitionId());
            } catch (Exception | LinkageError e) {
                // e.g. the metric names already registered by another copy of the class: carry on without metrics
                logger.warn("failed to initialize metrics, continuing without it", e);
            }
            metricsInitialised = true;
        }
        if (configuration.shouldIndexRecord(record)) {
            if (held.size() >= configuration.bulk.maxHeldRecords || heldChars >= configuration.bulk.maxHeldChars) {
                throw new IllegalStateException(held.size() + " records (" + heldChars + " chars) not yet delivered to Kafka; record "
                        + record.getPosition() + " will be retried");
            }
            // serialize once: toJson() is called for every exported record
            String json = record.toJson();
            logger.trace("sending record to kafka: {}", json);
            String key = idFor(record);
            held.add(new Sent(key, json, record.getPosition(), send(key, json)));
            heldChars += json.length();
            sentSinceFlush++;
        } else {
            logger.trace("skipping record: {}", record);
        }
        lastSeenPosition = record.getPosition();
    }

    /**
     * Takes the records Kafka has acknowledged off the front, drops the ones it can never take, sends the rest again
     * from the oldest failure on, and returns the position below which every record is delivered. It doesn't wait
     * for Kafka.
     *
     * @return the position the broker may mark as exported, or -1 when no record has been seen yet
     */
    public long flush() {
        Histogram.Timer timer = metrics == null ? null : metrics.measureFlushDuration();
        try {
            int delivered = 0;
            while (!held.isEmpty()) {
                Sent oldest = held.peekFirst();
                if (!oldest.result().isDone()) {
                    break; // in flight: wait for it
                }
                Throwable failure = failure(oldest);
                if (failure == null) {
                    remove();
                    delivered++;
                } else if (isPermanent(failure)) {
                    remove();
                    logger.error("Kafka can't take exported record {} (position {}): {}; dropped", oldest.key(), oldest.position(),
                            failure.toString());
                    if (metrics != null) {
                        metrics.recordDropped();
                    }
                } else {
                    resendFromOldest(failure);
                    break;
                }
            }
            sentSinceFlush = 0;
            if (metrics != null && delivered > 0) {
                metrics.recordBulkSize(delivered);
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
        Sent oldest = held.peekFirst();
        return oldest == null ? lastSeenPosition : oldest.position() - 1;
    }

    int heldCount() {
        return held.size();
    }

    private void remove() {
        heldChars -= held.removeFirst().json().length();
    }

    /** Sends every held record again, oldest first, so the newest value of anything still reaches Kafka last. */
    private void resendFromOldest(Throwable failure) {
        logger.warn("Kafka didn't take exported record {} ({}); sending it and the {} records after it again",
                held.peekFirst().key(), failure.toString(), held.size() - 1);
        Deque<Sent> resent = new ArrayDeque<>(held.size());
        for (Sent sent : held) {
            resent.add(new Sent(sent.key(), sent.json(), sent.position(), send(sent.key(), sent.json())));
        }
        held.clear();
        held.addAll(resent);
    }

    /** A send that throws (the producer closed, metadata unavailable past max.block.ms) is a failed send, not a crash. */
    private Future<RecordMetadata> send(String key, String json) {
        try {
            return producer.send(new ProducerRecord<>(kafkaTopic, key, json));
        } catch (RuntimeException e) {
            return CompletableFuture.failedFuture(e);
        }
    }

    private static Throwable failure(Sent sent) {
        try {
            sent.result().get();
            return null;
        } catch (ExecutionException e) {
            return e.getCause() == null ? e : e.getCause();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return e;
        }
    }

    /**
     * What sending again can't fix. Anything else (Kafka down, timeouts, authorisation while it's being fixed) is
     * sent again: dropping on a configuration mistake would lose every record.
     */
    static boolean isPermanent(Throwable failure) {
        return failure instanceof RecordTooLargeException || failure instanceof RecordBatchTooLargeException
                || failure instanceof SerializationException;
    }

    public boolean shouldFlush() {
        return sentSinceFlush >= configuration.bulk.size;
    }

    protected String idFor(final Record<?> record) {
        return record.getPartitionId() + "-" + record.getPosition();
    }
}
