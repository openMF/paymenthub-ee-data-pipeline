/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Zeebe Community License 1.0. You may not use this file
 * except in compliance with the Zeebe Community License 1.0.
 */
package org.mifos.phee.kafkastreamer.exporter;

import io.prometheus.client.Counter;
import io.prometheus.client.Histogram;

public class KafkaExporterMetrics {

    private static final Histogram FLUSH_DURATION =
            Histogram.build()
                    .namespace("phee_exporter") // fixed: a random ID made a new metric name on every start (PHEE-546)
                    .name("flush_duration_seconds")
                    .help("Flush duration of bulk exporters in seconds")
                    .labelNames("partition")
                    .register();

    private static final Histogram BULK_SIZE =
            Histogram.build()
                    .namespace("phee_exporter") // fixed: a random ID made a new metric name on every start (PHEE-546)
                    .name("bulk_size")
                    .help("Records delivered to Kafka per flush")
                    .buckets(10, 100, 1_000, 10_000, 100_000)
                    .labelNames("partition")
                    .register();

    private static final Counter DROPPED =
            Counter.build()
                    .namespace("phee_exporter")
                    .name("dropped_total")
                    .help("Records Kafka can never take (too large, unserialisable), dropped")
                    .labelNames("partition")
                    .register();

    private final String partitionIdLabel;

    public KafkaExporterMetrics(final int partitionId) {
        this.partitionIdLabel = String.valueOf(partitionId);
    }

    public Histogram.Timer measureFlushDuration() {
        return FLUSH_DURATION.labels(partitionIdLabel).startTimer();
    }

    public void recordDropped() {
        DROPPED.labels(partitionIdLabel).inc();
    }

    public void recordBulkSize(final int bulkSize) {
        BULK_SIZE.labels(partitionIdLabel).observe(bulkSize);
    }
}
