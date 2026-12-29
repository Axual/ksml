package io.axual.ksml.runner.backend;

/*-
 * ========================LICENSE_START=================================
 * KSML Runner
 * %%
 * Copyright (C) 2021 - 2026 Axual B.V.
 * %%
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 * =========================LICENSE_END==================================
 */

import io.axual.ksml.exception.ExecutionException;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * The Kafka side of {@link ProtobufDescriptorTopicCheck}, with the clients of the client supplier of Kafka Streams, so
 * it has the same security settings and topic pattern. Every failure stops the start with the reason. Each call takes
 * the time that is left of the startup checks.
 */
@Slf4j
final class KafkaDescriptorTopic implements ProtobufDescriptorTopicCheck.DescriptorTopic {
    private static final String CREATE = "create";
    private static final String READ = "read";
    private static final String WRITE = "write to";

    /**
     * The settings of the topic when KSML creates it.
     *
     * @param replicationFactor the replication factor, or empty for the default of the broker
     * @param configs           the topic configs, to which KSML adds {@code cleanup.policy=compact}
     */
    record TopicSettings(Optional<Short> replicationFactor, Map<String, String> configs) {
    }

    private final Supplier<Admin> adminFactory;
    private final Supplier<Consumer<byte[], byte[]>> consumerFactory;
    private final Supplier<Producer<byte[], byte[]>> producerFactory;
    private final TopicSettings settings;
    private final StartupDeadline deadline;
    private Admin admin;
    private Consumer<byte[], byte[]> consumer;
    private Producer<byte[], byte[]> producer;

    KafkaDescriptorTopic(Supplier<Admin> adminFactory, Supplier<Consumer<byte[], byte[]>> consumerFactory,
                         Supplier<Producer<byte[], byte[]>> producerFactory, TopicSettings settings, StartupDeadline deadline) {
        this.adminFactory = adminFactory;
        this.consumerFactory = consumerFactory;
        this.producerFactory = producerFactory;
        this.settings = settings;
        this.deadline = deadline;
    }

    @Override
    public void create(String topic) {
        try {
            if (exists(topic)) {
                warnWhenNotCompacted(topic);
                return;
            }
            final var configs = new HashMap<>(settings.configs());
            configs.put(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_COMPACT);
            final var newTopic = new NewTopic(topic, Optional.of(1), settings.replicationFactor()).configs(configs);
            admin().createTopics(List.of(newTopic)).all().get(timeLeft(), TimeUnit.MILLISECONDS);
            log.info("Created the topic {}, where KSML keeps the Protobuf descriptors of its state", topic);
        } catch (java.util.concurrent.ExecutionException e) {
            if (e.getCause() instanceof TopicExistsException) return;
            throw failed(CREATE, topic, e.getCause() != null ? e.getCause() : e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw failed(CREATE, topic, e);
        } catch (java.util.concurrent.TimeoutException | KafkaException e) {
            throw failed(CREATE, topic, e);
        }
    }

    // Without compaction the descriptors expire, and the check then lets every change through. Only a warning, so a
    // failure here never stops the start: the resolving admin of Axual does not support describeConfigs, for example
    private void warnWhenNotCompacted(String topic) throws InterruptedException {
        final var resource = new ConfigResource(ConfigResource.Type.TOPIC, topic);
        try {
            final var policy = admin().describeConfigs(List.of(resource)).all().get(timeLeft(), TimeUnit.MILLISECONDS)
                    .get(resource).get(TopicConfig.CLEANUP_POLICY_CONFIG);
            if (policy != null && !policy.value().contains(TopicConfig.CLEANUP_POLICY_COMPACT)) {
                log.warn("The topic {} has cleanup.policy={}. KSML needs cleanup.policy=compact there, otherwise it loses the"
                        + " Protobuf descriptors of its state and can not check a changed .proto", topic, policy.value());
            }
        } catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException | RuntimeException e) {
            log.debug("Could not read the configs of the topic {}", topic, e);
        }
    }

    private boolean exists(String topic) throws InterruptedException, java.util.concurrent.ExecutionException, java.util.concurrent.TimeoutException {
        try {
            admin().describeTopics(List.of(topic)).allTopicNames().get(timeLeft(), TimeUnit.MILLISECONDS);
            return true;
        } catch (java.util.concurrent.ExecutionException e) {
            if (e.getCause() instanceof UnknownTopicOrPartitionException) return false;
            throw e;
        }
    }

    @Override
    public Map<String, byte[]> read(String topic) {
        try {
            final var until = deadline.endNanos();
            final var partitions = partitions(topic, until);
            final var result = new HashMap<String, byte[]>();
            if (partitions.isEmpty()) return result;
            final var unread = new HashMap<TopicPartition, Long>();
            consumer().endOffsets(partitions, remaining(until)).forEach((partition, end) -> {
                if (end != null && end > 0) unread.put(partition, end);
            });
            consumer().assign(partitions);
            consumer().seekToBeginning(partitions);
            // Ask the position, so a partition whose records are all removed by compaction is read too
            for (final var partition : List.copyOf(unread.keySet())) {
                if (consumer().position(partition, remaining(until)) >= unread.get(partition)) unread.remove(partition);
            }
            while (!unread.isEmpty()) {
                final var left = remaining(until);
                if (left.isZero()) throw new TimeoutException("the topic was not read within " + deadline.describe());
                for (final var consumerRecord : consumer().poll(left)) {
                    if (consumerRecord.key() == null) continue;
                    final var key = new String(consumerRecord.key(), StandardCharsets.UTF_8);
                    if (consumerRecord.value() == null) {
                        result.remove(key);
                    } else {
                        result.put(key, consumerRecord.value());
                    }
                }
                for (final var partition : List.copyOf(unread.keySet())) {
                    if (consumer().position(partition, remaining(until)) >= unread.get(partition)) unread.remove(partition);
                }
            }
            return result;
        } catch (KafkaException e) {
            throw failed(READ, topic, e);
        }
    }

    @Override
    public boolean hasRecords(String topic) {
        try {
            final var until = deadline.endNanos();
            final var partitions = partitions(topic, until);
            if (partitions.isEmpty()) return false;
            final var beginnings = consumer().beginningOffsets(partitions, remaining(until));
            final var ends = consumer().endOffsets(partitions, remaining(until));
            return partitions.stream().anyMatch(partition -> {
                final var beginning = beginnings.get(partition);
                final var end = ends.get(partition);
                return beginning == null || end == null || end > beginning;
            });
        } catch (KafkaException e) {
            throw new ExecutionException("KSML could not check whether topic " + topic + " has records: " + e.getMessage(), e);
        }
    }

    @Override
    public void write(String topic, Map<String, byte[]> records) {
        final var sent = new ArrayList<Future<RecordMetadata>>();
        try {
            // No flush(): it has no time limit, and with exactly_once_v2 it waits without end for an ack
            records.forEach((key, value) -> sent.add(producer().send(new ProducerRecord<>(topic, key.getBytes(StandardCharsets.UTF_8), value))));
            for (final var future : sent) future.get(writeTime(), TimeUnit.MILLISECONDS);
        } catch (java.util.concurrent.ExecutionException e) {
            throw failed(WRITE, topic, e.getCause() != null ? e.getCause() : e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw failed(WRITE, topic, e);
        } catch (java.util.concurrent.TimeoutException | KafkaException e) {
            throw failed(WRITE, topic, e);
        }
    }

    @Override
    public void close() {
        close(admin);
        close(consumer);
        // write() already waited for the acks, so don't wait again for a record that didn't get one
        if (producer != null) close(() -> producer.close(Duration.ZERO));
    }

    private List<TopicPartition> partitions(String topic, long end) {
        final var infos = consumer().partitionsFor(topic, remaining(end));
        if (infos == null) return List.of();
        return infos.stream().map(info -> new TopicPartition(topic, info.partition())).toList();
    }

    private Admin admin() {
        if (admin == null) admin = adminFactory.get();
        return admin;
    }

    private Consumer<byte[], byte[]> consumer() {
        if (consumer == null) consumer = consumerFactory.get();
        return consumer;
    }

    private Producer<byte[], byte[]> producer() {
        if (producer == null) producer = producerFactory.get();
        return producer;
    }

    private static Duration remaining(long end) {
        return Duration.ofNanos(Math.max(0, end - System.nanoTime()));
    }

    // The time left of the startup checks, in ms, for a Kafka future
    private long timeLeft() {
        return deadline.remaining().toMillis();
    }

    // The time for an ack, in ms: like the marker write, at least WRITE_TIME, also when the checks used up the deadline
    private long writeTime() {
        return Math.max(KafkaStateTopic.WRITE_TIME.toMillis(), timeLeft());
    }

    private static void close(AutoCloseable client) {
        if (client == null) return;
        try {
            client.close();
        } catch (Exception e) {
            log.debug("Could not close a client of the Protobuf descriptor check: {}", e.getMessage());
        }
    }

    private static ExecutionException failed(String action, String topic, Throwable cause) {
        return new ExecutionException("KSML could not " + action + " topic " + topic + ", where it keeps the Protobuf descriptors"
                + " of its state: " + cause.getMessage(), cause);
    }
}
