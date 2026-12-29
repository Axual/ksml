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
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.errors.TopicExistsException;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * The compacted topic {@code <application id>-ksml-state}, where KSML keeps its own records, such as the marker of the
 * migration to KSML 2.0, see {@link StateRecords}. Every application gets it on its first start with this version that
 * passes the startup checks.
 * <p>
 * KSML creates it with the clients of the client supplier of Kafka Streams, so the security settings and the topic
 * pattern are the same, and with 1 partition, the replication factor and the {@code topic.} settings of Kafka Streams,
 * and {@code cleanup.policy=compact}. Whether it exists comes from the topic listing of the startup checks, not from
 * a consumer, which could create it with the broker defaults. The rules differ from the descriptor topic of the
 * Protobuf check, because a lost marker costs more than a lost descriptor: a policy other than exactly
 * {@code compact} stops the start, and the marker is written with {@code acks=all}.
 */
@Slf4j
final class KafkaStateTopic implements AutoCloseable {
    static final String TOPIC_SUFFIX = "-ksml-state";
    // The least time that a write may take, also when the checks used up the deadline. The producer of the startup checks
    // blocks in send() for at most this time too
    static final Duration WRITE_TIME = Duration.ofSeconds(10);

    private final StartupAdmin admin;
    private final Supplier<Consumer<byte[], byte[]>> consumerFactory;
    private final Supplier<Producer<byte[], byte[]>> producerFactory;
    private final KafkaDescriptorTopic.TopicSettings settings;
    private final String topic;
    private final String fullName;
    private Consumer<byte[], byte[]> consumer;
    private Producer<byte[], byte[]> producer;

    /**
     * @param admin           the admin calls of the startup checks
     * @param consumerFactory creates the consumer, with {@code read_committed} and without a consumer group
     * @param producerFactory creates the producer, with {@code acks=all}
     * @param settings        the settings of the topic when KSML creates it
     * @param topic           the name of the topic inside KSML: {@code <application id>-ksml-state}
     * @param fullName        the name of the topic in the cluster, as the topic pattern makes it, for messages
     */
    KafkaStateTopic(StartupAdmin admin, Supplier<Consumer<byte[], byte[]>> consumerFactory, Supplier<Producer<byte[], byte[]>> producerFactory,
                    KafkaDescriptorTopic.TopicSettings settings, String topic, String fullName) {
        this.admin = admin;
        this.consumerFactory = consumerFactory;
        this.producerFactory = producerFactory;
        this.settings = settings;
        this.topic = topic;
        this.fullName = fullName;
    }

    String topic() {
        return topic;
    }

    /** The name of the topic in the cluster, as the topic pattern makes it. */
    String fullName() {
        return fullName;
    }

    /**
     * Creates the topic when the listing doesn't have it. The startup checks call this only after all checks passed,
     * right before the marker is written, so a stop creates no topic. When it exists, also when another instance created
     * it at the same time, checks that its policy is exactly {@code compact}: {@code compact,delete} would remove the marker
     * once {@code retention.ms} has passed. When KSML can't read the configs, for example with the resolving admin
     * of Axual, which doesn't support {@code describeConfigs}, it warns and goes on.
     *
     * @param listed whether the topic listing has the topic
     */
    void prepare(boolean listed) {
        if (!listed && create()) return;
        checkPolicy();
    }

    // True when KSML created the topic, false when it exists already
    private boolean create() {
        final var configs = new HashMap<>(settings.configs());
        configs.put(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_COMPACT);
        final var newTopic = new NewTopic(topic, Optional.of(1), settings.replicationFactor()).configs(configs);
        try {
            admin.get(admin.admin().createTopics(List.of(newTopic)).all());
            log.info("Created the topic {}, where KSML keeps its own records, such as the marker of the migration to KSML 2.0", fullName);
            return true;
        } catch (TopicExistsException e) {
            return false;
        } catch (KafkaException e) {
            throw new ExecutionException("KSML could not create the topic '" + fullName + "', where it keeps the marker of the migration"
                    + " to KSML 2.0: " + e.getMessage() + ". Give the application the rights Create, Read and Write on the topic, or create"
                    + " it with 1 partition and cleanup.policy=compact.", e);
        }
    }

    /** Checks that the policy of the existing topic is exactly {@code compact}, see {@link #prepare(boolean)}. */
    void checkPolicy() {
        final var resource = new ConfigResource(ConfigResource.Type.TOPIC, topic);
        final String policy;
        try {
            final var config = admin.get(admin.admin().describeConfigs(List.of(resource)).all()).get(resource);
            final var entry = config != null ? config.get(TopicConfig.CLEANUP_POLICY_CONFIG) : null;
            if (entry == null || entry.value() == null) throw new KafkaException("the answer has no cleanup.policy");
            policy = entry.value();
        } catch (RuntimeException e) {
            log.warn("Could not read the configs of the topic {}, so KSML can't check that the marker of the migration to KSML 2.0 lasts there: {}."
                    + " Check by hand that the topic has cleanup.policy=compact, and not compact,delete or delete.", fullName, e.getMessage());
            return;
        }
        if (!TopicConfig.CLEANUP_POLICY_COMPACT.equals(policy.trim())) {
            throw new ExecutionException("The topic '" + fullName + "' has cleanup.policy=" + policy + ". KSML keeps the marker of the migration"
                    + " to KSML 2.0 there, and needs exactly cleanup.policy=compact: with delete the marker expires, and the startup checks"
                    + " would then take the state of this version for KSML 1.x state. Set cleanup.policy=compact on the topic and start again.");
        }
    }

    /**
     * Reads the whole topic: the last value of each key, without tombstones.
     *
     * @return the records
     */
    Map<String, byte[]> read() {
        final var result = new HashMap<String, byte[]>();
        try {
            final var partitions = admin.partitions(topic);
            if (partitions.isEmpty()) return result;
            final var beginnings = admin.earliest(partitions);
            final var ends = admin.latest(partitions);
            final var ranges = new ArrayList<TopicReader.Range>();
            for (final var partition : partitions) {
                ranges.add(new TopicReader.Range(partition, beginnings.getOrDefault(partition, 0L), ends.getOrDefault(partition, 0L)));
            }
            TopicReader.read(consumer(), ranges, admin.deadline(), TopicReader.NO_PROGRESS_LIMIT, consumerRecord -> {
                if (consumerRecord.key() == null) return false;
                final var key = new String(consumerRecord.key(), StandardCharsets.UTF_8);
                if (consumerRecord.value() == null) {
                    result.remove(key);
                } else {
                    result.put(key, consumerRecord.value());
                }
                return false;
            });
            return result;
        } catch (KafkaException | TopicReader.ReadFailure e) {
            throw new ExecutionException("KSML could not read the topic '" + fullName + "', where it keeps the marker of the migration to"
                    + " KSML 2.0: " + e.getMessage() + ". Check that KSML can reach Kafka and may read the topic; the next start tries again.", e);
        }
    }

    /**
     * Writes a record and waits for the ack of all in-sync replicas.
     *
     * @param key   the key
     * @param value the value
     */
    void write(String key, byte[] value) {
        try {
            // No flush(): it has no time limit, and waits without end for an ack with exactly_once_v2, which sets
            // delivery.timeout.ms to Integer.MAX_VALUE. The limit on get() is the only wait
            final var sent = producer().send(new ProducerRecord<>(topic, key.getBytes(StandardCharsets.UTF_8), value));
            sent.get(Math.max(WRITE_TIME.toMillis(), admin.deadline().remaining().toMillis()), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw writeFailed(key, e);
        } catch (java.util.concurrent.ExecutionException e) {
            throw writeFailed(key, e.getCause() != null ? e.getCause() : e);
        } catch (java.util.concurrent.TimeoutException | KafkaException e) {
            throw writeFailed(key, e);
        }
    }

    private ExecutionException writeFailed(String key, Throwable cause) {
        return new ExecutionException("KSML could not write the record '" + key + "' to the topic '" + fullName + "': " + cause.getMessage()
                + ". Kafka Streams did not start; the next start tries again.", cause);
    }

    private Consumer<byte[], byte[]> consumer() {
        if (consumer == null) consumer = consumerFactory.get();
        return consumer;
    }

    private Producer<byte[], byte[]> producer() {
        if (producer == null) producer = producerFactory.get();
        return producer;
    }

    @Override
    public void close() {
        close(consumer);
        // write() already waited for the ack, so don't wait again for a record that didn't get one
        if (producer != null) close(() -> producer.close(Duration.ZERO));
    }

    private static void close(AutoCloseable client) {
        if (client == null) return;
        try {
            client.close();
        } catch (Exception e) {
            log.debug("Could not close a client of the state topic: {}", e.getMessage());
        }
    }
}
