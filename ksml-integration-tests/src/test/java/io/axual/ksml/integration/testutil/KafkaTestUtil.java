package io.axual.ksml.integration.testutil;

/*-
 * ========================LICENSE_START=================================
 * KSML Integration Tests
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

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.LongDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.awaitility.Awaitility;

import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Topic and record helpers for integration tests that run KSML against the Kafka of {@link SharedKsmlInfra}.
 */
@Slf4j
public final class KafkaTestUtil {
    private KafkaTestUtil() {
    }

    /** Creates the topics that do not exist yet, with one partition each. */
    public static void createTopics(String bootstrapServers, Collection<String> topics) throws InterruptedException, ExecutionException {
        try (var admin = admin(bootstrapServers)) {
            final var existing = admin.listTopics().names().get();
            final var newTopics = topics.stream()
                    .filter(topic -> !existing.contains(topic))
                    .map(topic -> new NewTopic(topic, 1, (short) 1))
                    .toList();
            admin.createTopics(newTopics).all().get();
        }
    }

    /** The changelog topics of a Kafka Streams application. */
    public static Set<String> changelogTopics(String bootstrapServers, String applicationId) throws InterruptedException, ExecutionException {
        try (var admin = admin(bootstrapServers)) {
            return admin.listTopics().names().get().stream()
                    .filter(topic -> topic.startsWith(applicationId + "-") && topic.endsWith("-changelog"))
                    .collect(Collectors.toSet());
        }
    }

    /** A consumer of string keys and long values, which reads partition 0 of the topic from the start. */
    public static KafkaConsumer<String, Long> longValueConsumer(String bootstrapServers, String topic) {
        final var consumer = new KafkaConsumer<String, Long>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, LongDeserializer.class,
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"));
        consumer.assign(List.of(new TopicPartition(topic, 0)));
        return consumer;
    }

    /**
     * Reads records until the given number has arrived, and fails when fewer arrive within the timeout or more arrive
     * than expected. The last value per key goes into {@code values}.
     */
    public static <K, V> void readRecords(KafkaConsumer<K, V> consumer, Map<K, V> values, int expectedRecords, Duration timeout, String writer) {
        final var records = new AtomicInteger();
        Awaitility.await().atMost(timeout).pollInSameThread().untilAsserted(() -> {
            for (final var rec : consumer.poll(Duration.ofMillis(500))) {
                values.put(rec.key(), rec.value());
                records.incrementAndGet();
            }
            assertThat(records.get()).as("records written by " + writer).isGreaterThanOrEqualTo(expectedRecords);
        });
        log.info("Records after {}: {}", writer, values);
        assertThat(records.get()).as("records written by " + writer).isEqualTo(expectedRecords);
    }

    private static Admin admin(String bootstrapServers) {
        return Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers));
    }
}
