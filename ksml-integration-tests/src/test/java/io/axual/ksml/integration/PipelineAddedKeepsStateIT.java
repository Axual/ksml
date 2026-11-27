package io.axual.ksml.integration;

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

import io.axual.ksml.integration.testutil.KSMLRunnerTestUtil;
import io.axual.ksml.integration.testutil.KSMLRunnerTestUtil.KSMLRunnerWrapper;
import io.axual.ksml.integration.testutil.SharedKsmlInfra;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.LongDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The repro of AXPD-12452: a pipeline added above a pipeline with a {@code count} without a store keeps the state of
 * that {@code count}. Version 1 of the definition counts clicks; version 2 adds pipeline {@code count_pages} above
 * it. Both versions run with this KSML version on the same state directory and topics, one after the other.
 * <p>
 * Before AXPD-12452 the store of {@code count_clicks} was named by Kafka Streams' counter
 * ({@code KSTREAM-AGGREGATE-STATE-STORE-<n>}), which the added pipeline moved, so the counts started again at zero.
 */
@Slf4j
class PipelineAddedKeepsStateIT {
    private static final String RESOURCES = "/pipeline-added";
    private static final String RUNNER_CONFIG = "ksml-runner.yaml";
    private static final String DEFINITION = "processor.yaml";
    private static final String APPLICATION_ID = "io.ksml.pipeline.added.test";
    private static final String CLICKS_TOPIC = "pipeline_added_clicks";
    private static final String CLICK_COUNTS_TOPIC = "pipeline_added_click_counts";
    private static final List<String> TOPICS = List.of(CLICKS_TOPIC, "pipeline_added_pages", CLICK_COUNTS_TOPIC, "pipeline_added_page_counts");
    private static final List<String> CLICKS = List.of("a", "a", "b");
    private static final Duration OUTPUT_TIMEOUT = Duration.ofSeconds(90);

    @TempDir
    Path workDirectory;

    private KSMLRunnerWrapper runner;

    @AfterEach
    void cleanUp() {
        if (runner != null) runner.stop();
    }

    @Test
    void addedPipelineKeepsCountOfExistingPipeline() throws Exception {
        final var bootstrapServers = SharedKsmlInfra.kafka().getBootstrapServers();
        createTopics(bootstrapServers);

        try (var consumer = clickCountsConsumer(bootstrapServers)) {
            final var counts = new LinkedHashMap<String, Long>();

            // Version 1 counts the first clicks
            produceClicks(bootstrapServers);
            run(bootstrapServers, "count-clicks-v1.yaml", consumer, counts, CLICKS.size());
            assertThat(counts).as("counts of version 1").containsExactly(Map.entry("a", 2L), Map.entry("b", 1L));

            // Version 2 adds count_pages above count_clicks and counts the same clicks again
            produceClicks(bootstrapServers);
            run(bootstrapServers, "count-clicks-v2.yaml", consumer, counts, CLICKS.size());
            assertThat(counts).as("counts of version 2, which go on from those of version 1").containsExactly(Map.entry("a", 4L), Map.entry("b", 2L));
        }

        // count_clicks kept its changelog; count_pages got its own
        assertThat(changelogTopics(bootstrapServers)).as("changelog topics of the application").containsExactlyInAnyOrder(
                APPLICATION_ID + "-processor_count_clicks_count-changelog",
                APPLICATION_ID + "-processor_count_pages_count-changelog");
    }

    /**
     * Runs a version of the definition until it has written the given number of counts, and stops it with SIGTERM, so
     * Kafka Streams commits the offsets and writes its state. The last count per key goes into {@code counts}.
     */
    private void run(String bootstrapServers, String definition, KafkaConsumer<String, Long> consumer,
                     Map<String, Long> counts, int expectedRecords) throws Exception {
        KSMLRunnerTestUtil.prepareTestEnvironment(workDirectory, RESOURCES, new String[]{RUNNER_CONFIG}, bootstrapServers, null, null);
        try (var in = getClass().getResourceAsStream(RESOURCES + "/" + definition)) {
            assertThat(in).as(definition).isNotNull();
            Files.write(workDirectory.resolve(DEFINITION), in.readAllBytes());
        }
        runner = new KSMLRunnerWrapper(workDirectory.resolve(RUNNER_CONFIG), Map.of());
        runner.start();

        final long deadline = System.currentTimeMillis() + OUTPUT_TIMEOUT.toMillis();
        int records = 0;
        while (records < expectedRecords && System.currentTimeMillis() < deadline) {
            for (final var rec : consumer.poll(Duration.ofMillis(500))) {
                counts.put(rec.key(), rec.value());
                records++;
            }
        }
        log.info("Counts after {}: {}", definition, counts);
        assertThat(records).as("counts written by " + definition).isEqualTo(expectedRecords);

        assertThat(runner.terminate(Duration.ofSeconds(60))).as("exit code of " + definition + " after SIGTERM").contains(143);
        runner = null;
    }

    private static void createTopics(String bootstrapServers) throws Exception {
        try (var admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers))) {
            final var existing = admin.listTopics().names().get();
            final var topics = TOPICS.stream()
                    .filter(topic -> !existing.contains(topic))
                    .map(topic -> new NewTopic(topic, 1, (short) 1))
                    .toList();
            admin.createTopics(topics).all().get();
        }
    }

    private static void produceClicks(String bootstrapServers) {
        try (var producer = new KafkaProducer<String, String>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class))) {
            CLICKS.forEach(key -> producer.send(new ProducerRecord<>(CLICKS_TOPIC, key, "click")));
            producer.flush();
        }
    }

    private static KafkaConsumer<String, Long> clickCountsConsumer(String bootstrapServers) {
        final var consumer = new KafkaConsumer<String, Long>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, LongDeserializer.class,
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"));
        consumer.assign(List.of(new TopicPartition(CLICK_COUNTS_TOPIC, 0)));
        return consumer;
    }

    private static Set<String> changelogTopics(String bootstrapServers) throws Exception {
        try (var admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers))) {
            return admin.listTopics().names().get().stream()
                    .filter(topic -> topic.startsWith(APPLICATION_ID + "-") && topic.endsWith("-changelog"))
                    .collect(Collectors.toSet());
        }
    }
}
