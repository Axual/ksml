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
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.LongDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.assertj.core.api.SoftAssertions;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.containers.BindMode;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.output.Slf4jLogConsumer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The migration procedure for stores that KSML 1.x left unnamed (AXPD-12452): KSML 1.x counts without a store, in
 * a plain, a tumbling window and a session window {@code count}, and names the stores
 * {@code KSTREAM-AGGREGATE-STATE-STORE-<n>}. This version runs the same definition with those names set as
 * {@code store.name}, without the local state of KSML 1.x, and goes on counting from the changelogs.
 */
@Slf4j
class UnnamedStoreMigrationUpgradeIT {
    private static final String KSML_1X_IMAGE = "registry.axual.io/opensource/images/axual/ksml:1.3.2";
    private static final String RESOURCES = "/unnamed-store-migration";
    private static final String RUNNER_CONFIG = "ksml-runner.yaml";
    private static final String DEFINITION = "processor.yaml";
    private static final String APPLICATION_ID = "io.ksml.unnamed.store.migration.test";
    private static final String CLICKS_TOPIC = "unnamed_migration_clicks";
    private static final String COUNTS_TOPIC = "unnamed_migration_counts";
    // The stores of KSML 1.3.2 by processor, as its startup log shows them; processor-pinned.yaml sets these names
    private static final List<String> KSML_1X_PROCESSORS = List.of(
            "Processor: processor_step2 (stores: [KSTREAM-AGGREGATE-STATE-STORE-0000000001])",
            "Processor: processor_step3 (stores: [KSTREAM-AGGREGATE-STATE-STORE-0000000005])",
            "Processor: processor_step3_001 (stores: [KSTREAM-AGGREGATE-STATE-STORE-0000000009])");
    private static final Set<String> KSML_1X_STORES = Set.of(
            "KSTREAM-AGGREGATE-STATE-STORE-0000000001",
            "KSTREAM-AGGREGATE-STATE-STORE-0000000005",
            "KSTREAM-AGGREGATE-STATE-STORE-0000000009");
    private static final Duration OUTPUT_TIMEOUT = Duration.ofSeconds(90);
    private static final Duration PROCESSING_TIMEOUT = Duration.ofMinutes(2);

    @TempDir
    Path workDirectory;

    private KSMLRunnerWrapper runner;

    @AfterEach
    void cleanUp() {
        if (runner != null) runner.stop();
    }

    @Test
    void storesNamedAsInKsml1KeepTheirState() throws Exception {
        final var bootstrapServers = SharedKsmlInfra.kafka().getBootstrapServers();
        createTopics(bootstrapServers);
        // All clicks fall in one tumbling window and one session per key
        final long windowStart = System.currentTimeMillis() / 60_000 * 60_000;

        try (var consumer = countsConsumer(bootstrapServers)) {
            final var counts = new TreeMap<String, Long>();

            // KSML 1.x counts a, a, b: three counts per pipeline (a session that grows also writes a tombstone, which
            // the definition filters out)
            produceClicks(bootstrapServers, windowStart, "a", "a", "b");
            final var ksml1Log = runKsml1(bootstrapServers, consumer, counts, 9);
            assertThat(counts).as("counts of KSML 1.x").containsExactlyEntriesOf(new TreeMap<>(Map.of(
                    "count:a", 2L, "count:b", 1L, "tumbling:a", 2L, "tumbling:b", 1L, "session:a", 2L, "session:b", 1L)));

            // This version counts a, b more, with the 1.x names set, from the changelogs only
            produceClicks(bootstrapServers, windowStart + 3_000, "a", "b");
            runThisVersion(bootstrapServers, consumer, counts, 6);

            final var softly = new SoftAssertions();
            for (final var processor : KSML_1X_PROCESSORS) {
                softly.assertThat(ksml1Log).as("startup log of KSML 1.x").contains(processor);
            }
            softly.assertThat(counts).as("counts of this version, which go on from those of KSML 1.x").containsExactlyEntriesOf(new TreeMap<>(Map.of(
                    "count:a", 3L, "count:b", 2L, "tumbling:a", 3L, "tumbling:b", 2L, "session:a", 3L, "session:b", 2L)));
            softly.assertThat(changelogTopics(bootstrapServers)).as("changelog topics of the application")
                    .containsExactlyInAnyOrderElementsOf(KSML_1X_STORES.stream().map(UnnamedStoreMigrationUpgradeIT::changelog).toList());
            softly.assertAll();
        }
    }

    /**
     * Runs KSML 1.x on {@code processor-1x.yaml} until it has written the given number of counts, its changelogs and
     * its offsets, and stops it; returns its log. Its state directory stays in the container, so this version has
     * only the changelogs.
     */
    private String runKsml1(String bootstrapServers, KafkaConsumer<String, Long> consumer, Map<String, Long> counts, int expectedRecords) throws Exception {
        copyResource(RUNNER_CONFIG, RUNNER_CONFIG);
        copyResource("processor-1x.yaml", DEFINITION);
        final var config = workDirectory.resolve(RUNNER_CONFIG);
        Files.writeString(config, Files.readString(config).replace("storageDirectory: /ksml/state", "storageDirectory: /tmp/ksml-state"));
        // On Linux, the image user (1024) can't read the work directory. So KSML 1.x runs as the user of the test, in
        // group 0 like the image user, as in WindowStoreUpgradeIT. The image sets no HOME, and an unknown user gets "/".
        final var hostUser = Files.getAttribute(workDirectory, "unix:uid") + ":0";
        try (var ksml1 = new GenericContainer<>(DockerImageName.parse(KSML_1X_IMAGE))
                .withCreateContainerCmdModifier(cmd -> cmd.withUser(hostUser))
                .withEnv("HOME", "/home/ksml")
                .withNetwork(SharedKsmlInfra.network())
                .withFileSystemBind(workDirectory.toString(), "/ksml", BindMode.READ_ONLY)
                .withWorkingDirectory("/ksml")
                .withCommand("/ksml/" + RUNNER_CONFIG)
                .withLogConsumer(new Slf4jLogConsumer(log).withPrefix("ksml-1.3.2"))
                .waitingFor(Wait.forLogMessage(".*to new state 'RUNNING'.*", 1)
                        .withStartupTimeout(Duration.ofMinutes(2)))) {
            ksml1.start();
            readCounts(consumer, counts, expectedRecords, "KSML 1.x");
            // KSML 1.3.2 doesn't wait for Kafka Streams to close when it stops, so wait for its commits first
            waitForCommits(bootstrapServers);
            final var ksml1Log = ksml1.getLogs();
            ksml1.getDockerClient().stopContainerCmd(ksml1.getContainerId()).withTimeout(60).exec();
            return ksml1Log;
        }
    }

    /** Runs this version on {@code processor-pinned.yaml} until it has written the given number of counts, and stops it. */
    private void runThisVersion(String bootstrapServers, KafkaConsumer<String, Long> consumer, Map<String, Long> counts, int expectedRecords) throws Exception {
        KSMLRunnerTestUtil.prepareTestEnvironment(workDirectory, RESOURCES, new String[]{RUNNER_CONFIG}, bootstrapServers, null, null);
        copyResource("processor-pinned.yaml", DEFINITION);
        runner = new KSMLRunnerWrapper(workDirectory.resolve(RUNNER_CONFIG), Map.of());
        runner.start();
        readCounts(consumer, counts, expectedRecords, "this version");
        assertThat(runner.terminate(Duration.ofSeconds(60))).as("exit code of this version after SIGTERM").contains(143);
        runner = null;
    }

    private void copyResource(String resource, String file) throws IOException {
        try (var in = getClass().getResourceAsStream(RESOURCES + "/" + resource)) {
            assertThat(in).as(resource).isNotNull();
            Files.write(workDirectory.resolve(file), in.readAllBytes());
        }
    }

    /** Reads the given number of counts from the output topic; the last count per key goes into {@code counts}. */
    private static void readCounts(KafkaConsumer<String, Long> consumer, Map<String, Long> counts, int expectedRecords, String writer) {
        final long deadline = System.currentTimeMillis() + OUTPUT_TIMEOUT.toMillis();
        int records = 0;
        while (records < expectedRecords && System.currentTimeMillis() < deadline) {
            for (final var rec : consumer.poll(Duration.ofMillis(500))) {
                counts.put(rec.key(), rec.value());
                records++;
            }
        }
        log.info("Counts after {}: {}", writer, counts);
        assertThat(records).as("counts written by " + writer).isEqualTo(expectedRecords);
    }

    /** Waits until KSML 1.x has committed every click and written every count to the changelogs. */
    private static void waitForCommits(String bootstrapServers) {
        final var clicks = new TopicPartition(CLICKS_TOPIC, 0);
        try (var admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers))) {
            Awaitility.await().atMost(PROCESSING_TIMEOUT).pollInterval(Duration.ofSeconds(1)).until(() -> {
                final var committed = admin.listConsumerGroupOffsets(APPLICATION_ID).partitionsToOffsetAndMetadata().get().get(clicks);
                if (committed == null || committed.offset() < 3) return false;
                for (final var store : KSML_1X_STORES) {
                    if (endOffset(admin, changelog(store)) < 3) return false;
                }
                return true;
            });
        }
    }

    /** The end offset of partition 0 of a topic, or 0 while the topic does not exist. */
    private static long endOffset(Admin admin, String topic) throws InterruptedException {
        final var partition = new TopicPartition(topic, 0);
        try {
            return admin.listOffsets(Map.of(partition, OffsetSpec.latest())).all().get().get(partition).offset();
        } catch (ExecutionException _) {
            return 0;
        }
    }

    private static String changelog(String store) {
        return APPLICATION_ID + "-" + store + "-changelog";
    }

    private static void createTopics(String bootstrapServers) throws Exception {
        try (var admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers))) {
            final var existing = admin.listTopics().names().get();
            final var topics = List.of(CLICKS_TOPIC, COUNTS_TOPIC).stream()
                    .filter(topic -> !existing.contains(topic))
                    .map(topic -> new NewTopic(topic, 1, (short) 1))
                    .toList();
            admin.createTopics(topics).all().get();
        }
    }

    /** Produces clicks for the given keys, one second apart from the given timestamp. */
    private static void produceClicks(String bootstrapServers, long timestamp, String... keys) {
        try (var producer = new KafkaProducer<String, String>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class))) {
            for (int i = 0; i < keys.length; i++) {
                producer.send(new ProducerRecord<>(CLICKS_TOPIC, null, timestamp + i * 1_000L, keys[i], "click"));
            }
            producer.flush();
        }
    }

    private static KafkaConsumer<String, Long> countsConsumer(String bootstrapServers) {
        final var consumer = new KafkaConsumer<String, Long>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, LongDeserializer.class,
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"));
        consumer.assign(List.of(new TopicPartition(COUNTS_TOPIC, 0)));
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
