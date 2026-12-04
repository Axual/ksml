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
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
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
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ExecutionException;

import static io.axual.ksml.integration.testutil.KafkaTestUtil.changelogTopics;
import static io.axual.ksml.integration.testutil.KafkaTestUtil.createTopics;
import static io.axual.ksml.integration.testutil.KafkaTestUtil.longValueConsumer;
import static io.axual.ksml.integration.testutil.KafkaTestUtil.readRecords;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The migration procedure for stores that KSML 1.x left unnamed (AXPD-12452): KSML 1.x counts without a store, in
 * a plain, a tumbling window and a session window {@code count}, and names the stores
 * {@code KSTREAM-AGGREGATE-STATE-STORE-<n>}. This version runs the same definition with those names set as
 * {@code store.name}, without the local state of KSML 1.x, and goes on counting from the changelogs. It also checks
 * the other 1.x names that the first-start check looks for in the startup log of KSML 1.x.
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
    // processor-1x-names.yaml runs with its own application id, so its changelogs don't count for the other test
    private static final String NAMES_APPLICATION_ID = "io.ksml.unnamed.store.names.test";
    private static final List<String> NAMES_TOPICS = List.of("unnamed_names_pages", "unnamed_names_page_counts",
            "unnamed_names_orders", "unnamed_names_enriched_orders", "unnamed_names_customers");
    // processor-1x-suppress.yaml runs with its own application id, with the buffer store that KSML 1.x named
    private static final String SUPPRESS_APPLICATION_ID = "io.ksml.unnamed.store.suppress.test";
    private static final List<String> SUPPRESS_TOPICS = List.of("unnamed_suppress_clicks", "unnamed_suppress_counts");
    private static final String KSML1_SUPPRESS_STORE = "processor_pipelines_windowed_via_step4_suppress-store";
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
        createTopics(bootstrapServers, List.of(CLICKS_TOPIC, COUNTS_TOPIC));
        // All clicks fall in one tumbling window and one session per key
        final long windowStart = System.currentTimeMillis() / 60_000 * 60_000;

        try (var consumer = longValueConsumer(bootstrapServers, COUNTS_TOPIC)) {
            final var counts = new TreeMap<String, Long>();

            // KSML 1.x counts a, a, b: three counts per pipeline (a session that grows also writes a tombstone, which
            // the definition filters out)
            produceClicks(bootstrapServers, windowStart, "a", "a", "b");
            final var ksml1Log = runKsml1(bootstrapServers, consumer, counts, 9);
            assertThat(counts).as("counts of KSML 1.x").containsExactlyEntriesOf(new TreeMap<>(Map.of(
                    "count:a", 2L, "count:b", 1L, "tumbling:a", 2L, "tumbling:b", 1L, "session:a", 2L, "session:b", 1L)));

            // This version without the 1.x names has only the changelogs, as on a new pod. It finds them unused and
            // stops before Kafka Streams starts, so it counts nothing
            produceClicks(bootstrapServers, windowStart + 3_000, "a", "b");
            final var unpinned = runThisVersionUnpinned();
            readRecords(consumer, counts, 0, OUTPUT_TIMEOUT, "this version without the 1.x names");

            // This version counts a, b more, with the 1.x names set, from the changelogs only
            runThisVersion(bootstrapServers, consumer, counts, 6);

            final var softly = new SoftAssertions();
            // KSMLRunner returns 1 for every failure, so the output shows that the check stopped it; that it wrote no
            // counts above shows it stopped before Kafka Streams started
            softly.assertThat(unpinned.exitCode()).as("exit code of this version without the 1.x names").contains(1);
            for (final var store : KSML_1X_STORES) {
                softly.assertThat(unpinned.output()).as("output of this version without the 1.x names")
                        .contains("Store '" + store + "' has the changelog topic '" + changelog(store) + "', but no step uses it.");
            }
            for (final var processor : KSML_1X_PROCESSORS) {
                softly.assertThat(ksml1Log).as("startup log of KSML 1.x").contains(processor);
            }
            softly.assertThat(counts).as("counts of this version, which go on from those of KSML 1.x").containsExactlyEntriesOf(new TreeMap<>(Map.of(
                    "count:a", 3L, "count:b", 2L, "tumbling:a", 3L, "tumbling:b", 2L, "session:a", 3L, "session:b", 2L)));
            softly.assertThat(changelogTopics(bootstrapServers, APPLICATION_ID)).as("changelog topics of the application")
                    .containsExactlyInAnyOrderElementsOf(KSML_1X_STORES.stream().map(UnnamedStoreMigrationUpgradeIT::changelog).toList());
            softly.assertAll();
        }
    }

    /**
     * The first-start check finds 1.x local state under the names that KSML 1.x gave a store declared without a name
     * ({@code step2}, {@code StateStoreDefinition.ksml1Name}) and the subscription store of a foreign-key join without
     * a name: ({@code StoreUpgrade.KSML1_SUBSCRIPTION_STORE_NAME}). The startup log of KSML 1.3.2 shows these names.
     */
    @Test
    void ksml1NamesOfDeclaredAndSubscriptionStores() throws Exception {
        createTopics(SharedKsmlInfra.kafka().getBootstrapServers(), NAMES_TOPICS);
        copyResource(RUNNER_CONFIG, RUNNER_CONFIG);
        copyResource("processor-1x-names.yaml", DEFINITION);
        replaceInRunnerConfig("application.id: " + APPLICATION_ID, "application.id: " + NAMES_APPLICATION_ID);

        try (var ksml1 = ksml1Container()) {
            ksml1.start();
            assertThat(ksml1.getLogs()).as("startup log of KSML 1.x")
                    .contains("Processor: processor_step2 (stores: [step2])")
                    .contains("(stores: [processor_step2_001-subscription-store])");
        }
    }

    /**
     * The first-start check finds the changelog topic of the buffer store of a suppress without a name:, under the
     * name that KSML 1.x gave it ({@code StoreUpgrade.KSML1_SUPPRESS_STORE_NAME}), with an empty state directory. It
     * stops the start until the suppress gets its 1.x name.
     */
    @Test
    void ksml1SuppressBufferStopsTheStartUntilNamed() throws Exception {
        createTopics(SharedKsmlInfra.kafka().getBootstrapServers(), SUPPRESS_TOPICS);
        copyResource(RUNNER_CONFIG, RUNNER_CONFIG);
        copyResource("processor-1x-suppress.yaml", DEFINITION);
        replaceInRunnerConfig("application.id: " + APPLICATION_ID, "application.id: " + SUPPRESS_APPLICATION_ID);

        // Kafka Streams creates the changelog topics before it runs
        final String ksml1Log;
        try (var ksml1 = ksml1Container()) {
            ksml1.start();
            ksml1Log = ksml1.getLogs();
        }
        final var unpinned = runThisVersionUntilExit("processor-1x-suppress.yaml", SUPPRESS_APPLICATION_ID, Duration.ofSeconds(60));
        final var pinned = runThisVersionUntilExit("processor-suppress-pinned.yaml", SUPPRESS_APPLICATION_ID, Duration.ofSeconds(20));
        final var suppressChangelog = SUPPRESS_APPLICATION_ID + "-" + KSML1_SUPPRESS_STORE + "-changelog";

        final var softly = new SoftAssertions();
        softly.assertThat(ksml1Log).as("startup log of KSML 1.x").contains("(stores: [" + KSML1_SUPPRESS_STORE + "])");
        softly.assertThat(changelogTopics(SharedKsmlInfra.kafka().getBootstrapServers(), SUPPRESS_APPLICATION_ID)).as("changelog topics of KSML 1.x")
                .contains(suppressChangelog);
        softly.assertThat(unpinned.exitCode()).as("exit code of this version without the 1.x name").contains(1);
        // KSMLRunner returns 1 for every failure, so the output shows that the check stopped it
        softly.assertThat(unpinned.output()).as("output of this version without the 1.x name")
                .contains("Store '" + KSML1_SUPPRESS_STORE + "' has the changelog topic '" + suppressChangelog + "', but no step uses it.")
                .contains("Set 'name: pipelines_windowed_via_step4_suppress' on the suppress step");
        softly.assertThat(pinned.exitCode()).as("this version with the 1.x name still runs").isEmpty();
        softly.assertAll();
    }

    /**
     * Runs this version on the definition with the application id, on an empty state directory, and returns its exit
     * code, or nothing when it still runs after the timeout, with its output. Stops it then.
     */
    private Run runThisVersionUntilExit(String definition, String applicationId, Duration timeout) throws Exception {
        deleteRecursively(workDirectory.resolve("state"));
        KSMLRunnerTestUtil.prepareTestEnvironment(workDirectory, RESOURCES, new String[]{RUNNER_CONFIG}, SharedKsmlInfra.kafka().getBootstrapServers(), null, null);
        replaceInRunnerConfig("application.id: " + APPLICATION_ID, "application.id: " + applicationId);
        copyResource(definition, DEFINITION);
        return runUntilExit(timeout);
    }

    // The exit code of a run of this version, or nothing when it still ran at the timeout, and what it wrote
    private record Run(Optional<Integer> exitCode, String output) {
    }

    /**
     * Runs this version on the runner config and definition in the work directory until it exits or the timeout
     * passes, and stops it then. Its output goes to a file, which the test log shows afterwards.
     */
    private Run runUntilExit(Duration timeout) throws Exception {
        final var outputFile = workDirectory.resolve("runner-output.log");
        Files.deleteIfExists(outputFile);
        runner = new KSMLRunnerWrapper(workDirectory.resolve(RUNNER_CONFIG), Map.of(), outputFile);
        runner.start();
        final var exitCode = runner.waitForExit(timeout);
        // Does nothing when KSML stopped by itself; stops it when it still runs
        runner.stop();
        runner = null;
        final var output = Files.readString(outputFile);
        log.info("Output of this version:\n{}", output);
        return new Run(exitCode, output);
    }

    private static void deleteRecursively(Path path) throws IOException {
        if (!Files.exists(path)) return;
        try (var paths = Files.walk(path)) {
            for (final var file : paths.sorted(Comparator.reverseOrder()).toList()) {
                Files.delete(file);
            }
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
        try (var ksml1 = ksml1Container()) {
            ksml1.start();
            readRecords(consumer, counts, expectedRecords, OUTPUT_TIMEOUT, "KSML 1.x");
            // KSML 1.3.2 doesn't wait for Kafka Streams to close when it stops, so wait for its commits first
            waitForCommits(bootstrapServers);
            final var ksml1Log = ksml1.getLogs();
            ksml1.getDockerClient().stopContainerCmd(ksml1.getContainerId()).withTimeout(60).exec();
            return ksml1Log;
        }
    }

    /**
     * KSML 1.x on the runner config and definition in the work directory, started once Kafka Streams runs. Its state
     * directory is in the container, because the work directory is read-only.
     */
    private GenericContainer<?> ksml1Container() throws IOException {
        replaceInRunnerConfig("storageDirectory: /ksml/state", "storageDirectory: /tmp/ksml-state");
        // On Linux, the image user (1024) can't read the work directory. So KSML 1.x runs as the user of the test, in
        // group 0 like the image user, as in WindowStoreUpgradeIT. The image sets no HOME, and an unknown user gets "/".
        final var hostUser = Files.getAttribute(workDirectory, "unix:uid") + ":0";
        return new GenericContainer<>(DockerImageName.parse(KSML_1X_IMAGE))
                .withCreateContainerCmdModifier(cmd -> cmd.withUser(hostUser))
                .withEnv("HOME", "/home/ksml")
                .withNetwork(SharedKsmlInfra.network())
                .withFileSystemBind(workDirectory.toString(), "/ksml", BindMode.READ_ONLY)
                .withWorkingDirectory("/ksml")
                .withCommand("/ksml/" + RUNNER_CONFIG)
                .withLogConsumer(new Slf4jLogConsumer(log).withPrefix("ksml-1.3.2"))
                .waitingFor(Wait.forLogMessage(".*to new state 'RUNNING'.*", 1)
                        .withStartupTimeout(Duration.ofMinutes(2)));
    }

    private void replaceInRunnerConfig(String from, String to) throws IOException {
        final var config = workDirectory.resolve(RUNNER_CONFIG);
        final var text = Files.readString(config);
        assertThat(text).as(RUNNER_CONFIG).contains(from);
        Files.writeString(config, text.replace(from, to));
    }

    /**
     * Runs this version on {@code processor-1x.yaml}, without the names of the 1.x stores, on an empty state
     * directory, and returns its exit code and output.
     */
    private Run runThisVersionUnpinned() throws Exception {
        KSMLRunnerTestUtil.prepareTestEnvironment(workDirectory, RESOURCES, new String[]{RUNNER_CONFIG}, SharedKsmlInfra.kafka().getBootstrapServers(), null, null);
        copyResource("processor-1x.yaml", DEFINITION);
        return runUntilExit(Duration.ofSeconds(60));
    }

    /** Runs this version on {@code processor-pinned.yaml} until it has written the given number of counts, and stops it. */
    private void runThisVersion(String bootstrapServers, KafkaConsumer<String, Long> consumer, Map<String, Long> counts, int expectedRecords) throws Exception {
        KSMLRunnerTestUtil.prepareTestEnvironment(workDirectory, RESOURCES, new String[]{RUNNER_CONFIG}, bootstrapServers, null, null);
        copyResource("processor-pinned.yaml", DEFINITION);
        runner = new KSMLRunnerWrapper(workDirectory.resolve(RUNNER_CONFIG), Map.of());
        runner.start();
        readRecords(consumer, counts, expectedRecords, OUTPUT_TIMEOUT, "this version");
        assertThat(runner.terminate(Duration.ofSeconds(60))).as("exit code of this version after SIGTERM").contains(143);
        runner = null;
    }

    private void copyResource(String resource, String file) throws IOException {
        try (var in = getClass().getResourceAsStream(RESOURCES + "/" + resource)) {
            assertThat(in).as(resource).isNotNull();
            Files.write(workDirectory.resolve(file), in.readAllBytes());
        }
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
}
