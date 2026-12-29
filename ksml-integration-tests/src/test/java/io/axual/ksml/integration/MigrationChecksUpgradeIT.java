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
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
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
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.ExecutionException;

import static io.axual.ksml.integration.testutil.KafkaTestUtil.createTopics;
import static io.axual.ksml.integration.testutil.KafkaTestUtil.longValueConsumer;
import static io.axual.ksml.integration.testutil.KafkaTestUtil.readRecords;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The migration checks of AXPD-13074 against a real KSML 1.x topology (KSML 1.3.2): C3 stops while 1.x runs, C1 stops
 * on the changelog of a store whose step moved, C2 stops on records that 1.x did not read in a repartition topic with
 * moved steps, the marker is written once the team followed the advice, and the next start skips the checks. It also
 * checks the 1.x side of the rule of the moved steps: KSML 1.x runs the store step in front of the repartition topic.
 */
@Slf4j
class MigrationChecksUpgradeIT {
    private static final String KSML_1X_IMAGE = "registry.axual.io/opensource/images/axual/ksml:1.3.2";
    private static final String RESOURCES = "/migration-checks";
    private static final String RUNNER_CONFIG = "ksml-runner.yaml";
    private static final String DEFINITION = "processor.yaml";
    private static final String APPLICATION_ID = "io.ksml.migration.checks.test";
    private static final String CLICKS_TOPIC = "migration_checks_clicks";
    private static final String COUNTS_TOPIC = "migration_checks_counts";
    private static final String STORE = "last_click";
    private static final String CHANGELOG = APPLICATION_ID + "-" + STORE + "-changelog";
    // The groupByKey has a name:, so KSML 1.x and this version give its repartition topic the same name
    private static final String REPARTITION_TOPIC = APPLICATION_ID + "-processor_group_by_value-repartition";
    private static final String STATE_TOPIC = APPLICATION_ID + "-ksml-state";
    private static final String MARKER_KEY = "migration/2.0-repartition";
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
    void checksStopTheFirstStartUntilKsml1StoppedAndLeftNothing() throws Exception {
        final var bootstrapServers = SharedKsmlInfra.kafka().getBootstrapServers();
        createTopics(bootstrapServers, List.of(CLICKS_TOPIC, COUNTS_TOPIC));
        final var softly = new SoftAssertions();
        try (var consumer = longValueConsumer(bootstrapServers, COUNTS_TOPIC)) {
            final var counts = new TreeMap<String, Long>();
            produceClicks(bootstrapServers, "a", "x", "b", "y", "c", "x");

            final String ksml1Log;
            try (var ksml1 = ksml1Container()) {
                ksml1.start();
                readRecords(consumer, counts, 3, OUTPUT_TIMEOUT, "KSML 1.x");
                waitForCommits(bootstrapServers);
                ksml1Log = ksml1.getLogs();

                // C3: KSML 1.x still runs, so this version stops after its wait, and doesn't read the changelog
                final var whileKsml1Runs = runThisVersionUntilExit(Duration.ofSeconds(90));
                softly.assertThat(whileKsml1Runs.exitCode()).as("exit code while KSML 1.x runs").contains(1);
                softly.assertThat(whileKsml1Runs.output()).as("output while KSML 1.x runs")
                        .contains("The consumer group '" + APPLICATION_ID + "' still has members after")
                        .contains("Before you stop KSML 1.x, stop the producers and wait until these topics have no lag: '" + REPARTITION_TOPIC + "'")
                        .doesNotContain("has records in the changelog topic");

                ksml1.getDockerClient().stopContainerCmd(ksml1.getContainerId()).withTimeout(60).exec();
            }
            softly.assertThat(counts).as("counts of KSML 1.x").containsExactlyEntriesOf(new TreeMap<>(Map.of("x", 2L, "y", 1L)));

            // The 1.x side of the rule of the moved steps: KSML 1.x runs the store step in the sub-topology that reads the input
            // topic, in front of the repartition topic. This version runs it behind
            softly.assertThat(subtopologyWith(ksml1Log, "(stores: [" + STORE + "])")).as("sub-topology of the store step in KSML 1.x")
                    .contains("topics: [" + CLICKS_TOPIC + "]")
                    .doesNotContain("topics: [processor_group_by_value-repartition]");

            // A record that KSML 1.x did not read, as when it stopped before the lag was 0
            produce(bootstrapServers, REPARTITION_TOPIC, "z", "z");

            // C1 and C2: KSML 1.x stopped, so the group is empty, but it left state and a record
            final var afterKsml1 = runThisVersionUntilExit(Duration.ofSeconds(90));
            softly.assertThat(afterKsml1.exitCode()).as("exit code after KSML 1.x").contains(1);
            softly.assertThat(afterKsml1.output()).as("output after KSML 1.x")
                    .doesNotContain("still has members")
                    .contains("- Store '" + STORE + "' has records in the changelog topic '" + CHANGELOG + "', written by KSML 1.x before its step moved."
                            + " Its step 'remember' now runs behind the repartition topic '" + REPARTITION_TOPIC + "'.")
                    .contains("- Repartition topic '" + REPARTITION_TOPIC + "' has a lag of 1 that KSML 1.x did not read (partition 0)")
                    .contains("Write the marker 'migration/2.0-repartition' to '" + STATE_TOPIC + "' by hand");
            softly.assertThat(stateTopicExists(bootstrapServers)).as("state topic after a stop").isFalse();

            // The team follows the advice: the store starts empty, and the record goes away with the topic
            deleteTopics(bootstrapServers, CHANGELOG, REPARTITION_TOPIC);
            final var afterAdvice = runThisVersionFor(Duration.ofSeconds(30));
            softly.assertThat(afterAdvice.exitCode()).as("this version runs once the advice is followed").isEmpty();
            softly.assertThat(stateRecord(bootstrapServers)).as("marker after the first good start").hasValueSatisfying(value ->
                    assertThat(value).startsWith("{\"version\":1,"));

            // The next start finds the marker and skips the checks of 1.x state in Kafka
            final var later = runThisVersionFor(Duration.ofSeconds(30));
            softly.assertThat(later.exitCode()).as("this version runs on a later start").isEmpty();
            softly.assertThat(later.output()).as("output of a later start").contains("has the marker of the migration to KSML 2.0");
        }
        softly.assertAll();
    }

    // The exit code of a run of this version, or nothing when it still ran at the end, and what it wrote
    private record Run(Optional<Integer> exitCode, String output) {
    }

    /** Runs this version until it exits or the timeout passes, on an empty state directory, and stops it then. */
    private Run runThisVersionUntilExit(Duration timeout) throws Exception {
        prepareThisVersion();
        return run(timeout);
    }

    /** Runs this version for the given time, or until it exits, on its own state directory, and stops it then. */
    private Run runThisVersionFor(Duration time) throws Exception {
        prepareThisVersion();
        return run(time);
    }

    private void prepareThisVersion() throws Exception {
        KSMLRunnerTestUtil.prepareTestEnvironment(workDirectory, RESOURCES, new String[]{RUNNER_CONFIG}, SharedKsmlInfra.kafka().getBootstrapServers(), null, null);
        copyResource(DEFINITION, DEFINITION);
    }

    private Run run(Duration timeout) throws Exception {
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

    /**
     * KSML 1.x on the runner config and definition in the work directory, started once Kafka Streams runs. Its state
     * directory is in the container, because the work directory is read-only.
     */
    private GenericContainer<?> ksml1Container() throws IOException {
        copyResource(RUNNER_CONFIG, RUNNER_CONFIG);
        copyResource(DEFINITION, DEFINITION);
        final var config = workDirectory.resolve(RUNNER_CONFIG);
        Files.writeString(config, Files.readString(config).replace("storageDirectory: /ksml/state", "storageDirectory: /tmp/ksml-state"));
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

    private void copyResource(String resource, String file) throws IOException {
        try (var in = getClass().getResourceAsStream(RESOURCES + "/" + resource)) {
            assertThat(in).as(resource).isNotNull();
            Files.write(workDirectory.resolve(file), in.readAllBytes());
        }
    }

    /** The sub-topology of the topology log that has the given text. */
    private static String subtopologyWith(String log, String text) {
        return Arrays.stream(log.split("Sub-topology:"))
                .filter(part -> part.contains(text))
                .findFirst()
                .map(part -> part.split("\n\n")[0])
                .orElse("");
    }

    /** Waits until KSML 1.x has committed every click and written to the changelog of the moved store. */
    private static void waitForCommits(String bootstrapServers) {
        final var clicks = new TopicPartition(CLICKS_TOPIC, 0);
        try (var admin = admin(bootstrapServers)) {
            Awaitility.await().atMost(PROCESSING_TIMEOUT).pollInterval(Duration.ofSeconds(1)).until(() -> {
                final var committed = admin.listConsumerGroupOffsets(APPLICATION_ID).partitionsToOffsetAndMetadata().get().get(clicks);
                return committed != null && committed.offset() >= 3 && endOffset(admin, CHANGELOG) >= 1;
            });
        }
    }

    private static Admin admin(String bootstrapServers) {
        return Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers));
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

    private static void deleteTopics(String bootstrapServers, String... topics) throws Exception {
        try (var admin = admin(bootstrapServers)) {
            admin.deleteTopics(List.of(topics)).all().get();
            Awaitility.await().atMost(Duration.ofSeconds(30)).until(() -> admin.listTopics().names().get().stream().noneMatch(List.of(topics)::contains));
        }
    }

    /** Whether the state topic exists: a stop on the checks doesn't create it. */
    private static boolean stateTopicExists(String bootstrapServers) throws Exception {
        try (var admin = admin(bootstrapServers)) {
            return admin.listTopics().names().get().contains(STATE_TOPIC);
        }
    }

    /** The value of the marker in the state topic, or nothing. */
    private static Optional<String> stateRecord(String bootstrapServers) throws Exception {
        if (!stateTopicExists(bootstrapServers)) return Optional.empty();
        final var partition = new TopicPartition(STATE_TOPIC, 0);
        try (var consumer = new KafkaConsumer<String, String>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class))) {
            consumer.assign(List.of(partition));
            consumer.seekToBeginning(List.of(partition));
            final var end = consumer.endOffsets(List.of(partition)).get(partition);
            String marker = null;
            final var deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (consumer.position(partition) < end && System.nanoTime() < deadline) {
                for (final var consumerRecord : consumer.poll(Duration.ofMillis(500))) {
                    if (MARKER_KEY.equals(consumerRecord.key())) marker = consumerRecord.value();
                }
            }
            return Optional.ofNullable(marker);
        }
    }

    /** Produces clicks: pairs of key and value. */
    private static void produceClicks(String bootstrapServers, String... keysAndValues) {
        for (int i = 0; i < keysAndValues.length; i += 2) {
            produce(bootstrapServers, CLICKS_TOPIC, keysAndValues[i], keysAndValues[i + 1]);
        }
    }

    private static void produce(String bootstrapServers, String topic, String key, String value) {
        try (var producer = new KafkaProducer<String, String>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class))) {
            producer.send(new ProducerRecord<>(topic, key, value));
            producer.flush();
        }
    }
}
