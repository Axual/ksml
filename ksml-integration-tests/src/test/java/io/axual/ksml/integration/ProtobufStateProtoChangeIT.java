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
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;

import static io.axual.ksml.integration.testutil.KafkaTestUtil.createTopics;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * KSML keeps the Protobuf message of a state store in the descriptor topic, and at the next start compares it with the
 * local {@code .proto}. An unsafe change stops KSML before Kafka Streams starts, and a safe change reads the stored data.
 */
class ProtobufStateProtoChangeIT {
    private static final String RESOURCES = "/protobuf-state-proto-change";
    private static final String APPLICATION_ID = "io.ksml.protobuf.state.proto.change.test";
    private static final String INPUT = "proto_change_amounts";
    private static final String PROTO = "Totals.proto";
    private static final Duration TIMEOUT = Duration.ofSeconds(90);

    @TempDir
    Path workDirectory;

    private final String suffix = UUID.randomUUID().toString().substring(0, 8);
    private KSMLRunnerWrapper runner;

    @AfterEach
    void stopRunner() {
        if (runner != null) runner.stop();
    }

    @Test
    void unsafeChangeStopsKsmlAndSafeChangeReadsTheStoredData() throws Exception {
        final var bootstrapServers = SharedKsmlInfra.kafka().getBootstrapServers();
        createTopics(bootstrapServers, List.of(input()));
        prepare(bootstrapServers);

        // The first start keeps the message of the store, and the store gets data
        runner = start("ksml-1.log");
        produce(bootstrapServers, 1, 2, 3);
        await().atMost(TIMEOUT).until(() -> endOffset(bootstrapServers, applicationId() + "-totals_store-changelog") >= 3);
        assertThat(endOffset(bootstrapServers, descriptorTopic())).as("records in the descriptor topic after the first start").isEqualTo(1);
        stopRunner();

        // int32 to sint32 reads the stored values wrong, so KSML stops and writes nothing
        writeProto("sint32 total = 1;\n  int32 count = 2;");
        runner = start("ksml-2.log");
        assertThat(runner.waitForExit(TIMEOUT)).as("exit code after an unsafe change").contains(1);
        assertThat(Files.readString(workDirectory.resolve("ksml-2.log")))
                .contains("KSML can not start.")
                .contains("State store 'totals_store' holds values of it.state.Totals")
                .contains("field 'total'");
        assertThat(endOffset(bootstrapServers, descriptorTopic())).as("records in the descriptor topic after the stop").isEqualTo(1);

        // A new field is safe: KSML starts, keeps the new message and reads the stored total
        writeProto("int32 total = 1;\n  int32 count = 2;\n  string note = 3;");
        runner = start("ksml-3.log");
        await().atMost(TIMEOUT).until(() -> endOffset(bootstrapServers, descriptorTopic()) == 2);
        produce(bootstrapServers, 4);
        await().atMost(TIMEOUT).until(() -> Files.readString(workDirectory.resolve("ksml-3.log")).contains("TOTALS key=a"));
        assertThat(Files.readString(workDirectory.resolve("ksml-3.log")))
                .containsPattern("TOTALS key=a value=.*'total': 10")
                .containsPattern("TOTALS key=a value=.*'count': 4");
    }

    private void prepare(String bootstrapServers) throws Exception {
        final var config = KSMLRunnerTestUtil.prepareTestEnvironment(workDirectory, RESOURCES, new String[]{"processor.yaml", PROTO},
                bootstrapServers, null,
                new KSMLRunnerTestUtil.SchemaRegistryConfig("http://schema-registry:8081",
                        "http://localhost:" + SharedKsmlInfra.schemaRegistry().getMappedPort(8081)));
        Files.writeString(config, Files.readString(config).replace(APPLICATION_ID, applicationId()));
        final var definition = workDirectory.resolve("processor.yaml");
        Files.writeString(definition, Files.readString(definition).replace(INPUT, input()));
    }

    private KSMLRunnerWrapper start(String logFile) {
        final var result = new KSMLRunnerWrapper(workDirectory.resolve("ksml-runner.yaml"), Map.of(), workDirectory.resolve(logFile));
        result.start();
        return result;
    }

    private void writeProto(String fields) throws Exception {
        Files.writeString(workDirectory.resolve(PROTO), "syntax = \"proto3\";\npackage it.state;\n\nmessage Totals {\n  " + fields + "\n}\n");
    }

    private void produce(String bootstrapServers, int... amounts) {
        try (var producer = new KafkaProducer<String, String>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class))) {
            for (final var amount : amounts) {
                producer.send(new ProducerRecord<>(input(), "a", "{\"amount\": " + amount + "}"));
            }
            producer.flush();
        }
    }

    /** The end offset of partition 0 of a topic, or 0 while the topic does not exist. */
    private static long endOffset(String bootstrapServers, String topic) throws InterruptedException {
        final var partition = new TopicPartition(topic, 0);
        try (var admin = AdminClient.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers))) {
            return admin.listOffsets(Map.of(partition, OffsetSpec.latest())).all().get().get(partition).offset();
        } catch (ExecutionException _) {
            return 0;
        }
    }

    private String applicationId() {
        return APPLICATION_ID + "." + suffix;
    }

    private String input() {
        return INPUT + "_" + suffix;
    }

    private String descriptorTopic() {
        return applicationId() + "-ksml-descriptors";
    }
}
