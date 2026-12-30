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

import io.axual.ksml.integration.testutil.KSMLContainer;
import io.axual.ksml.integration.testutil.SharedKsmlInfra;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Checks that a record that KSML can not serialize follows {@code errorHandling.produce}. With
 * {@code continueOnFail}, KSML skips the record and keeps running, in a pipeline and in a producer. A skipped
 * record of a pipeline goes to the dead letter topic. A record of a producer does not, because it has no input record.
 */
@Testcontainers
class ProduceSerializationErrorIT {

    private static final String INPUT_TOPIC = "produce_errors_in";
    private static final String PIPELINE_OUTPUT_TOPIC = "produce_errors_pipeline_out";
    private static final String PRODUCER_OUTPUT_TOPIC = "produce_errors_producer_out";
    private static final String DEAD_LETTER_TOPIC = "produce_errors_dlq";
    private static final String BAD_VALUE = "{\"name\": \"k2\", \"type\": \"NOT_IN_ENUM\"}";

    @Container
    static final KSMLContainer ksml = new KSMLContainer()
            .withKsmlFiles("/produce-errors", "pipeline.yaml", "producer.yaml", "Reading.avsc")
            .withKafka(SharedKsmlInfra.kafka())
            .withConfluentAvroRegistry(SharedKsmlInfra.schemaRegistry())
            .withTopics(INPUT_TOPIC, PIPELINE_OUTPUT_TOPIC, PRODUCER_OUTPUT_TOPIC, DEAD_LETTER_TOPIC)
            .dependsOn(SharedKsmlInfra.kafka(), SharedKsmlInfra.schemaRegistry());

    @Test
    @DisplayName("With continueOnFail, a pipeline skips a record that can not be serialized, writes it to the dead letter topic and keeps running")
    void pipelineSkipsRecordThatCanNotBeSerialized() {
        final Map<String, Object> config = Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, SharedKsmlInfra.kafka().getBootstrapServers(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        try (var producer = new KafkaProducer<String, String>(config)) {
            producer.send(new ProducerRecord<>(INPUT_TOPIC, "k1", "{\"name\": \"k1\", \"type\": \"TEMPERATURE\"}"));
            producer.send(new ProducerRecord<>(INPUT_TOPIC, "k2", BAD_VALUE));
            producer.send(new ProducerRecord<>(INPUT_TOPIC, "k3", "{\"name\": \"k3\", \"type\": \"HUMIDITY\"}"));
            producer.flush();
        }

        assertThat(readKeys(PIPELINE_OUTPUT_TOPIC, 2)).containsExactly("k1", "k3");

        // Only k2: the producer started before this test, so a dead letter record for p2 would be there already
        final var deadLetters = read(DEAD_LETTER_TOPIC, 1);
        assertThat(deadLetters).extracting(ConsumerRecord::key).containsExactly("k2");
        final var deadLetter = deadLetters.getFirst();
        // The raw bytes of the input record, with the Kafka Streams error headers
        assertThat(new String(deadLetter.value(), UTF_8)).isEqualTo(BAD_VALUE);
        assertThat(header(deadLetter, "__streams.errors.exception")).isNotBlank();
        assertThat(header(deadLetter, "__streams.errors.topic")).isEqualTo(INPUT_TOPIC);
        assertThat(header(deadLetter, "__streams.errors.partition")).isEqualTo("0");
        assertThat(header(deadLetter, "__streams.errors.offset")).isEqualTo("1");

        assertThat(ksml.isRunning()).as("KSML should still be running").isTrue();
    }

    @Test
    @DisplayName("With continueOnFail, a producer skips a record that can not be serialized and keeps going")
    void producerSkipsRecordThatCanNotBeSerialized() {
        // The skipped record counts for count: 3, so the producer writes only p1 and p3
        assertThat(readKeys(PRODUCER_OUTPUT_TOPIC, 2)).containsExactly("p1", "p3");
        assertThat(ksml.isRunning()).as("KSML should still be running").isTrue();
    }

    private static String header(ConsumerRecord<String, byte[]> rec, String name) {
        final var header = rec.headers().lastHeader(name);
        return header == null || header.value() == null ? null : new String(header.value(), UTF_8);
    }

    private static List<String> readKeys(String topic, int expected) {
        return read(topic, expected).stream().map(ConsumerRecord::key).toList();
    }

    private static List<ConsumerRecord<String, byte[]>> read(String topic, int expected) {
        final Map<String, Object> config = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, SharedKsmlInfra.kafka().getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "produce-errors-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        final var records = new ArrayList<ConsumerRecord<String, byte[]>>();
        try (var consumer = new KafkaConsumer<String, byte[]>(config)) {
            consumer.subscribe(List.of(topic));
            await().atMost(Duration.ofSeconds(60)).until(() -> {
                consumer.poll(Duration.ofMillis(500)).forEach(records::add);
                return records.size() >= expected;
            });
            // Read a little longer, so a record written after the expected ones is seen too
            consumer.poll(Duration.ofSeconds(2)).forEach(records::add);
        }
        return records;
    }
}
