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

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Checks that records that fail are written to a dead letter topic, with the error in their headers, and that
 * KSML keeps running. The input has a record that is not JSON (a consume error) and a record whose Python
 * function fails (a process error), between good records. As in Kafka Streams, the record that makes KSML stop
 * (with {@code stopOnFail}) is written to the dead letter topic too.
 * <p>
 * Each test starts its own KSML runner, so a runner that does not start fails only its own test.
 */
class DeadLetterTopicIT {

    private static final String BAD_JSON = "this is not json";
    private static final String NEGATIVE_AMOUNT = "{\"amount\":-1}";
    private static final String PYTHON_ERROR = "amount must not be negative";

    // The headers that Kafka Streams adds to a dead letter record (ExceptionHandlerUtils)
    private static final String HEADER_EXCEPTION = "__streams.errors.exception";
    private static final String HEADER_STACKTRACE = "__streams.errors.stacktrace";
    private static final String HEADER_TOPIC = "__streams.errors.topic";
    private static final String HEADER_PARTITION = "__streams.errors.partition";
    private static final String HEADER_OFFSET = "__streams.errors.offset";

    @Test
    @DisplayName("With errors.dead.letter.queue.topic.name, failed records go to that topic and KSML keeps running")
    void kafkaStreamsSettingWritesFailedRecordsToDeadLetterTopic() {
        try (var ksml = ksml("/dead-letter/kafka-setting", "dlq_in", "dlq_out", "dlq_errors")) {
            ksml.start();
            produceInput("dlq_in");

            assertThat(keys(read("dlq_out", 2))).containsExactly("k1", "k4");

            final var deadLetters = read("dlq_errors", 2);
            assertThat(keys(deadLetters)).containsExactly("k2", "k3");
            assertConsumeError(deadLetters.get(0), "dlq_in");
            assertProcessError(deadLetters.get(1), "dlq_in");

            assertThat(ksml.isRunning()).as("KSML should still be running").isTrue();
        }
    }

    @Test
    @DisplayName("With deadLetterTopic in errorHandling, consume and process errors go to their own topic and KSML keeps running")
    void errorHandlingSettingWritesFailedRecordsToDeadLetterTopics() {
        try (var ksml = ksml("/dead-letter/error-handling", "dlq_eh_in", "dlq_eh_out", "dlq_eh_consume_errors", "dlq_eh_process_errors")) {
            ksml.start();
            produceInput("dlq_eh_in");

            assertThat(keys(read("dlq_eh_out", 2))).containsExactly("k1", "k4");

            final var consumeErrors = read("dlq_eh_consume_errors", 1);
            assertThat(keys(consumeErrors)).containsExactly("k2");
            assertConsumeError(consumeErrors.getFirst(), "dlq_eh_in");

            final var processErrors = read("dlq_eh_process_errors", 1);
            assertThat(keys(processErrors)).containsExactly("k3");
            assertProcessError(processErrors.getFirst(), "dlq_eh_in");

            assertThat(ksml.isRunning()).as("KSML should still be running").isTrue();
        }
    }

    @Test
    @DisplayName("With stopOnFail, the record that stops KSML is written to the dead letter topic, as in Kafka Streams")
    void stopOnFailWritesFailedRecordToDeadLetterTopicAndStops() throws InterruptedException {
        try (var ksml = ksml("/dead-letter/stop-on-fail", "dlq_sof_in", "dlq_sof_out", "dlq_sof_errors")) {
            ksml.start();
            produceInput("dlq_sof_in");

            final var exitCode = ksml.waitForExit(Duration.ofSeconds(60));
            assertThat(exitCode).as("KSML should stop at the record that is not JSON").isPresent();

            final var deadLetters = read("dlq_sof_errors", 1);
            assertThat(keys(deadLetters)).containsExactly("k2");
            assertConsumeError(deadLetters.getFirst(), "dlq_sof_in");
        }
    }

    private static KSMLContainer ksml(String resourcePath, String... topics) {
        return new KSMLContainer()
                .withKsmlFiles(resourcePath, "processor.yaml")
                .withKafka(SharedKsmlInfra.kafka())
                .withTopics(topics)
                .dependsOn(SharedKsmlInfra.kafka());
    }

    /**
     * Writes four records to one partition: k1 (offset 0) is good, k2 (offset 1) is not JSON, k3 (offset 2) makes
     * the Python function fail and k4 (offset 3) is good.
     */
    private static void produceInput(String topic) {
        final Map<String, Object> config = Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, SharedKsmlInfra.kafka().getBootstrapServers(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        try (var producer = new KafkaProducer<String, String>(config)) {
            producer.send(new ProducerRecord<>(topic, 0, "k1", "{\"amount\":1}"));
            producer.send(new ProducerRecord<>(topic, 0, "k2", BAD_JSON));
            producer.send(new ProducerRecord<>(topic, 0, "k3", NEGATIVE_AMOUNT));
            producer.send(new ProducerRecord<>(topic, 0, "k4", "{\"amount\":4}"));
            producer.flush();
        }
    }

    private static void assertConsumeError(ConsumerRecord<String, byte[]> deadLetter, String inputTopic) {
        // The raw bytes of the record that could not be read
        assertThat(new String(deadLetter.value(), UTF_8)).isEqualTo(BAD_JSON);
        assertErrorHeaders(deadLetter, inputTopic, 1);
    }

    private static void assertProcessError(ConsumerRecord<String, byte[]> deadLetter, String inputTopic) {
        // The raw bytes of the input record, as Kafka Streams writes them for a process error
        assertThat(new String(deadLetter.value(), UTF_8)).isEqualTo(NEGATIVE_AMOUNT);
        assertErrorHeaders(deadLetter, inputTopic, 2);
        assertThat(header(deadLetter, HEADER_STACKTRACE)).contains(PYTHON_ERROR);
    }

    private static void assertErrorHeaders(ConsumerRecord<String, byte[]> deadLetter, String inputTopic, long offset) {
        assertThat(header(deadLetter, HEADER_EXCEPTION)).isNotBlank();
        assertThat(header(deadLetter, HEADER_STACKTRACE)).isNotBlank();
        assertThat(header(deadLetter, HEADER_TOPIC)).isEqualTo(inputTopic);
        assertThat(header(deadLetter, HEADER_PARTITION)).isEqualTo("0");
        assertThat(header(deadLetter, HEADER_OFFSET)).isEqualTo(String.valueOf(offset));
    }

    private static String header(ConsumerRecord<String, byte[]> rec, String name) {
        final var header = rec.headers().lastHeader(name);
        return header == null || header.value() == null ? null : new String(header.value(), UTF_8);
    }

    private static List<String> keys(List<ConsumerRecord<String, byte[]>> records) {
        return records.stream().map(ConsumerRecord::key).toList();
    }

    private static List<ConsumerRecord<String, byte[]>> read(String topic, int expected) {
        final Map<String, Object> config = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, SharedKsmlInfra.kafka().getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "dead-letter-" + UUID.randomUUID(),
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
