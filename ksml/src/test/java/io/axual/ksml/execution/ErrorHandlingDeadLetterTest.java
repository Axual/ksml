package io.axual.ksml.execution;

/*-
 * ========================LICENSE_START=================================
 * KSML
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

import io.axual.ksml.data.exception.RecordSchemaException;
import io.axual.ksml.data.exception.SchemaRegistryUnreachableException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.streams.errors.DeserializationExceptionHandler;
import org.apache.kafka.streams.errors.ErrorHandlerContext;
import org.apache.kafka.streams.errors.ProcessingExceptionHandler;
import org.apache.kafka.streams.errors.ProductionExceptionHandler;
import org.apache.kafka.streams.errors.ProductionExceptionHandler.SerializationExceptionOrigin;
import org.apache.kafka.streams.errors.StreamsException;
import org.apache.kafka.streams.processor.TaskId;
import org.apache.kafka.streams.processor.api.Record;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.List;

import static io.axual.ksml.execution.ErrorHandler.HandlerType.CONTINUE_ON_FAIL;
import static io.axual.ksml.execution.ErrorHandler.HandlerType.RETRY_ON_FAIL;
import static io.axual.ksml.execution.ErrorHandler.HandlerType.STOP_ON_FAIL;
import static io.axual.ksml.execution.ErrorHandling.HEADER_ERRORS_EXCEPTION;
import static io.axual.ksml.execution.ErrorHandling.HEADER_ERRORS_MESSAGE;
import static io.axual.ksml.execution.ErrorHandling.HEADER_ERRORS_OFFSET;
import static io.axual.ksml.execution.ErrorHandling.HEADER_ERRORS_PARTITION;
import static io.axual.ksml.execution.ErrorHandling.HEADER_ERRORS_STACKTRACE;
import static io.axual.ksml.execution.ErrorHandling.HEADER_ERRORS_TOPIC;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Checks the dead letter records of {@link ErrorHandling}: which errors get one, and what it contains.
 */
class ErrorHandlingDeadLetterTest {
    private static final String DLQ = "dlq";
    private static final byte[] RAW_KEY = "raw-key".getBytes(UTF_8);
    private static final byte[] RAW_VALUE = "raw-value".getBytes(UTF_8);

    private ErrorHandling errorHandling;

    record Context(String topic, int partition, long offset, Headers headers, String processorNodeId, TaskId taskId,
                   long timestamp, byte[] sourceRawKey, byte[] sourceRawValue) implements ErrorHandlerContext {
    }

    private static Context context() {
        final var headers = new RecordHeaders();
        headers.add("source-header", "source".getBytes(UTF_8));
        return new Context("in", 3, 42L, headers, "node", new TaskId(0, 3), 1000L, RAW_KEY, RAW_VALUE);
    }

    private static ErrorHandler handler(ErrorHandler.HandlerType type, String deadLetterTopic) {
        return new ErrorHandler(false, "test.logger", false, type, deadLetterTopic);
    }

    private static ConsumerRecord<byte[], byte[]> consumerRecord() {
        return new ConsumerRecord<>("in", 3, 42L, RAW_KEY, RAW_VALUE);
    }

    private static ProducerRecord<byte[], byte[]> producerRecord() {
        return new ProducerRecord<>("out", "out-key".getBytes(UTF_8), "out-value".getBytes(UTF_8));
    }

    private static String header(ProducerRecord<byte[], byte[]> rec, String name) {
        final var header = rec.headers().lastHeader(name);
        return header == null || header.value() == null ? null : new String(header.value(), UTF_8);
    }

    private static void assertDeadLetter(List<ProducerRecord<byte[], byte[]>> records, Exception exception) {
        assertThat(records).hasSize(1);
        final var rec = records.getFirst();
        assertThat(rec.topic()).isEqualTo(DLQ);
        assertThat(rec.key()).isEqualTo(RAW_KEY);
        assertThat(rec.value()).isEqualTo(RAW_VALUE);
        assertThat(header(rec, HEADER_ERRORS_EXCEPTION)).isEqualTo(exception.getClass().getName());
    }

    @BeforeEach
    void setUp() {
        errorHandling = new ErrorHandling();
    }

    // --- the record ------------------------------------------------------------------------------

    @Test
    @DisplayName("A dead letter record has the raw source record, its headers and the Kafka Streams error headers")
    void deadLetterRecordHasSourceRecordAndErrorHeaders() {
        final var exception = new IllegalStateException("boom");
        final var rec = ErrorHandling.deadLetterRecord(DLQ, context(), exception);

        assertThat(rec.topic()).isEqualTo(DLQ);
        assertThat(rec.partition()).isNull();
        assertThat(rec.timestamp()).isEqualTo(1000L);
        assertThat(rec.key()).isEqualTo(RAW_KEY);
        assertThat(rec.value()).isEqualTo(RAW_VALUE);
        assertThat(header(rec, "source-header")).isEqualTo("source");
        assertThat(header(rec, HEADER_ERRORS_EXCEPTION)).isEqualTo(IllegalStateException.class.getName());
        assertThat(header(rec, HEADER_ERRORS_MESSAGE)).isEqualTo("boom");
        assertThat(header(rec, HEADER_ERRORS_STACKTRACE)).startsWith("java.lang.IllegalStateException: boom").contains("\tat ");
        assertThat(header(rec, HEADER_ERRORS_TOPIC)).isEqualTo("in");
        assertThat(header(rec, HEADER_ERRORS_PARTITION)).isEqualTo("3");
        assertThat(header(rec, HEADER_ERRORS_OFFSET)).isEqualTo("42");
    }

    @Test
    @DisplayName("A dead letter record of a punctuation has no key, value or topic, and a negative timestamp is left to the producer")
    void deadLetterRecordWithoutSourceRecord() {
        final var punctuation = new Context(null, -1, -1L, new RecordHeaders(), "node", new TaskId(0, 0), -1L, null, null);
        final var rec = ErrorHandling.deadLetterRecord(DLQ, punctuation, new IllegalStateException());

        assertThat(rec.timestamp()).isNull();
        assertThat(rec.key()).isNull();
        assertThat(rec.value()).isNull();
        assertThat(header(rec, HEADER_ERRORS_TOPIC)).isNull();
        assertThat(header(rec, HEADER_ERRORS_MESSAGE)).isNull();
        assertThat(header(rec, HEADER_ERRORS_PARTITION)).isEqualTo("-1");
    }

    // --- consume ---------------------------------------------------------------------------------

    @Test
    @DisplayName("A consume error writes a dead letter record with continueOnFail and with stopOnFail")
    void consumeErrorWritesDeadLetterRecord() {
        final var exception = new RuntimeException("not json");
        errorHandling.setConsumeHandler(handler(CONTINUE_ON_FAIL, DLQ));
        final var resume = errorHandling.handle(context(), consumerRecord(), exception);
        assertThat(resume.result()).isEqualTo(DeserializationExceptionHandler.Result.RESUME);
        assertDeadLetter(resume.deadLetterQueueRecords(), exception);

        errorHandling.setConsumeHandler(handler(STOP_ON_FAIL, DLQ));
        final var fail = errorHandling.handle(context(), consumerRecord(), exception);
        assertThat(fail.result()).isEqualTo(DeserializationExceptionHandler.Result.FAIL);
        assertDeadLetter(fail.deadLetterQueueRecords(), exception);
    }

    @Test
    @DisplayName("Without a dead letter topic, a consume error writes no dead letter record")
    void consumeErrorWithoutTopicWritesNothing() {
        errorHandling.setConsumeHandler(handler(CONTINUE_ON_FAIL, null));
        assertThat(errorHandling.handle(context(), consumerRecord(), new RuntimeException()).deadLetterQueueRecords()).isEmpty();
    }

    @Test
    @DisplayName("An unreachable schema registry stops KSML without a dead letter record")
    void consumeRegistryUnreachableWritesNothing() {
        errorHandling.setConsumeHandler(handler(CONTINUE_ON_FAIL, DLQ));
        final var response = errorHandling.handle(context(), consumerRecord(),
                new RuntimeException(new SchemaRegistryUnreachableException("down", "check it", new IOException())));
        assertThat(response.result()).isEqualTo(DeserializationExceptionHandler.Result.FAIL);
        assertThat(response.deadLetterQueueRecords()).isEmpty();
    }

    @Test
    @DisplayName("A record of a global table gets no dead letter record, because Kafka Streams can not write it")
    void globalTableErrorWritesNothing() {
        // The global task of Kafka Streams has task id -1_-1
        final var global = new Context("customers", 0, 7L, new RecordHeaders(), "node", new TaskId(-1, -1), 1000L, RAW_KEY, RAW_VALUE);
        final var exception = new RuntimeException("not json");

        errorHandling.setConsumeHandler(handler(CONTINUE_ON_FAIL, DLQ));
        final var resume = errorHandling.handle(global, consumerRecord(), exception);
        assertThat(resume.result()).isEqualTo(DeserializationExceptionHandler.Result.RESUME);
        assertThat(resume.deadLetterQueueRecords()).isEmpty();

        errorHandling.setConsumeHandler(handler(STOP_ON_FAIL, DLQ));
        final var fail = errorHandling.handle(global, consumerRecord(), exception);
        assertThat(fail.result()).isEqualTo(DeserializationExceptionHandler.Result.FAIL);
        assertThat(fail.deadLetterQueueRecords()).isEmpty();

        errorHandling.setProcessHandler(handler(CONTINUE_ON_FAIL, DLQ));
        final var process = errorHandling.handle(global, new Record<Object, Object>("key", "value", 1000L), exception);
        assertThat(process.result()).isEqualTo(ProcessingExceptionHandler.Result.RESUME);
        assertThat(process.deadLetterQueueRecords()).isEmpty();
    }

    // --- process ---------------------------------------------------------------------------------

    @Test
    @DisplayName("A process error writes a dead letter record with the raw source record, for continueOnFail and stopOnFail")
    void processErrorWritesDeadLetterRecord() {
        final var exception = new IllegalArgumentException("amount must not be negative");
        final var rec = new Record<Object, Object>("key", "value", 1000L);
        errorHandling.setProcessHandler(handler(CONTINUE_ON_FAIL, DLQ));
        final var resume = errorHandling.handle(context(), rec, exception);
        assertThat(resume.result()).isEqualTo(ProcessingExceptionHandler.Result.RESUME);
        assertDeadLetter(resume.deadLetterQueueRecords(), exception);

        errorHandling.setProcessHandler(handler(STOP_ON_FAIL, DLQ));
        final var fail = errorHandling.handle(context(), rec, exception);
        assertThat(fail.result()).isEqualTo(ProcessingExceptionHandler.Result.FAIL);
        assertDeadLetter(fail.deadLetterQueueRecords(), exception);
    }

    @Test
    @DisplayName("A process error that KSML stops at by design writes no dead letter record, whatever the handler")
    void processStopByDesignWritesNothing() {
        final var rec = new Record<Object, Object>("key", "value", 1000L);
        for (final var type : List.of(CONTINUE_ON_FAIL, STOP_ON_FAIL)) {
            errorHandling.setProcessHandler(handler(type, DLQ));
            for (final var exception : List.of(
                    new RuntimeException(new StreamsException("write failed")),
                    new RuntimeException(new SchemaRegistryUnreachableException("down", "check it", new IOException())),
                    new RuntimeException(new IOException("network")))) {
                final var response = errorHandling.handle(context(), rec, exception);
                assertThat(response.result()).as("%s, %s", type, exception.getCause()).isEqualTo(ProcessingExceptionHandler.Result.FAIL);
                assertThat(response.deadLetterQueueRecords()).as("%s, %s", type, exception.getCause()).isEmpty();
            }
        }
    }

    @Test
    @DisplayName("A record schema error is a problem of the record, so it is skipped and written to the dead letter topic")
    void processRecordSchemaErrorWritesDeadLetterRecord() {
        final var exception = new RuntimeException(new RecordSchemaException("unknown schema id", new IOException()));
        errorHandling.setProcessHandler(handler(CONTINUE_ON_FAIL, DLQ));
        final var response = errorHandling.handle(context(), new Record<Object, Object>("key", "value", 1000L), exception);
        assertThat(response.result()).isEqualTo(ProcessingExceptionHandler.Result.RESUME);
        assertDeadLetter(response.deadLetterQueueRecords(), exception);
    }

    // --- produce ---------------------------------------------------------------------------------

    @Test
    @DisplayName("A produce error writes a dead letter record for continueOnFail, stopOnFail and retryOnFail when it can not be retried; it has no key and value, because Kafka Streams freed them before the send")
    void produceErrorWritesDeadLetterRecord() {
        final var exception = new RuntimeException("send failed");
        // Kafka Streams frees the raw key and value of the input record before it sends a record
        final var freed = new Context("in", 3, 42L, new RecordHeaders(), "node", new TaskId(0, 3), 1000L, null, null);
        for (final var type : List.of(CONTINUE_ON_FAIL, STOP_ON_FAIL, RETRY_ON_FAIL)) {
            errorHandling.setProduceHandler(handler(type, DLQ));
            final var records = errorHandling.handle(freed, producerRecord(), exception).deadLetterQueueRecords();
            assertThat(records).as(type.name()).hasSize(1);
            final var rec = records.getFirst();
            assertThat(rec.topic()).isEqualTo(DLQ);
            assertThat(rec.key()).as(type.name()).isNull();
            assertThat(rec.value()).as(type.name()).isNull();
            assertThat(header(rec, HEADER_ERRORS_EXCEPTION)).isEqualTo(RuntimeException.class.getName());
            assertThat(header(rec, HEADER_ERRORS_OFFSET)).isEqualTo("42");
        }

        errorHandling.setProduceHandler(handler(RETRY_ON_FAIL, DLQ));
        final var fail = errorHandling.handle(freed, producerRecord(), exception);
        assertThat(fail.result()).isEqualTo(ProductionExceptionHandler.Result.FAIL);
    }

    @Test
    @DisplayName("A produce error that can be retried writes no dead letter record with retryOnFail, as Kafka Streams does")
    void retriableProduceErrorWritesNoDeadLetterRecord() {
        errorHandling.setProduceHandler(handler(RETRY_ON_FAIL, DLQ));
        final var retry = errorHandling.handle(context(), producerRecord(), new TimeoutException("broker is slow"));
        assertThat(retry.result()).isEqualTo(ProductionExceptionHandler.Result.RETRY);
        assertThat(retry.deadLetterQueueRecords()).isEmpty();
    }

    @Test
    @DisplayName("A dead letter record that could not be written gets no dead letter record of its own")
    void failedDeadLetterRecordWritesNoDeadLetterRecord() {
        errorHandling.setConsumeHandler(handler(CONTINUE_ON_FAIL, "consume_errors"));
        errorHandling.setProduceHandler(handler(CONTINUE_ON_FAIL, DLQ));
        for (final var topic : List.of(DLQ, "consume_errors")) {
            final var failed = new ProducerRecord<>(topic, RAW_KEY, RAW_VALUE);
            final var response = errorHandling.handle(context(), failed, new RuntimeException("topic does not exist"));
            assertThat(response.result()).isEqualTo(ProductionExceptionHandler.Result.RESUME);
            assertThat(response.deadLetterQueueRecords()).as(topic).isEmpty();
        }
    }

    @Test
    @DisplayName("A failed dead letter record is retried with retryOnFail, as Kafka Streams does")
    void failedDeadLetterRecordIsRetriedWithRetryOnFail() {
        errorHandling.setProduceHandler(handler(RETRY_ON_FAIL, DLQ));
        final var failed = new ProducerRecord<>(DLQ, RAW_KEY, RAW_VALUE);
        final var response = errorHandling.handle(context(), failed, new TimeoutException("topic not present in metadata"));
        assertThat(response.result()).isEqualTo(ProductionExceptionHandler.Result.RETRY);
        assertThat(response.deadLetterQueueRecords()).isEmpty();
    }

    @Test
    @DisplayName("A serialization error writes the source record to the dead letter topic for continueOnFail, stopOnFail and retryOnFail")
    void serializationErrorWritesDeadLetterRecord() {
        final var exception = new RuntimeException("can not serialize");
        errorHandling.setProduceHandler(handler(CONTINUE_ON_FAIL, DLQ));
        final var resume = errorHandling.handleSerializationError(context(), producerRecord(), exception, SerializationExceptionOrigin.VALUE);
        assertThat(resume.result()).isEqualTo(ProductionExceptionHandler.Result.RESUME);
        assertDeadLetter(resume.deadLetterQueueRecords(), exception);

        errorHandling.setProduceHandler(handler(STOP_ON_FAIL, DLQ));
        final var fail = errorHandling.handleSerializationError(context(), producerRecord(), exception, SerializationExceptionOrigin.VALUE);
        assertThat(fail.result()).isEqualTo(ProductionExceptionHandler.Result.FAIL);
        assertDeadLetter(fail.deadLetterQueueRecords(), exception);

        errorHandling.setProduceHandler(handler(RETRY_ON_FAIL, DLQ));
        final var retry = errorHandling.handleSerializationError(context(), producerRecord(), exception, SerializationExceptionOrigin.VALUE);
        assertThat(retry.result()).isEqualTo(ProductionExceptionHandler.Result.FAIL);
        assertDeadLetter(retry.deadLetterQueueRecords(), exception);
    }

    @Test
    @DisplayName("A dead letter record that can not be written and can not be retried gets no dead letter record of its own with retryOnFail")
    void failedDeadLetterRecordNotRetriableWritesNoDeadLetterRecord() {
        errorHandling.setProduceHandler(handler(RETRY_ON_FAIL, DLQ));
        final var failed = new ProducerRecord<>(DLQ, RAW_KEY, RAW_VALUE);
        final var response = errorHandling.handle(context(), failed, new RuntimeException("record too large"));
        assertThat(response.result()).isEqualTo(ProductionExceptionHandler.Result.FAIL);
        assertThat(response.deadLetterQueueRecords()).isEmpty();
    }

    @Test
    @DisplayName("A serialization error writes no dead letter record for a registry or network error with continueOnFail")
    void serializationErrorWithoutDeadLetterRecord() {
        errorHandling.setProduceHandler(handler(CONTINUE_ON_FAIL, DLQ));
        final var network = errorHandling.handleSerializationError(context(), producerRecord(),
                new RuntimeException(new IOException("network")), SerializationExceptionOrigin.KEY);
        assertThat(network.result()).isEqualTo(ProductionExceptionHandler.Result.FAIL);
        assertThat(network.deadLetterQueueRecords()).isEmpty();
    }

    @Test
    @DisplayName("A KSML producer still skips a record it can not serialize, as before")
    void producerSkipsUnserializableRecord() {
        errorHandling.setProduceHandler(handler(CONTINUE_ON_FAIL, DLQ));
        assertThat(errorHandling.skipUnserializableRecord("gen", "out", "k", "v", new RuntimeException(), SerializationExceptionOrigin.VALUE)).isTrue();
        errorHandling.setProduceHandler(handler(STOP_ON_FAIL, DLQ));
        assertThat(errorHandling.skipUnserializableRecord("gen", "out", "k", "v", new RuntimeException(), SerializationExceptionOrigin.VALUE)).isFalse();
    }
}
