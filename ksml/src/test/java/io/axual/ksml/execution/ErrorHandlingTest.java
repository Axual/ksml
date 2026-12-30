package io.axual.ksml.execution;

/*-
 * ========================LICENSE_START=================================
 * KSML
 * %%
 * Copyright (C) 2021 - 2024 Axual B.V.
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

import com.microsoft.kiota.ApiException;
import io.apicurio.registry.rest.client.models.ProblemDetails;
import io.axual.ksml.data.exception.RecordSchemaException;
import io.axual.ksml.data.exception.SchemaRegistryUnreachableException;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.streams.errors.DeserializationExceptionHandler;
import org.apache.kafka.streams.errors.ErrorHandlerContext;
import org.apache.kafka.streams.errors.ProcessingExceptionHandler;
import org.apache.kafka.streams.errors.ProductionExceptionHandler;
import org.apache.kafka.streams.errors.ProductionExceptionHandler.SerializationExceptionOrigin;
import org.apache.kafka.streams.errors.StreamsException;
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse;
import org.apache.kafka.streams.processor.api.Record;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.net.SocketException;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.util.Set;
import java.util.concurrent.TimeoutException;
import java.util.stream.Stream;

import static io.axual.ksml.execution.ErrorHandler.HandlerType.CONTINUE_ON_FAIL;
import static io.axual.ksml.execution.ErrorHandler.HandlerType.RETRY_ON_FAIL;
import static io.axual.ksml.execution.ErrorHandler.HandlerType.STOP_ON_FAIL;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@ExtendWith(MockitoExtension.class)
class ErrorHandlingTest {

    @Mock
    private ErrorHandlerContext context;

    private ErrorHandling errorHandling;

    @BeforeEach
    void setUp() {
        errorHandling = new ErrorHandling();
    }

    private static ErrorHandler handler(boolean log, boolean logPayload, ErrorHandler.HandlerType type) {
        return new ErrorHandler(log, "test.logger", logPayload, type);
    }

    private static ConsumerRecord<byte[], byte[]> consumerRecord() {
        return new ConsumerRecord<>("topic", 0, 0L, "key".getBytes(), "value".getBytes());
    }

    private static ProducerRecord<byte[], byte[]> producerRecord() {
        return new ProducerRecord<>("topic", "key".getBytes(), "value".getBytes());
    }

    // slf4j-simple writes to System.err
    private static String captureStdErr(Runnable runnable) {
        final var originalErr = System.err;
        final var captured = new ByteArrayOutputStream();
        System.setErr(new PrintStream(captured, true, StandardCharsets.UTF_8));
        try {
            runnable.run();
        } finally {
            System.setErr(originalErr);
        }
        return captured.toString(StandardCharsets.UTF_8);
    }

    // --- payload conversion ----------------------------------------------------------------------

    @Test
    @DisplayName("bytesToString renders null as a placeholder and bytes as base64")
    void bytesToStringHandlesNullAndValue() {
        assertThat(errorHandling.bytesToString(null)).isEqualTo("<NULL>");
        assertThat(errorHandling.bytesToString("data".getBytes())).startsWith("(base64)");
    }

    @Test
    @DisplayName("objectToString renders null as a placeholder and prefixes the value type")
    void objectToStringHandlesNullAndValue() {
        assertThat(errorHandling.objectToString(null)).isEqualTo("<NULL>");
        assertThat(errorHandling.objectToString("data")).isEqualTo("(string)data");
    }

    // --- deserialization -------------------------------------------------------------------------

    @Test
    @DisplayName("a continue-on-fail consume handler with payload logging returns CONTINUE")
    void deserializationContinueOnFailWithPayloadLogging() {
        errorHandling.setConsumeHandler(handler(true, true, CONTINUE_ON_FAIL));
        assertThat(errorHandling.handle(context, consumerRecord(), new RuntimeException("boom")).result())
                .isEqualTo(DeserializationExceptionHandler.Result.RESUME);
    }

    @Test
    @DisplayName("a stop-on-fail consume handler without payload logging returns FAIL")
    void deserializationStopOnFailWithoutPayloadLogging() {
        errorHandling.setConsumeHandler(handler(true, false, STOP_ON_FAIL));
        assertThat(errorHandling.handle(context, consumerRecord(), new RuntimeException("boom")).result())
                .isEqualTo(DeserializationExceptionHandler.Result.FAIL);
    }

    @Test
    @DisplayName("retry-on-fail is unsupported for deserialization handling")
    void deserializationRetryIsUnsupported() {
        errorHandling.setConsumeHandler(handler(false, false, RETRY_ON_FAIL));
        final var rec = consumerRecord();
        final var exception = new RuntimeException("boom");
        assertThatThrownBy(() -> errorHandling.handle(context, rec, exception))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    // --- processing ------------------------------------------------------------------------------

    @Test
    @DisplayName("a continue-on-fail process handler returns CONTINUE")
    void processingContinueOnFail() {
        errorHandling.setProcessHandler(handler(true, true, CONTINUE_ON_FAIL));
        assertThat(errorHandling.handle(context, new Record<>("key", "value", 0L), new RuntimeException("boom")).result())
                .isEqualTo(ProcessingExceptionHandler.Result.RESUME);
    }

    @Test
    @DisplayName("a continue-on-fail process handler returns FAIL for an error from Kafka Streams, such as a write that the produce handler stopped")
    void processingContinueOnFailStopsOnStreamsError() {
        errorHandling.setProcessHandler(handler(true, true, CONTINUE_ON_FAIL));
        final var exception = new RuntimeException("python error", new StreamsException("Error encountered sending record"));
        final var log = captureStdErr(() -> assertThat(errorHandling.handle(context, new Record<>("key", "value", 0L), exception).result())
                .isEqualTo(ProcessingExceptionHandler.Result.FAIL));
        assertThat(log).contains("KSML stops instead of skipping it");
    }

    @Test
    @DisplayName("a continue-on-fail process handler returns FAIL for a schema registry or network error, because the record may be fine")
    void processingContinueOnFailStopsOnRegistryError() {
        errorHandling.setProcessHandler(handler(true, true, CONTINUE_ON_FAIL));
        final var exception = new RuntimeException("could not serialize", new SerializationException(new UnknownHostException("registry")));
        assertThat(errorHandling.handle(context, new Record<>("key", "value", 0L), exception).result())
                .isEqualTo(ProcessingExceptionHandler.Result.FAIL);
    }

    @Test
    @DisplayName("a process handler accepts a missing record, as Kafka Streams passes for an error in a punctuation")
    void processingWithoutRecord() {
        errorHandling.setProcessHandler(handler(true, true, CONTINUE_ON_FAIL));
        assertThat(errorHandling.handle(context, (Record<?, ?>) null, new RuntimeException("boom")).result())
                .isEqualTo(ProcessingExceptionHandler.Result.RESUME);
    }

    @Test
    @DisplayName("without a record and without payload logging, the log says there is no record instead of masking it")
    void processingWithoutRecordWithoutPayloadLogging() {
        errorHandling.setProcessHandler(handler(true, false, CONTINUE_ON_FAIL));
        final var log = captureStdErr(() -> errorHandling.handle(context, (Record<?, ?>) null, new RuntimeException("boom")));
        assertThat(log).contains("<no record>").doesNotContain("*****");
    }

    @Test
    @DisplayName("a stop-on-fail process handler returns FAIL")
    void processingStopOnFail() {
        errorHandling.setProcessHandler(handler(false, false, STOP_ON_FAIL));
        assertThat(errorHandling.handle(context, new Record<>("key", "value", 0L), new RuntimeException("boom")).result())
                .isEqualTo(ProcessingExceptionHandler.Result.FAIL);
    }

    @Test
    @DisplayName("retry-on-fail is unsupported for processing handling")
    void processingRetryIsUnsupported() {
        errorHandling.setProcessHandler(handler(false, false, RETRY_ON_FAIL));
        final var rec = new Record<>("key", "value", 0L);
        final var exception = new RuntimeException("boom");
        assertThatThrownBy(() -> errorHandling.handle(context, rec, exception))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    // --- production ------------------------------------------------------------------------------

    @Test
    @DisplayName("a continue-on-fail produce handler returns CONTINUE")
    void productionContinueOnFail() {
        errorHandling.setProduceHandler(handler(true, true, CONTINUE_ON_FAIL));
        assertThat(errorHandling.handle(context, producerRecord(), new RuntimeException("boom")).result())
                .isEqualTo(ProductionExceptionHandler.Result.RESUME);
    }

    @Test
    @DisplayName("a stop-on-fail produce handler returns FAIL")
    void productionStopOnFail() {
        errorHandling.setProduceHandler(handler(false, false, STOP_ON_FAIL));
        assertThat(errorHandling.handle(context, producerRecord(), new RuntimeException("boom")).result())
                .isEqualTo(ProductionExceptionHandler.Result.FAIL);
    }

    @Test
    @DisplayName("a retry-on-fail produce handler returns RETRY for an error that can be retried")
    void productionRetryOnFail() {
        errorHandling.setProduceHandler(handler(true, true, RETRY_ON_FAIL));
        assertThat(errorHandling.handle(context, producerRecord(), new org.apache.kafka.common.errors.TimeoutException("boom")).result())
                .isEqualTo(ProductionExceptionHandler.Result.RETRY);
    }

    @Test
    @DisplayName("a retry-on-fail produce handler returns FAIL for an error that can not be retried, as Kafka Streams does")
    void productionRetryOnFailNotRetriable() {
        errorHandling.setProduceHandler(handler(true, true, RETRY_ON_FAIL));
        assertThat(errorHandling.handle(context, producerRecord(), new RecordTooLargeException("boom")).result())
                .isEqualTo(ProductionExceptionHandler.Result.FAIL);
    }

    // --- serialization ---------------------------------------------------------------------------

    private static ProducerRecord<Object, Object> unserializedRecord() {
        return new ProducerRecord<>("target-topic", "the-key", "the-value");
    }

    private static Exception serializationError() {
        return new RuntimeException("could not serialize", new IllegalArgumentException("not a valid enum symbol"));
    }

    @Test
    @DisplayName("a continue-on-fail produce handler resumes after a serialization error")
    void serializationContinueOnFail() {
        errorHandling.setProduceHandler(handler(true, false, CONTINUE_ON_FAIL));
        assertThat(errorHandling.handleSerializationError(context, unserializedRecord(), serializationError(), SerializationExceptionOrigin.VALUE).result())
                .isEqualTo(ProductionExceptionHandler.Result.RESUME);
    }

    @Test
    @DisplayName("a stop-on-fail produce handler fails after a serialization error")
    void serializationStopOnFail() {
        errorHandling.setProduceHandler(handler(true, false, STOP_ON_FAIL));
        assertThat(errorHandling.handleSerializationError(context, unserializedRecord(), serializationError(), SerializationExceptionOrigin.VALUE).result())
                .isEqualTo(ProductionExceptionHandler.Result.FAIL);
    }

    @Test
    @DisplayName("a retry-on-fail produce handler fails after a serialization error, because a retry gives the same error")
    void serializationRetryOnFailStops() {
        errorHandling.setProduceHandler(handler(false, false, RETRY_ON_FAIL));
        assertThat(errorHandling.handleSerializationError(context, unserializedRecord(), serializationError(), SerializationExceptionOrigin.VALUE).result())
                .isEqualTo(ProductionExceptionHandler.Result.FAIL);
    }

    @Test
    @DisplayName("a retry-on-fail produce handler with log: false logs nothing for a serialization error")
    void serializationRetryOnFailWithoutLog() {
        errorHandling.setProduceHandler(handler(false, false, RETRY_ON_FAIL));
        final var log = captureStdErr(() -> errorHandling.handleSerializationError(context, unserializedRecord(), serializationError(), SerializationExceptionOrigin.VALUE));
        assertThat(log).isEmpty();
    }

    static Stream<Exception> registryOrNetworkErrors() {
        return Stream.of(
                new SerializationException("Error serializing", new UnknownHostException("registry")),
                new RuntimeException(new RuntimeException(new SocketException("Network is unreachable"))),
                new SerializationException(new TimeoutException("registry too slow")),
                new SerializationException(new RestClientException("denied", 401, 40101)),
                new RuntimeException(new ApiException("denied") {
                    // Like the Apicurio ProblemDetails, a subclass of the Kiota ApiException
                }));
    }

    @ParameterizedTest
    @MethodSource("registryOrNetworkErrors")
    @DisplayName("a continue-on-fail produce handler stops for an error of the schema registry or the network")
    void serializationContinueOnFailStopsForRegistryOrNetworkError(Exception exception) {
        errorHandling.setProduceHandler(handler(true, false, CONTINUE_ON_FAIL));
        final var log = captureStdErr(() -> assertThat(errorHandling.handleSerializationError(context, unserializedRecord(), exception, SerializationExceptionOrigin.VALUE).result())
                .isEqualTo(ProductionExceptionHandler.Result.FAIL));
        assertThat(log).contains("KSML stops instead of skipping it");
        assertThat(errorHandling.skipUnserializableRecord("my_producer", "target-topic", "k", "v", exception, SerializationExceptionOrigin.VALUE)).isFalse();
    }

    private static Exception registryUnreachable() {
        return new SerializationException("could not serialize", new SchemaRegistryUnreachableException(
                "Schema registry https://sr did not answer within 10 seconds when KSML fetched schema id 42",
                "Check that the registry runs and that KSML can reach it.",
                new TimeoutException()));
    }

    private static Exception recordSchemaError() {
        return new SerializationException("could not read", new RecordSchemaException(
                "Schema registry https://sr does not know the schema (HTTP 404)",
                new RestClientException("Schema not found", 404, 40403)));
    }

    @Test
    @DisplayName("a continue-on-fail consume handler stops when the schema registry can not be reached")
    void deserializationContinueOnFailStopsWhenRegistryUnreachable() {
        errorHandling.setConsumeHandler(handler(true, false, CONTINUE_ON_FAIL));
        final var log = captureStdErr(() -> assertThat(errorHandling.handle(context, consumerRecord(), registryUnreachable()).result())
                .isEqualTo(DeserializationExceptionHandler.Result.FAIL));
        assertThat(log).contains("The schema registry can not be reached");
    }

    @Test
    @DisplayName("a continue-on-fail process handler stops when the schema registry can not be reached")
    void processingContinueOnFailStopsWhenRegistryUnreachable() {
        errorHandling.setProcessHandler(handler(true, false, CONTINUE_ON_FAIL));
        final var log = captureStdErr(() -> assertThat(errorHandling.handle(context, new Record<>("key", "value", 0L), registryUnreachable()).result())
                .isEqualTo(ProcessingExceptionHandler.Result.FAIL));
        assertThat(log).contains("The schema registry can not be reached");
    }

    @Test
    @DisplayName("a record with a wrong schema is logged with its reason and without a stack trace")
    void recordSchemaErrorIsLoggedWithoutStackTrace() {
        errorHandling.setConsumeHandler(handler(true, false, CONTINUE_ON_FAIL));
        final var log = captureStdErr(() -> errorHandling.handle(context, consumerRecord(), recordSchemaError()));
        assertThat(log).contains("Schema registry https://sr does not know the schema (HTTP 404)")
                .doesNotContain("\tat ");
    }

    @Test
    @DisplayName("a continue-on-fail process handler skips a record with a wrong schema, also when a registry error is the cause")
    void processingContinueOnFailSkipsRecordSchemaError() {
        errorHandling.setProcessHandler(handler(false, false, CONTINUE_ON_FAIL));
        assertThat(errorHandling.handle(context, new Record<>("key", "value", 0L), recordSchemaError()).result())
                .isEqualTo(ProcessingExceptionHandler.Result.RESUME);
    }

    @Test
    @DisplayName("a continue-on-fail produce handler stops when the schema registry can not be reached")
    void serializationContinueOnFailStopsWhenRegistryUnreachable() {
        errorHandling.setProduceHandler(handler(true, false, CONTINUE_ON_FAIL));
        final var log = captureStdErr(() -> assertThat(errorHandling.handleSerializationError(context, unserializedRecord(), registryUnreachable(), SerializationExceptionOrigin.VALUE).result())
                .isEqualTo(ProductionExceptionHandler.Result.FAIL));
        assertThat(log).contains("The schema registry can not be reached")
                .contains("for topic target-topic: SchemaRegistryUnreachableException: KSML schema registry error: Schema registry https://sr did not answer");
    }

    @Test
    @DisplayName("a continue-on-fail produce handler skips a record with a wrong schema, also when a registry error is the cause")
    void serializationContinueOnFailSkipsRecordSchemaError() {
        errorHandling.setProduceHandler(handler(false, false, CONTINUE_ON_FAIL));
        assertThat(errorHandling.handleSerializationError(context, unserializedRecord(), recordSchemaError(), SerializationExceptionOrigin.VALUE).result())
                .isEqualTo(ProductionExceptionHandler.Result.RESUME);
    }

    @Test
    @DisplayName("a data error is not an error of the schema registry or the network")
    void dataErrorIsNotRegistryOrNetworkError() {
        assertThat(ErrorHandling.isRegistryOrNetworkError(serializationError())).isFalse();
    }

    @Test
    @DisplayName("the serialization error log names the target topic and the reason, and masks the payload")
    void serializationLogWithoutPayload() {
        errorHandling.setProduceHandler(handler(true, false, CONTINUE_ON_FAIL));
        final var log = captureStdErr(() -> errorHandling.handleSerializationError(context, unserializedRecord(), serializationError(), SerializationExceptionOrigin.VALUE));
        assertThat(log)
                .contains("could not serialize the record value for topic target-topic: IllegalArgumentException: not a valid enum symbol")
                .contains("key=*****", "value=*****")
                .doesNotContain("the-key", "the-value");
    }

    @Test
    @DisplayName("the serialization error log shows the payload when logPayload is true")
    void serializationLogWithPayload() {
        errorHandling.setProduceHandler(handler(true, true, CONTINUE_ON_FAIL));
        final var log = captureStdErr(() -> errorHandling.handleSerializationError(context, unserializedRecord(), serializationError(), SerializationExceptionOrigin.KEY));
        assertThat(log)
                .contains("could not serialize the record key for topic target-topic")
                .contains("key=(string)the-key", "value=(string)the-value");
    }

    @Test
    @DisplayName("a KSML producer skips a record that can not be serialized only with continue-on-fail")
    void producerSerializationError() {
        errorHandling.setProduceHandler(handler(true, false, CONTINUE_ON_FAIL));
        assertThat(errorHandling.skipUnserializableRecord("my_producer", "target-topic", "k", "v", serializationError(), SerializationExceptionOrigin.VALUE)).isTrue();
        errorHandling.setProduceHandler(handler(true, false, STOP_ON_FAIL));
        assertThat(errorHandling.skipUnserializableRecord("my_producer", "target-topic", "k", "v", serializationError(), SerializationExceptionOrigin.VALUE)).isFalse();
        errorHandling.setProduceHandler(handler(true, false, RETRY_ON_FAIL));
        assertThat(errorHandling.skipUnserializableRecord("my_producer", "target-topic", "k", "v", serializationError(), SerializationExceptionOrigin.VALUE)).isFalse();
    }

    @Test
    @DisplayName("the KSML producer serialization error log names the producer, the topic and the reason")
    void producerSerializationErrorLog() {
        errorHandling.setProduceHandler(handler(true, false, CONTINUE_ON_FAIL));
        final var log = captureStdErr(() -> errorHandling.skipUnserializableRecord("my_producer", "target-topic", "the-key", "the-value", serializationError(), SerializationExceptionOrigin.VALUE));
        assertThat(log)
                .contains("could not serialize the record value for topic target-topic: IllegalArgumentException: not a valid enum symbol")
                .contains("producer=my_producer")
                .doesNotContain("the-key", "the-value");
    }

    @Test
    @DisplayName("the serialization error log shows the HTTP status, title and detail of an Apicurio registry error")
    void serializationLogShowsRegistryProblem() {
        errorHandling.setProduceHandler(handler(true, false, CONTINUE_ON_FAIL));
        final var problem = new ProblemDetails();
        problem.setStatus(401);
        problem.setTitle("Unauthorized");
        problem.setDetail("Invalid credentials");
        final var error = new SerializationException("Error serializing", problem);
        final var log = captureStdErr(() -> errorHandling.skipUnserializableRecord("my_producer", "target-topic", "k", "v", error, SerializationExceptionOrigin.VALUE));
        assertThat(log).contains("could not serialize the record value for topic target-topic: ProblemDetails: HTTP 401, Unauthorized, Invalid credentials");
    }

    @Test
    @DisplayName("the message of a registry client error holds its HTTP status, also when the error has no message")
    void messageOfRegistryClientError() {
        assertThat(ErrorHandling.messageOf(new StatusError(503, null))).isEqualTo("HTTP 503");
        assertThat(ErrorHandling.messageOf(new StatusError(404, "not found"))).isEqualTo("HTTP 404, not found");
        assertThat(ErrorHandling.messageOf(new ApiException())).isNull();
        assertThat(ErrorHandling.messageOf(new IllegalStateException("boom"))).isEqualTo("boom");
    }

    private static final class StatusError extends ApiException {
        private StatusError(int status, String message) {
            super(message);
            setResponseStatusCode(status);
        }
    }

    // --- uncaught exceptions ---------------------------------------------------------------------

    @Test
    @DisplayName("an uncaught topic authorization exception shuts down the client")
    void uncaughtTopicAuthorizationExceptionShutsDownClient() {
        final var cause = new TopicAuthorizationException(Set.of("secure-topic"));
        assertThat(errorHandling.uncaughtException(new StreamsException(cause)))
                .isEqualTo(StreamThreadExceptionResponse.SHUTDOWN_CLIENT);
    }

    @Test
    @DisplayName("an uncaught non-streams exception shuts down the client")
    void uncaughtNonStreamsExceptionShutsDownClient() {
        errorHandling.setProcessHandler(handler(true, true, STOP_ON_FAIL));
        assertThat(errorHandling.uncaughtException(new RuntimeException("boom")))
                .isEqualTo(StreamThreadExceptionResponse.SHUTDOWN_CLIENT);
    }
}
