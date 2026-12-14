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
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.streams.errors.ErrorHandlerContext;
import org.apache.kafka.streams.errors.ProcessingExceptionHandler;
import org.apache.kafka.streams.errors.ProductionExceptionHandler;
import org.apache.kafka.streams.errors.ProductionExceptionHandler.SerializationExceptionOrigin;
import org.apache.kafka.streams.errors.StreamsException;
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
import java.util.concurrent.TimeoutException;
import java.util.stream.Stream;

import static io.axual.ksml.execution.ErrorHandler.HandlerType.CONTINUE_ON_FAIL;
import static io.axual.ksml.execution.ErrorHandler.HandlerType.RETRY_ON_FAIL;
import static io.axual.ksml.execution.ErrorHandler.HandlerType.STOP_ON_FAIL;
import static org.assertj.core.api.Assertions.assertThat;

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

    // --- processing ------------------------------------------------------------------------------

    @Test
    @DisplayName("a continue-on-fail process handler returns FAIL for an error from Kafka Streams, such as a write that the produce handler stopped")
    void processingContinueOnFailStopsOnStreamsError() {
        errorHandling.setProcessHandler(handler(true, true, CONTINUE_ON_FAIL));
        final var exception = new RuntimeException("python error", new StreamsException("Error encountered sending record"));
        final var log = captureStdErr(() -> assertThat(errorHandling.handle(context, new Record<>("key", "value", 0L), exception))
                .isEqualTo(ProcessingExceptionHandler.ProcessingHandlerResponse.FAIL));
        assertThat(log).contains("KSML stops instead of skipping it");
    }

    @Test
    @DisplayName("a continue-on-fail process handler returns FAIL for a schema registry or network error, because the record may be fine")
    void processingContinueOnFailStopsOnRegistryError() {
        errorHandling.setProcessHandler(handler(true, true, CONTINUE_ON_FAIL));
        final var exception = new RuntimeException("could not serialize", new SerializationException(new UnknownHostException("registry")));
        assertThat(errorHandling.handle(context, new Record<>("key", "value", 0L), exception))
                .isEqualTo(ProcessingExceptionHandler.ProcessingHandlerResponse.FAIL);
    }

    @Test
    @DisplayName("a continue-on-fail process handler returns CONTINUE for an error in the record")
    void processingContinueOnFailContinuesOnRecordError() {
        errorHandling.setProcessHandler(handler(true, true, CONTINUE_ON_FAIL));
        assertThat(errorHandling.handle(context, new Record<>("key", "value", 0L), new RuntimeException("boom")))
                .isEqualTo(ProcessingExceptionHandler.ProcessingHandlerResponse.CONTINUE);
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
    @DisplayName("the serialization error log shows the HTTP status, title and detail of an Apicurio registry error")
    void serializationLogShowsRegistryProblem() {
        errorHandling.setProduceHandler(handler(true, false, CONTINUE_ON_FAIL));
        final var error = new SerializationException("Error serializing", unauthorized());
        final var log = captureStdErr(() -> errorHandling.skipUnserializableRecord("my_producer", "target-topic", "k", "v", error, SerializationExceptionOrigin.VALUE));
        assertThat(log).contains("could not serialize the record value for topic target-topic: ProblemDetails: HTTP 401, Unauthorized, Invalid credentials");
    }

    @Test
    @DisplayName("the fatal report describes an Apicurio registry error by its HTTP status, title and detail")
    void fatalReportShowsRegistryProblem() {
        final var log = captureStdErr(() -> FatalError.report(new RuntimeException(unauthorized())));
        assertThat(log).contains("Description: HTTP 401, Unauthorized, Invalid credentials");
    }

    @Test
    @DisplayName("the message of a registry client error holds its HTTP status, also when the error has no message")
    void messageOfRegistryClientError() {
        assertThat(ErrorHandling.messageOf(new StatusError(503, null))).isEqualTo("HTTP 503");
        assertThat(ErrorHandling.messageOf(new StatusError(404, "not found"))).isEqualTo("HTTP 404, not found");
        assertThat(ErrorHandling.messageOf(new ApiException())).isNull();
        assertThat(ErrorHandling.messageOf(new IllegalStateException("boom"))).isEqualTo("boom");
    }

    private static ProblemDetails unauthorized() {
        final var problem = new ProblemDetails();
        problem.setStatus(401);
        problem.setTitle("Unauthorized");
        problem.setDetail("Invalid credentials");
        return problem;
    }

    private static final class StatusError extends ApiException {
        private StatusError(int status, String message) {
            super(message);
            setResponseStatusCode(status);
        }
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
}
