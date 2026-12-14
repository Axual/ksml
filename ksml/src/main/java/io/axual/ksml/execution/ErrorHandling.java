package io.axual.ksml.execution;

/*-
 * ========================LICENSE_START=================================
 * KSML
 * %%
 * Copyright (C) 2021 - 2025 Axual B.V.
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
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.streams.errors.DeserializationExceptionHandler;
import org.apache.kafka.streams.errors.ErrorHandlerContext;
import org.apache.kafka.streams.errors.ProcessingExceptionHandler;
import org.apache.kafka.streams.errors.ProductionExceptionHandler;
import org.apache.kafka.streams.errors.StreamsException;
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler;
import org.apache.kafka.streams.processor.api.Record;
import org.graalvm.polyglot.PolyglotException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.TimeoutException;
import java.util.function.Predicate;
import java.util.stream.Collectors;

@Slf4j
public class ErrorHandling {
    private static final String DATA_MASK = "*****";
    private static final String DATA_NULL = "<NULL>";
    private static final String DATA_NO_RECORD = "<no record>";
    private static final String FIELD_NULL = "<null>";
    private static final String STRING_PREFIX = "(string)";
    private static final int MAX_CAUSE_DEPTH = 50;
    private static final String REGISTRY_UNREACHABLE_STOP = "The schema registry can not be reached, which is not a problem of the record, so KSML stops instead of skipping it";
    // Errors of the Confluent and the Apicurio (Kiota) schema registry clients
    private static final Set<String> REGISTRY_CLIENT_ERRORS = Set.of(
            "io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException",
            "com.microsoft.kiota.ApiException");

    private ErrorHandler consumeHandler;
    private ErrorHandler processHandler;
    private ErrorHandler produceHandler;

    private Logger consumeExceptionLogger;
    private Logger produceExceptionLogger;
    private Logger processExceptionLogger;

    public void setConsumeHandler(ErrorHandler consumeHandler) {
        this.consumeHandler = consumeHandler;
        this.consumeExceptionLogger = LoggerFactory.getLogger(consumeHandler.loggerName());
    }

    public void setProcessHandler(ErrorHandler processHandler) {
        this.processHandler = processHandler;
        this.processExceptionLogger = LoggerFactory.getLogger(processHandler.loggerName());
    }

    public void setProduceHandler(ErrorHandler produceHandler) {
        this.produceHandler = produceHandler;
        this.produceExceptionLogger = LoggerFactory.getLogger(produceHandler.loggerName());
    }

    public StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse uncaughtException(Throwable throwable) {
        if (throwable instanceof StreamsException streamsException) {
            if (streamsException.getCause() instanceof TopicAuthorizationException topicAuthorizationException && !topicAuthorizationException.unauthorizedTopics().isEmpty()) {
                log.error("Topic authorization exception was thrown. Please create / grant access to the following topics: \n"
                        + topicAuthorizationException.unauthorizedTopics().stream().map(t -> "  * " + t + "\n").collect(Collectors.joining()));
            }
        } else {
            processExceptionLogger.error("Caught unhandled exception, stopping this KSML instance", throwable);
        }
        // Stop only the current instance of KSML
        return StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.SHUTDOWN_CLIENT;
    }

    public String bytesToString(byte[] data) {
        return data == null ? DATA_NULL : "(base64)" + Base64.getEncoder().encodeToString(data);
    }

    public String objectToString(Object data) {
        return data == null ? DATA_NULL : STRING_PREFIX + data;
    }

    private static final String ERROR_FORMAT = "{} error:\n  topic={}\n  partition={}\n  offset={}\n  processorNodeId={}\n  taskId={}\n  timestamp={}\n  key={}\n  value={}\n";
    private static final String RECORD_SCHEMA_ERROR_FORMAT = ERROR_FORMAT + "  error={}\n";

    private void logError(Logger logger, String errorType, ErrorHandlerContext context, String key, String value, Exception exception) {
        final var recordSchemaError = findCause(exception, RecordSchemaException.class);
        final var topic = context.topic() != null ? context.topic() : FIELD_NULL;
        final var nodeId = context.processorNodeId() != null ? context.processorNodeId() : FIELD_NULL;
        if (recordSchemaError != null) {
            // The schema of the record is wrong, so a stack trace adds nothing
            logger.error(RECORD_SCHEMA_ERROR_FORMAT, errorType, topic, context.partition(), context.offset(), nodeId,
                    context.taskId(), context.timestamp(), key, value, recordSchemaError.getMessage());
        } else {
            logger.error(ERROR_FORMAT, errorType, topic, context.partition(), context.offset(), nodeId,
                    context.taskId(), context.timestamp(), key, value, exception);
        }
    }

    public DeserializationExceptionHandler.Response handle(ErrorHandlerContext context, ConsumerRecord<byte[], byte[]> rec, Exception exception) {
        if (consumeHandler.log()) {
            // log record
            String key = consumeHandler.logPayload() ? bytesToString(rec.key()) : DATA_MASK;
            String value = consumeHandler.logPayload() ? bytesToString(rec.value()) : DATA_MASK;
            logError(consumeExceptionLogger, "Deserialization", context, key, value, exception);
        }
        if (isRegistryUnreachable(exception)) {
            if (consumeHandler.log()) consumeExceptionLogger.error(REGISTRY_UNREACHABLE_STOP);
            return DeserializationExceptionHandler.Response.fail();
        }
        return switch (consumeHandler.handlerType()) {
            case CONTINUE_ON_FAIL -> DeserializationExceptionHandler.Response.resume();
            case STOP_ON_FAIL -> DeserializationExceptionHandler.Response.fail();
            default ->
                    throw new UnsupportedOperationException("Unsupported deserialization error handler type. Only CONTINUE_ON_FAIL or STOP_ON_FAIL are allowed.");
        };
    }

    public ProcessingExceptionHandler.Response handle(ErrorHandlerContext context, Record<?, ?> rec, Exception exception) {
        if (processHandler.log()) {
            // log record
            // Kafka Streams passes no record for an error in a punctuation
            String key = DATA_NO_RECORD;
            String value = DATA_NO_RECORD;
            if (rec != null) {
                key = processHandler.logPayload() ? objectToString(rec.key()) : DATA_MASK;
                value = processHandler.logPayload() ? objectToString(rec.value()) : DATA_MASK;
            }
            logError(processExceptionLogger, "Processing", context, key, value, exception);
        }
        return switch (processHandler.handlerType()) {
            case CONTINUE_ON_FAIL -> {
                // Kafka Streams also passes errors from writing a record here, after the produce handler chose to stop
                if (hasCause(exception, StreamsException.class)) {
                    if (processHandler.log()) {
                        processExceptionLogger.error("The error comes from Kafka Streams, for example from writing a record, so KSML stops instead of skipping it");
                    }
                    yield ProcessingExceptionHandler.Response.fail();
                }
                if (isRegistryUnreachable(exception)) {
                    if (processHandler.log()) processExceptionLogger.error(REGISTRY_UNREACHABLE_STOP);
                    yield ProcessingExceptionHandler.Response.fail();
                }
                if (isRecordSchemaError(exception)) yield ProcessingExceptionHandler.Response.resume();
                // The record may be fine, so skipping it could lose a good record
                if (isRegistryOrNetworkError(exception)) {
                    if (processHandler.log()) {
                        processExceptionLogger.error("The error comes from the schema registry or the network, not from the record, so KSML stops instead of skipping it");
                    }
                    yield ProcessingExceptionHandler.Response.fail();
                }
                yield ProcessingExceptionHandler.Response.resume();
            }
            case STOP_ON_FAIL -> ProcessingExceptionHandler.Response.fail();
            default ->
                    throw new UnsupportedOperationException("Unsupported processing error handler type. Only CONTINUE_ON_FAIL or STOP_ON_FAIL are allowed.");
        };
    }

    public ProductionExceptionHandler.Response handle(ErrorHandlerContext context, ProducerRecord<byte[], byte[]> rec, Exception exception) {
        if (produceHandler.log()) {
            // log record
            String key = produceHandler.logPayload() ? bytesToString(rec.key()) : DATA_MASK;
            String value = produceHandler.logPayload() ? bytesToString(rec.value()) : DATA_MASK;
            logError(produceExceptionLogger, "Produce", context, key, value, exception);
        }
        return switch (produceHandler.handlerType()) {
            case CONTINUE_ON_FAIL -> ProductionExceptionHandler.Response.resume();
            case STOP_ON_FAIL -> ProductionExceptionHandler.Response.fail();
            case RETRY_ON_FAIL -> ProductionExceptionHandler.Response.retry();
        };
    }

    /**
     * Handles a record that Kafka Streams could not serialize before it writes the record to a topic.
     *
     * @param context   the context of the record that caused the error
     * @param rec       the record with the key and value before serialization
     * @param exception the error of the serializer
     * @param origin    whether the key or the value could not be serialized
     * @return resume for {@code continueOnFail}, fail for {@code stopOnFail} and {@code retryOnFail}, and
     * fail for an error of the schema registry or the network
     */
    public ProductionExceptionHandler.Response handleSerializationError(ErrorHandlerContext context, ProducerRecord<?, ?> rec, Exception exception, ProductionExceptionHandler.SerializationExceptionOrigin origin) {
        final var details = String.format("  sourceTopic=%s%n  partition=%d%n  offset=%d%n  processorNodeId=%s%n  taskId=%s%n  timestamp=%d%n",
                context.topic() != null ? context.topic() : FIELD_NULL,
                context.partition(),
                context.offset(),
                context.processorNodeId() != null ? context.processorNodeId() : FIELD_NULL,
                context.taskId(),
                context.timestamp());
        return logAndDecideToSkip(rec.topic(), rec.key(), rec.value(), exception, origin, details)
                ? ProductionExceptionHandler.Response.resume()
                : ProductionExceptionHandler.Response.fail();
    }

    /**
     * Handles a record that a KSML producer could not serialize.
     *
     * @param producerName the name of the producer
     * @param topic        the topic the record was meant for
     * @param key          the key before serialization
     * @param value        the value before serialization
     * @param exception    the error of the serializer
     * @param origin       whether the key or the value could not be serialized
     * @return true when the record must be skipped, false when KSML must stop
     */
    public boolean skipUnserializableRecord(String producerName, String topic, Object key, Object value, Exception exception, ProductionExceptionHandler.SerializationExceptionOrigin origin) {
        return logAndDecideToSkip(topic, key, value, exception, origin, String.format("  producer=%s%n", producerName));
    }

    private boolean logAndDecideToSkip(String topic, Object key, Object value, Exception exception, ProductionExceptionHandler.SerializationExceptionOrigin origin, String details) {
        if (produceHandler.log() && produceExceptionLogger.isErrorEnabled()) {
            produceExceptionLogger.error("Serialization error: could not serialize the record {} for topic {}: {}\n{}  key={}\n  value={}\n",
                    origin.name().toLowerCase(Locale.ROOT),
                    topic,
                    rootCauseMessage(exception),
                    details,
                    produceHandler.logPayload() ? objectToString(key) : DATA_MASK,
                    produceHandler.logPayload() ? objectToString(value) : DATA_MASK,
                    exception);
        }
        if (isRegistryUnreachable(exception)) {
            if (produceHandler.log()) produceExceptionLogger.error(REGISTRY_UNREACHABLE_STOP);
            return false;
        }
        return switch (produceHandler.handlerType()) {
            case CONTINUE_ON_FAIL -> {
                // The record may be fine, so skipping it could lose a good record
                final var skip = isRecordSchemaError(exception) || !isRegistryOrNetworkError(exception);
                if (!skip && produceHandler.log()) {
                    produceExceptionLogger.error("The error comes from the schema registry or the network, not from the record, so KSML stops instead of skipping it");
                }
                yield skip;
            }
            case STOP_ON_FAIL -> false;
            case RETRY_ON_FAIL -> {
                if (produceHandler.log()) {
                    produceExceptionLogger.error("A record that can not be serialized can not be retried, stopping KSML");
                }
                yield false;
            }
        };
    }

    /**
     * Returns true when a serializer error comes from the network or the schema registry client, for
     * example when the registry can not be reached or refuses the login. KSML can not depend on the
     * registry clients here, so their exceptions are matched by class name.
     */
    static boolean isRegistryOrNetworkError(Throwable throwable) {
        return anyCause(throwable, cause -> cause instanceof IOException || cause instanceof TimeoutException || isRegistryClientError(cause));
    }

    /**
     * Returns true when KSML's own registry client found that the schema registry can not be reached. KSML always
     * stops then, whatever the error handler says.
     */
    static boolean isRegistryUnreachable(Throwable throwable) {
        return hasCause(throwable, SchemaRegistryUnreachableException.class);
    }

    /**
     * Returns true when the schema of the record is wrong, for example a bad header or a schema id that the
     * registry does not know. The error handler decides, also when a registry error is a cause.
     */
    static boolean isRecordSchemaError(Throwable throwable) {
        return hasCause(throwable, RecordSchemaException.class);
    }

    private static boolean hasCause(Throwable throwable, Class<? extends Throwable> type) {
        return anyCause(throwable, type::isInstance);
    }

    private static <T extends Throwable> T findCause(Throwable throwable, Class<T> type) {
        var cause = throwable;
        for (var depth = 0; cause != null && depth < MAX_CAUSE_DEPTH; depth++) {
            if (cause instanceof PolyglotException polyglot && polyglot.isHostException()) cause = polyglot.asHostException();
            if (type.isInstance(cause)) return type.cast(cause);
            cause = cause.getCause();
        }
        return null;
    }

    private static boolean anyCause(Throwable throwable, Predicate<Throwable> test) {
        var cause = throwable;
        for (var depth = 0; cause != null && depth < MAX_CAUSE_DEPTH; depth++) {
            // GraalVM wraps each Java error that passes through Python code in a PolyglotException
            if (cause instanceof PolyglotException polyglot && polyglot.isHostException()) cause = polyglot.asHostException();
            if (test.test(cause)) return true;
            cause = cause.getCause();
        }
        return false;
    }

    private static boolean isRegistryClientError(Throwable throwable) {
        for (Class<?> type = throwable.getClass(); type != null; type = type.getSuperclass()) {
            if (REGISTRY_CLIENT_ERRORS.contains(type.getName())) return true;
        }
        return false;
    }

    private static String rootCauseMessage(Throwable throwable) {
        var cause = throwable;
        // The registry error has the clear message, its causes only have the client's
        while (cause.getCause() != null && !(cause instanceof SchemaRegistryUnreachableException)) {
            cause = cause.getCause();
        }
        final var message = messageOf(cause);
        return cause.getClass().getSimpleName() + (message != null ? ": " + message : "");
    }

    /**
     * Returns the message of an error. An error of the Apicurio registry client often has no message, so for it
     * the HTTP status, the title and the detail of the registry's answer are returned instead.
     *
     * @param error the error
     * @return the message, or null when the error has none
     */
    static String messageOf(Throwable error) {
        if (!(error instanceof ApiException apiError)) return error.getMessage();
        final var parts = new ArrayList<String>();
        var status = apiError.getResponseStatusCode();
        if (error instanceof ProblemDetails problem) {
            if (problem.getStatus() != null) status = problem.getStatus();
            addText(parts, problem.getTitle());
            addText(parts, problem.getDetail());
        }
        addText(parts, error.getMessage());
        if (status > 0) parts.addFirst("HTTP " + status);
        return parts.isEmpty() ? null : String.join(", ", parts);
    }

    private static void addText(List<String> parts, String text) {
        if (text != null && !text.isBlank() && !parts.contains(text)) parts.add(text);
    }
}
