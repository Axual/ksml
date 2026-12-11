package io.axual.ksml.data.notation.protobuf;

/*-
 * ========================LICENSE_START=================================
 * KSML Data Library - PROTOBUF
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

import com.google.protobuf.DiscardUnknownFieldsParser;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Message;
import io.axual.ksml.data.exception.BaseException;
import io.axual.ksml.data.exception.DataException;
import io.axual.ksml.data.exception.RecordSchemaException;
import io.axual.ksml.data.exception.SchemaRegistryUnreachableException;
import io.axual.ksml.data.notation.InternalTopicNames;
import io.axual.ksml.data.notation.NotationMetrics;
import io.axual.ksml.data.object.DataObject;
import io.axual.ksml.data.object.DataStruct;
import io.axual.ksml.data.util.HiddenKeys;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serializer;

import java.io.IOException;
import java.util.Map;

/**
 * The serde of a Protobuf stream with a local schema.
 *
 * <p>Read: KSML reads the header of the record itself and parses the message once with the descriptor of the stream.
 * It calls no registry.</p>
 *
 * <p>Write: KSML maps the struct to a message of the descriptor and gives it to the registry serializer, which writes
 * the header. Data that does not fit the message fails the record. When the notation does not register schemas, the
 * serializer writes the id of the registered version that {@link ProtobufVersionPinner} picks for the topic.</p>
 *
 * <p>Internal topics and state stores: for a topic on the list of internal topics, KSML writes and reads its own
 * header ({@link ProtobufInternalHeader}) and calls no registry. The list is asked for each call, because Kafka
 * Streams can use one serde for a user topic and for an internal topic.</p>
 */
@Slf4j
public class ProtobufSerde implements Serde<Object> {
    /**
     * The counter of records that fail, with the tags {@code topic}, {@code direction} and {@code reason}.
     */
    public static final String ERRORS_METRIC = "protobuf_errors";
    public static final String DIRECTION_READ = "read";
    public static final String DIRECTION_WRITE = "write";
    public static final String REASON_HEADER = "header";
    public static final String REASON_PARSE = "parse";
    public static final String REASON_REGISTRY = "registry";
    public static final String REASON_SCHEMA = "schema";
    /**
     * The {@code topic} tag when no topic is known, for example for the result of a Python function.
     */
    public static final String NO_TOPIC = "none";

    private final String entryName;
    private final Serializer<Object> registrySerializer;
    private final ProtobufHeaderReader headerReader;
    private final ProtobufMessageMapper mapper;
    private final ProtobufStructSchema schema;
    private final NotationMetrics metrics;
    private final InternalTopicNames internalTopics;
    private final ProtobufVersionPinning versionPinner;
    private final ProtobufWriterSchemaCheck writerSchemaCheck;
    private final boolean isKey;
    private final ProtobufHeaderReader internalHeaderReader;
    private final long descriptorId;
    private final String role;
    private final ProtobufSerializer serializer = new ProtobufSerializer();
    private final ProtobufDeserializer deserializer = new ProtobufDeserializer();

    /**
     * @param entryName          the name of the notation entry, for errors
     * @param registrySerializer the Apicurio or Confluent serializer that writes the header
     * @param headerReader       the reader of the record header
     * @param mapper             the mapper between messages and KSML data
     * @param schema             the schema of the stream, with its descriptor
     * @param metrics            the metrics to count failures in
     * @param isKey              whether this serde is for record keys
     */
    public ProtobufSerde(String entryName, Serializer<Object> registrySerializer, ProtobufHeaderReader headerReader,
                         ProtobufMessageMapper mapper, ProtobufStructSchema schema, NotationMetrics metrics, boolean isKey) {
        this(entryName, registrySerializer, headerReader, mapper, schema, metrics, new InternalTopicNames(), isKey);
    }

    /**
     * @param entryName          the name of the notation entry, for errors
     * @param registrySerializer the Apicurio or Confluent serializer that writes the header
     * @param headerReader       the reader of the record header
     * @param mapper             the mapper between messages and KSML data
     * @param schema             the schema of the stream, with its descriptor
     * @param metrics            the metrics to count failures in
     * @param internalTopics     the internal topics of the app, which get KSML's own header
     * @param isKey              whether this serde is for record keys
     */
    public ProtobufSerde(String entryName, Serializer<Object> registrySerializer, ProtobufHeaderReader headerReader,
                         ProtobufMessageMapper mapper, ProtobufStructSchema schema, NotationMetrics metrics,
                         InternalTopicNames internalTopics, boolean isKey) {
        this(entryName, registrySerializer, headerReader, mapper, schema, metrics, internalTopics, null, null, isKey);
    }

    /**
     * @param entryName          the name of the notation entry, for errors
     * @param registrySerializer the Apicurio or Confluent serializer that writes the header
     * @param headerReader       the reader of the record header
     * @param mapper             the mapper between messages and KSML data
     * @param schema             the schema of the stream, with its descriptor
     * @param metrics            the metrics to count failures in
     * @param internalTopics     the internal topics of the app, which get KSML's own header
     * @param versionPinner      the picker of the registered version to write, or null when the registry serializer
     *                           registers or picks the schema itself
     * @param writerSchemaCheck  the check of the producer's schema of each schema id, or null for no check
     * @param isKey              whether this serde is for record keys
     */
    @SuppressWarnings("java:S107") // the parts of the serde, each given by the notation
    public ProtobufSerde(String entryName, Serializer<Object> registrySerializer, ProtobufHeaderReader headerReader,
                         ProtobufMessageMapper mapper, ProtobufStructSchema schema, NotationMetrics metrics,
                         InternalTopicNames internalTopics, ProtobufVersionPinning versionPinner,
                         ProtobufWriterSchemaCheck writerSchemaCheck, boolean isKey) {
        this.entryName = entryName;
        this.writerSchemaCheck = writerSchemaCheck;
        this.versionPinner = versionPinner;
        this.registrySerializer = registrySerializer;
        this.headerReader = headerReader;
        this.mapper = mapper;
        this.schema = schema;
        this.metrics = metrics;
        this.internalTopics = internalTopics != null ? internalTopics : new InternalTopicNames();
        this.isKey = isKey;
        this.internalHeaderReader = ProtobufInternalHeader.reader(isKey);
        this.descriptorId = schema.descriptor() != null ? ProtobufDescriptorIds.keep(schema.descriptor()) : 0L;
        this.role = isKey ? "key" : "value";
    }

    @Override
    public Serializer<Object> serializer() {
        return serializer;
    }

    @Override
    public Deserializer<Object> deserializer() {
        return deserializer;
    }

    private void count(String topic, String direction, String reason) {
        count(metrics, topic, direction, reason);
    }

    static void count(NotationMetrics metrics, String topic, String direction, String reason) {
        try {
            metrics.increment(ERRORS_METRIC, Map.of("topic", topic != null && !topic.isBlank() ? topic : NO_TOPIC, "direction", direction, "reason", reason));
        } catch (RuntimeException e) {
            // The error of the record must reach the user, also when it can not be counted
            log.warn("Could not count a Protobuf {} error: {}", direction, e.getMessage());
        }
    }

    private class ProtobufSerializer implements Serializer<Object> {
        @Override
        public void configure(Map<String, ?> configs, boolean isKey) {
            registrySerializer.configure(configs, isKey);
        }

        @Override
        public byte[] serialize(String topic, Object data) {
            return serialize(topic, null, data);
        }

        @Override
        public byte[] serialize(String topic, Headers headers, Object data) {
            final var internal = internalTopics.contains(topic);
            // Equal keys must give equal bytes in stores and internal topics, also with other unknown fields
            final var message = toMessage(topic, isKey && internal && data instanceof DataObject value ? HiddenKeys.strip(value) : data);
            if (internal) {
                // No bytes for no value: a tombstone stays a tombstone
                return message == null ? null : ProtobufInternalHeader.write(protobufMessage(topic, message), descriptorId, isKey);
            }
            try {
                final var target = versionPinner != null && message instanceof Message
                        ? versionPinner.pin(topic, isKey, schema.descriptor()).serializer()
                        : registrySerializer;
                return headers != null ? target.serialize(topic, headers, message) : target.serialize(topic, message);
            } catch (RuntimeException e) {
                // The message is valid here, so a failure comes from the registry or from a registry without a matching version
                if (message instanceof Message) {
                    count(topic, DIRECTION_WRITE, e instanceof ProtobufVersionPinner.NoMatchingVersionException ? REASON_SCHEMA : REASON_REGISTRY);
                }
                final var unreachable = RegistryCallGuard.findCause(e, SchemaRegistryUnreachableException.class);
                throw unreachable != null ? unreachable.forTopic(topic) : e;
            }
        }

        private Message protobufMessage(String topic, Object message) {
            if (message instanceof Message protobufMessage) return protobufMessage;
            throw new DataException("Notation " + entryName + " can not write the " + role + " of a record to topic " + topic
                    + ": expected a Protobuf message, but got " + message.getClass().getSimpleName());
        }

        private Object toMessage(String topic, Object data) {
            if (!(data instanceof DataStruct struct)) return data;
            if (struct.isNull()) return null;
            try {
                return mapper.toMessage(struct, schema.descriptor());
            } catch (ProtobufWriteException e) {
                count(topic, DIRECTION_WRITE, e.reason());
                throw new DataException("Notation " + entryName + " can not write the " + role + " of a record to topic " + topic + ": " + BaseException.reasonOf(e), e);
            }
        }

        @Override
        public void close() {
            registrySerializer.close();
        }
    }

    private class ProtobufDeserializer implements Deserializer<Object> {
        @Override
        public Object deserialize(String topic, byte[] data) {
            return read(topic, null, data);
        }

        @Override
        public Object deserialize(String topic, Headers headers, byte[] data) {
            return read(topic, headers, data);
        }

        private DataStruct read(String topic, Headers headers, byte[] data) {
            if (data == null) return null;
            final var descriptor = schema.descriptor();
            final var internal = internalTopics.contains(topic);
            final ProtobufRecordHeader header;
            try {
                header = internal ? internalHeaderReader.read(data, headers) : headerReader.read(data, headers);
            } catch (ProtobufHeaderException e) {
                count(topic, REASON_HEADER);
                throw new RecordSchemaException(prefix(topic) + e.detail(), e);
            }
            if (header.messageName() != null && !header.messageName().equals(descriptor.getName())
                    && (internal || writerSchemaCheck == null || !writerSchemaCheck.readsOtherName(topic, header.messageName(), descriptor))) {
                count(topic, REASON_HEADER);
                throw new RecordSchemaException(prefix(topic) + "the record has message " + header.messageName()
                        + ", but the stream reads message " + descriptor.getName() + " (" + descriptor.getFullName() + ")");
            }
            if (!internal && writerSchemaCheck != null) {
                final var failure = writerSchemaCheck.check(topic, header, descriptor);
                if (failure != null) {
                    count(topic, failure.reason());
                    throw new RecordSchemaException(prefix(topic) + failure.detail());
                }
            }
            final DynamicMessage message;
            try {
                // Equal keys must be equal also in a table store that uses its input topic as changelog
                message = isKey
                        ? DiscardUnknownFieldsParser.wrap(DynamicMessage.getDefaultInstance(descriptor).getParserForType()).parseFrom(header.payloadInput(data))
                        : DynamicMessage.parseFrom(descriptor, header.payloadInput(data));
            } catch (IOException e) {
                count(topic, REASON_PARSE);
                throw new DataException(prefix(topic) + "the message does not parse as " + descriptor.getFullName() + ": " + e.getMessage(), e);
            }
            return mapper.toDataObject(message, schema);
        }

        private String prefix(String topic) {
            return "Notation " + entryName + " can not read the " + role + " of a record on topic " + topic + ": ";
        }

        private void count(String topic, String reason) {
            ProtobufSerde.this.count(topic, DIRECTION_READ, reason);
        }
    }
}
