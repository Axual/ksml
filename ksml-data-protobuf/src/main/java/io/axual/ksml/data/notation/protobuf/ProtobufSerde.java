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

import com.google.protobuf.DynamicMessage;
import io.axual.ksml.data.exception.BaseException;
import io.axual.ksml.data.exception.DataException;
import io.axual.ksml.data.mapper.NativeDataObjectMapper;
import io.axual.ksml.data.notation.NotationMetrics;
import io.axual.ksml.data.object.DataObject;
import io.axual.ksml.data.object.DataStruct;
import io.axual.ksml.data.type.DataType;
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
 * the header. Data that does not fit the message fails the record.</p>
 */
public class ProtobufSerde implements Serde<Object> {
    /**
     * The counter of records that fail, with the tags {@code topic}, {@code direction} and {@code reason}.
     */
    public static final String ERRORS_METRIC = "protobuf_errors";
    public static final String DIRECTION_READ = "read";
    public static final String DIRECTION_WRITE = "write";
    public static final String REASON_HEADER = "header";
    public static final String REASON_PARSE = "parse";

    private final String entryName;
    private final Serializer<Object> registrySerializer;
    private final ProtobufHeaderReader headerReader;
    private final ProtobufMessageMapper mapper;
    private final ProtobufStructSchema schema;
    private final NotationMetrics metrics;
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
        this.entryName = entryName;
        this.registrySerializer = registrySerializer;
        this.headerReader = headerReader;
        this.mapper = mapper;
        this.schema = schema;
        this.metrics = metrics;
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

    private DataStruct read(String topic, Headers headers, byte[] data) {
        if (data == null) return null;
        final var descriptor = schema.descriptor();
        final ProtobufRecordHeader header;
        try {
            header = headerReader.read(data, headers);
        } catch (ProtobufHeaderException e) {
            count(topic, REASON_HEADER);
            throw new ProtobufHeaderException(prefix(topic) + e.detail());
        }
        if (header.messageName() != null && !header.messageName().equals(descriptor.getName())) {
            count(topic, REASON_HEADER);
            throw new ProtobufHeaderException(prefix(topic) + "the record has message " + header.messageName()
                    + ", but the stream reads message " + descriptor.getName() + " (" + descriptor.getFullName() + ")");
        }
        final DynamicMessage message;
        try {
            message = DynamicMessage.parseFrom(descriptor, header.payloadInput(data));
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
        count(topic, DIRECTION_READ, reason);
    }

    private void count(String topic, String direction, String reason) {
        metrics.increment(ERRORS_METRIC, Map.of("topic", topic != null ? topic : "", "direction", direction, "reason", reason));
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

    private class ProtobufSerializer implements Serializer<Object> {
        @Override
        public void configure(Map<String, ?> configs, boolean isKey) {
            registrySerializer.configure(configs, isKey);
        }

        @Override
        public byte[] serialize(String topic, Object data) {
            return registrySerializer.serialize(topic, toMessage(topic, data));
        }

        @Override
        public byte[] serialize(String topic, Headers headers, Object data) {
            return registrySerializer.serialize(topic, headers, toMessage(topic, data));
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
    }

    /**
     * The serde mapper for {@link ProtobufSerde}. The serde maps between messages and KSML data itself, because it
     * knows the descriptor, so this mapper passes structs through in both directions.
     */
    public static class PassThroughMapper extends NativeDataObjectMapper {
        @Override
        public DataObject toDataObject(DataType expected, Object value) {
            if (value instanceof DataObject dataObject) return dataObject;
            return super.toDataObject(expected, value);
        }

        @Override
        public Object fromDataObject(DataObject value) {
            if (value instanceof DataStruct struct) return struct.isNull() ? null : struct;
            return super.fromDataObject(value);
        }
    }
}
