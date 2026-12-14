package io.axual.ksml.data.notation.protobuf;

/*-
 * ========================LICENSE_START=================================
 * KSML
 * %%
 * Copyright (C) 2021 - 2023 Axual B.V.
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

import io.axual.ksml.data.exception.BaseException;
import io.axual.ksml.data.exception.DataException;
import io.axual.ksml.data.mapper.DataObjectMapper;
import io.axual.ksml.data.notation.NotationSettings;
import io.axual.ksml.data.notation.base.BaseNotation;
import io.axual.ksml.data.notation.vendor.VendorNotationContext;
import io.axual.ksml.data.object.DataObject;
import io.axual.ksml.data.object.DataStruct;
import io.axual.ksml.data.serde.DataObjectSerde;
import io.axual.ksml.data.serde.SerdeSupplier;
import io.axual.ksml.data.type.DataType;
import io.axual.ksml.data.type.StructType;
import io.axual.ksml.data.util.ConvertUtil;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.serialization.Serde;

/**
 * The Protobuf notation. It does not extend VendorNotation, so that it can return its own serde.
 */
@Slf4j
public class ProtobufNotation extends BaseNotation {
    public static final String NOTATION_NAME = "protobuf";
    public static final DataType DEFAULT_TYPE = new StructType();
    static final String EXTRA_FIELDS_FAIL = "fail";
    static final String EXTRA_FIELDS_DROP = "drop";
    static final String WIRE_FORMAT_APICURIO = "apicurio";
    static final String WIRE_FORMAT_CONFLUENT = "confluent";
    // ProtobufSerde maps between messages and KSML data itself, so the outer serde passes its data through
    private static final DataObjectMapper<Object> SERDE_MAPPER = new DataObjectMapper<>() {
        @Override
        public DataObject toDataObject(DataType expected, Object value) {
            return value instanceof DataObject dataObject ? dataObject : ConvertUtil.convertNullToDataObject(expected);
        }

        @Override
        public Object fromDataObject(DataObject value) {
            return value;
        }
    };
    private final ProtobufSchemaLookup schemaLookup = new ProtobufSchemaLookup();
    private final ProtobufMessageMapper messageMapper;
    @Getter
    private final SerdeSupplier serdeSupplier;
    private final String namePrefix;
    private ProtobufVersionPinning versionPinner;
    private boolean versionPinnerMade;
    private ProtobufWriterSchemaCheck writerSchemaCheck;
    private ProtobufLostUnknownFields lostUnknownFields;

    public ProtobufNotation(VendorNotationContext context) {
        super(context);
        this.serdeSupplier = context != null ? context.serdeSupplier() : null;
        this.namePrefix = context != null ? context.vendorName() : null;
        requireOneOf(NotationSettings.WIRE_FORMAT, WIRE_FORMAT_APICURIO, WIRE_FORMAT_CONFLUENT);
        requireOneOf(NotationSettings.WRITER_SCHEMA_CHECK, ProtobufWriterSchemaCheck.FAIL, ProtobufWriterSchemaCheck.WARN);
        requireOneOf(NotationSettings.EXTRA_FIELDS, EXTRA_FIELDS_FAIL, EXTRA_FIELDS_DROP);
        this.messageMapper = EXTRA_FIELDS_DROP.equals(context().settings().get(NotationSettings.EXTRA_FIELDS))
                ? new ProtobufMessageMapper(new ProtobufDroppedExtraFields(context().entryName(), context().metrics()))
                : new ProtobufMessageMapper();
    }

    private void requireOneOf(String setting, String first, String second) {
        final var value = context().settings().get(setting);
        if (value != null && !value.equals(first) && !value.equals(second)) {
            throw new DataException("Notation '" + context().entryName() + "': the value '" + value + "' of setting '"
                    + setting + "' is not known. Use '" + first + "' or '" + second + "'.");
        }
    }

    @Override
    public String name() {
        return (namePrefix != null && !namePrefix.isEmpty() ? namePrefix + "_" : "") + NOTATION_NAME;
    }

    private static String side(boolean isKey) {
        return isKey ? "key" : "value";
    }

    @Override
    public SchemaUsage schemaUsage() {
        return SchemaUsage.SCHEMA_REQUIRED;
    }

    @Override
    public Serde<Object> serde(DataType type, boolean isKey) {
        if (defaultType().isAssignableFrom(type).isNotAssignable()) throw noSerdeFor(type);
        if (!(type instanceof StructType structType && structType.schema() instanceof ProtobufStructSchema schema)) {
            throw new DataException("Notation " + entryName() + " has no Protobuf message for the " + side(isKey)
                    + " type " + type + ". Name a message from a .proto file in the schema directory, such as \""
                    + entryName() + ":SensorData\"");
        }
        if (!(serdeSupplier instanceof ProtobufSerdeSupplier protobufSupplier)) throw noSerdeFor(type);

        // Create the serdes only when asked, so a missing registry URL gives no error when Protobuf is not used
        try (final var serde = serdeSupplier.get(type, isKey)) {
            final var protobufSerde = new ProtobufSerde(entryName(), serde.serializer(), protobufSupplier.headerReader(isKey),
                    messageMapper, schema, context().metrics(), context().internalTopicNames(), versionPinner(), writerSchemaCheck(), isKey);
            final var result = new DataObjectSerde(name(), protobufSerde.serializer(), protobufSerde.deserializer(), type, SERDE_MAPPER, context().nativeDataObjectMapper(), true);
            result.configure(context().serdeConfigs(), isKey);
            return result;
        }
    }

    @Override
    public void checkWrite(DataType type, boolean isKey) {
        if (!(type instanceof StructType structType && structType.schema() instanceof ProtobufStructSchema schema)) return;
        final var descriptor = schema.descriptor();
        if (descriptor != null && descriptor.getContainingType() != null
                && serdeSupplier instanceof ProtobufSerdeSupplier protobufSupplier && !protobufSupplier.writesNestedMessages()) {
            throw new DataException("Notation " + entryName() + " can not write the nested message " + descriptor.getFullName()
                    + " as the " + side(isKey) + " of a record, because the Apicurio wire format holds only the simple message name."
                    + " Use a message that is not nested, or set wireFormat to confluent");
        }
        // Checked on the local schema too, because the registry check runs only when KSML picks the version itself
        final var mismatch = descriptor != null && serdeSupplier instanceof ProtobufSerdeSupplier protobufSupplier
                && protobufSupplier.writesNestedMessages() ? ProtobufMessageIndexes.mismatch(descriptor) : null;
        if (mismatch != null) {
            throw new DataException("Notation " + entryName() + " can not write " + descriptor.getFullName() + " as the "
                    + side(isKey) + " of a record: " + mismatch);
        }
    }

    @Override
    public void checkWrite(DataType type, boolean isKey, String topic) {
        checkWrite(type, isKey);
        if (topic == null || !(type instanceof StructType structType && structType.schema() instanceof ProtobufStructSchema schema)) return;
        final var pinner = schema.descriptor() != null ? versionPinner() : null;
        // Picks the version at startup, so a topic without a matching version stops KSML before the first record
        if (pinner != null) pinner.pin(topic, isKey, schema.descriptor());
    }

    @Override
    public void checkWriteFrom(DataType type, DataType source) {
        if (!(type instanceof StructType structType && structType.schema() instanceof ProtobufStructSchema schema)
                || schema.descriptor() == null || !(source instanceof StructType sourceType) || sourceType.schema() == null) return;
        final var extraFields = ProtobufMessageMapper.extraFields(sourceType.schema(), schema.descriptor());
        if (extraFields.isEmpty()) return;
        final var message = schema.descriptor().getFullName();
        if (EXTRA_FIELDS_DROP.equals(context().settings().get(NotationSettings.EXTRA_FIELDS))) {
            log.warn("Notation {} drops the fields {} of {}, because Protobuf message {} does not have them (extraFields: drop)",
                    entryName(), extraFields, sourceType.schema().fullName(), message);
            return;
        }
        throw new DataException("Notation " + entryName() + " can not write " + sourceType.schema().fullName() + ": Protobuf message "
                + message + " has no fields " + extraFields + ". Remove them first, or set 'extraFields: drop' on the notation");
    }

    // Made when first needed, so a missing registry URL gives no error when Protobuf is not used
    private synchronized ProtobufVersionPinning versionPinner() {
        if (!versionPinnerMade && serdeSupplier instanceof ProtobufSerdeSupplier protobufSupplier) {
            versionPinner = protobufSupplier.versionPinner(entryName(), context().serdeConfigs());
        }
        versionPinnerMade = true;
        return versionPinner;
    }

    // Made when first needed and shared by the serdes of the notation, so each schema id is checked once
    private synchronized ProtobufWriterSchemaCheck writerSchemaCheck() {
        if (writerSchemaCheck == null) {
            final var schemas = serdeSupplier instanceof ProtobufSerdeSupplier protobufSupplier
                    ? protobufSupplier.writerSchemas(context().serdeConfigs()) : null;
            writerSchemaCheck = new ProtobufWriterSchemaCheck(entryName(), context().settings().get(NotationSettings.WRITER_SCHEMA_CHECK),
                    schemas, context().metrics());
        }
        return writerSchemaCheck;
    }

    @Override
    public void checkValue(DataType type, DataObject value) {
        if (!(type instanceof StructType structType && structType.schema() instanceof ProtobufStructSchema schema)) return;
        if (schema.descriptor() == null || !(value instanceof DataStruct struct) || struct.isNull()) return;
        try {
            messageMapper.check(struct, schema.descriptor());
        } catch (ProtobufWriteException e) {
            // No topic is known here, so the topic tag is "none". The record stops before the serializer, so it is counted only once
            ProtobufSerde.count(context().metrics(), null, ProtobufSerde.DIRECTION_WRITE, e.reason());
            throw new DataException("Notation " + entryName() + " can not write the value: " + BaseException.reasonOf(e), e);
        }
    }

    @Override
    public void checkFunctionResult(String function, DataType type, DataObject result, DataObject... inputs) {
        lostUnknownFields().check(function, type, result, inputs);
    }

    private synchronized ProtobufLostUnknownFields lostUnknownFields() {
        if (lostUnknownFields == null) lostUnknownFields = new ProtobufLostUnknownFields(entryName(), context().metrics());
        return lostUnknownFields;
    }

    @Override
    public SchemaLookup schemaLookup() {
        return schemaLookup;
    }

    @Override
    public String notationName() {
        return NOTATION_NAME;
    }

    @Override
    public String filenameExtension() {
        return ".proto";
    }

    @Override
    public DataType defaultType() {
        return DEFAULT_TYPE;
    }

    @Override
    public Converter converter() {
        return null;
    }

    @Override
    public SchemaParser schemaParser() {
        // Protobuf schemas are loaded by the schema lookup, which keeps the descriptor
        return null;
    }
}
