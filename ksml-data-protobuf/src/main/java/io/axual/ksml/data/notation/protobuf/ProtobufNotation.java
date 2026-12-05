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
import io.axual.ksml.data.notation.base.BaseNotation;
import io.axual.ksml.data.notation.vendor.VendorNotationContext;
import io.axual.ksml.data.object.DataObject;
import io.axual.ksml.data.object.DataStruct;
import io.axual.ksml.data.serde.DataObjectSerde;
import io.axual.ksml.data.serde.SerdeSupplier;
import io.axual.ksml.data.type.DataType;
import io.axual.ksml.data.type.StructType;
import lombok.Getter;
import org.apache.kafka.common.serialization.Serde;

/**
 * The Protobuf notation. It does not extend VendorNotation, so that it can return its own serde.
 */
public class ProtobufNotation extends BaseNotation {
    public static final String NOTATION_NAME = "protobuf";
    public static final DataType DEFAULT_TYPE = new StructType();
    private static final DataObjectMapper<Object> PASS_THROUGH_MAPPER = new ProtobufSerde.PassThroughMapper();
    private final ProtobufSchemaLookup schemaLookup = new ProtobufSchemaLookup();
    private final ProtobufMessageMapper messageMapper = new ProtobufMessageMapper();
    private final ProtobufSchemaParser protobufSchemaParser;
    @Getter
    private final SerdeSupplier serdeSupplier;
    private final DataObjectMapper<Object> serdeMapper;
    private final String namePrefix;

    public ProtobufNotation(VendorNotationContext context, ProtobufSchemaParser schemaParser) {
        super(context);
        this.protobufSchemaParser = schemaParser;
        this.serdeSupplier = context.serdeSupplier();
        this.serdeMapper = context.serdeMapper();
        this.namePrefix = context.vendorName();
    }

    @Override
    public String name() {
        return (namePrefix != null && !namePrefix.isEmpty() ? namePrefix + "_" : "") + NOTATION_NAME;
    }

    @Override
    public SchemaUsage schemaUsage() {
        return SchemaUsage.SCHEMA_REQUIRED;
    }

    @Override
    public Serde<Object> serde(DataType type, boolean isKey) {
        if (defaultType().isAssignableFrom(type).isNotAssignable()) throw noSerdeFor(type);

        // Create the serdes only when asked, so a missing registry URL gives no error when Protobuf is not used
        try (final var serde = serdeSupplier.get(type, isKey)) {
            final DataObjectSerde result;
            if (type instanceof StructType structType && structType.schema() instanceof ProtobufStructSchema schema
                    && serdeSupplier instanceof ProtobufSerdeSupplier protobufSupplier) {
                // A stream with a local schema: KSML reads the record itself, with the descriptor of the stream
                final var protobufSerde = new ProtobufSerde(entryName(), serde.serializer(), protobufSupplier.headerReader(isKey),
                        messageMapper, schema, context().metrics(), isKey);
                result = new DataObjectSerde(name(), protobufSerde.serializer(), protobufSerde.deserializer(), type, PASS_THROUGH_MAPPER, context().nativeDataObjectMapper());
            } else {
                result = new DataObjectSerde(name(), serde.serializer(), serde.deserializer(), type, serdeMapper, context().nativeDataObjectMapper());
            }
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
                    + " as the " + (isKey ? "key" : "value") + " of a record, because the Apicurio wire format holds only the simple message name."
                    + " Use a message that is not nested");
        }
    }

    @Override
    public void checkValue(DataType type, DataObject value) {
        if (!(type instanceof StructType structType && structType.schema() instanceof ProtobufStructSchema schema)) return;
        if (schema.descriptor() == null || !(value instanceof DataStruct struct) || struct.isNull()) return;
        try {
            messageMapper.toMessage(struct, schema.descriptor());
        } catch (ProtobufWriteException e) {
            throw new DataException("Notation " + entryName() + " can not write the value: " + BaseException.reasonOf(e), e);
        }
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
        return protobufSchemaParser;
    }
}
