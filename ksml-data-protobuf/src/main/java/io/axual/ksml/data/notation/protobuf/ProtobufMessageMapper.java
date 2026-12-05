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

import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.EnumValueDescriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Message;
import io.axual.ksml.data.exception.DataException;
import io.axual.ksml.data.mapper.DataTypeDataSchemaMapper;
import io.axual.ksml.data.object.DataBoolean;
import io.axual.ksml.data.object.DataByte;
import io.axual.ksml.data.object.DataBytes;
import io.axual.ksml.data.object.DataDouble;
import io.axual.ksml.data.object.DataEnum;
import io.axual.ksml.data.object.DataFloat;
import io.axual.ksml.data.object.DataInteger;
import io.axual.ksml.data.object.DataList;
import io.axual.ksml.data.object.DataLong;
import io.axual.ksml.data.object.DataMap;
import io.axual.ksml.data.object.DataNull;
import io.axual.ksml.data.object.DataObject;
import io.axual.ksml.data.object.DataPrimitive;
import io.axual.ksml.data.object.DataShort;
import io.axual.ksml.data.object.DataString;
import io.axual.ksml.data.object.DataStruct;
import io.axual.ksml.data.schema.DataSchema;
import io.axual.ksml.data.schema.EnumSchema;
import io.axual.ksml.data.schema.ListSchema;
import io.axual.ksml.data.schema.MapSchema;
import io.axual.ksml.data.type.DataType;
import io.axual.ksml.data.type.EnumType;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Maps between Protobuf messages and KSML data, with the descriptor of the stream and the schema made from it by
 * {@link ProtobufDescriptorSchemaMapper}.
 *
 * <ul>
 *     <li>A field with presence is only in the struct when it is set. A field without presence is always there.</li>
 *     <li>uint32 and fixed32 values are KSML longs. Map keys are strings.</li>
 *     <li>An enum number that the descriptor does not list is a {@link DataInteger}.</li>
 * </ul>
 */
public final class ProtobufMessageMapper {
    private static final DataTypeDataSchemaMapper TYPES = new DataTypeDataSchemaMapper();
    private final ProtobufDescriptorSchemaMapper schemaMapper = new ProtobufDescriptorSchemaMapper();
    // Full schemas for messages whose schema was cut at a recursion
    private final Map<Descriptor, ProtobufStructSchema> fullSchemas = new ConcurrentHashMap<>();

    /**
     * Maps a message to a KSML struct.
     *
     * @param message the message, parsed with the descriptor of the schema
     * @param schema  the schema of the message
     * @return the struct
     */
    public DataStruct toDataObject(Message message, ProtobufStructSchema schema) {
        final var full = full(schema);
        final var result = new DataStruct(full);
        for (final var field : message.getDescriptorForType().getFields()) {
            if (!field.isRepeated() && field.hasPresence() && !message.hasField(field)) continue;
            final var structField = full.field(field.getName());
            final var fieldSchema = structField != null ? structField.schema() : null;
            if (field.isMapField()) {
                result.put(field.getName(), toMap(field, message, fieldSchema instanceof MapSchema ms ? ms.valueSchema() : null));
            } else if (field.isRepeated()) {
                result.put(field.getName(), toList(field, message, fieldSchema instanceof ListSchema ls ? ls.valueSchema() : null));
            } else {
                result.put(field.getName(), value(field, message.getField(field), fieldSchema));
            }
        }
        return result;
    }

    private ProtobufStructSchema full(ProtobufStructSchema schema) {
        if (!schema.additionalFieldsAllowed()) return schema;
        return fullSchemas.computeIfAbsent(schema.descriptor(), schemaMapper::toDataSchema);
    }

    private DataList toList(FieldDescriptor field, Message message, DataSchema valueSchema) {
        final var list = new DataList(valueType(field, valueSchema));
        final var count = message.getRepeatedFieldCount(field);
        for (int i = 0; i < count; i++) list.add(value(field, message.getRepeatedField(field, i), valueSchema));
        return list;
    }

    private DataMap toMap(FieldDescriptor field, Message message, DataSchema valueSchema) {
        final var keyField = field.getMessageType().findFieldByName("key");
        final var valueField = field.getMessageType().findFieldByName("value");
        final var map = new DataMap(valueType(valueField, valueSchema));
        final var count = message.getRepeatedFieldCount(field);
        for (int i = 0; i < count; i++) {
            final var entry = (Message) message.getRepeatedField(field, i);
            final var key = entry.getField(keyField);
            final var keyString = switch (keyField.getType()) {
                case UINT32, FIXED32 -> Integer.toUnsignedString((Integer) key);
                case UINT64, FIXED64 -> Long.toUnsignedString((Long) key);
                default -> String.valueOf(key);
            };
            map.put(keyString, value(valueField, entry.getField(valueField), valueSchema));
        }
        return map;
    }

    private DataType valueType(FieldDescriptor field, DataSchema valueSchema) {
        // An open enum can hold numbers that the descriptor does not list, which are mapped to integers
        if (field.getType() == FieldDescriptor.Type.ENUM && !field.getEnumType().isClosed()) return DataType.UNKNOWN;
        if (valueSchema instanceof ProtobufStructSchema struct) return TYPES.fromDataSchema(full(struct));
        return valueSchema != null ? TYPES.fromDataSchema(valueSchema) : DataType.UNKNOWN;
    }

    private DataObject value(FieldDescriptor field, Object value, DataSchema schema) {
        return switch (field.getType()) {
            case INT32, SINT32, SFIXED32 -> new DataInteger((Integer) value);
            case UINT32, FIXED32 -> new DataLong(Integer.toUnsignedLong((Integer) value));
            case INT64, SINT64, SFIXED64, UINT64, FIXED64 -> new DataLong((Long) value);
            case FLOAT -> new DataFloat((Float) value);
            case DOUBLE -> new DataDouble((Double) value);
            case BOOL -> new DataBoolean((Boolean) value);
            case STRING -> new DataString((String) value);
            case BYTES -> new DataBytes(((ByteString) value).toByteArray());
            case ENUM -> {
                final var enumValue = (EnumValueDescriptor) value;
                // The index is -1 for a number that the descriptor does not list
                if (enumValue.getIndex() < 0 || !(schema instanceof EnumSchema enumSchema)) {
                    yield new DataInteger(enumValue.getNumber());
                }
                yield new DataEnum(new EnumType(enumSchema), enumValue.getName());
            }
            case MESSAGE, GROUP -> {
                final var message = (Message) value;
                final var struct = schema instanceof ProtobufStructSchema s ? s : schemaMapper.toDataSchema(message.getDescriptorForType());
                yield toDataObject(message, struct);
            }
        };
    }

    /**
     * Maps a KSML struct to a message of the given descriptor. Fields that the descriptor does not have are ignored.
     *
     * @param value      the KSML struct
     * @param descriptor the descriptor of the message to write
     * @return the message
     */
    public DynamicMessage toMessage(DataObject value, Descriptor descriptor) {
        if (!(value instanceof DataStruct struct)) {
            throw new DataException("Can not write " + typeName(value) + " as Protobuf message " + descriptor.getFullName());
        }
        final var builder = DynamicMessage.newBuilder(descriptor);
        for (final var field : descriptor.getFields()) {
            final var fieldValue = struct.get(field.getName());
            if (!isSet(fieldValue)) continue;
            if (field.isMapField()) {
                if (!(fieldValue instanceof DataMap map)) throw wrongType(field, fieldValue);
                final var entryType = field.getMessageType();
                final var keyField = entryType.findFieldByName("key");
                final var valueField = entryType.findFieldByName("value");
                for (final var entry : map.entrySet()) {
                    builder.addRepeatedField(field, DynamicMessage.newBuilder(entryType)
                            .setField(keyField, mapKey(keyField, entry.getKey()))
                            .setField(valueField, single(valueField, entry.getValue()))
                            .build());
                }
            } else if (field.isRepeated()) {
                if (!(fieldValue instanceof DataList list)) throw wrongType(field, fieldValue);
                for (final var item : list) builder.addRepeatedField(field, single(field, item));
            } else {
                builder.setField(field, single(field, fieldValue));
            }
        }
        return builder.build();
    }

    private static boolean isSet(DataObject value) {
        if (value == null || value == DataNull.INSTANCE) return false;
        if (value instanceof DataStruct s) return !s.isNull();
        if (value instanceof DataList l) return !l.isNull();
        if (value instanceof DataMap m) return !m.isNull();
        if (value instanceof DataPrimitive<?> p) return p.value() != null;
        return true;
    }

    private static Object mapKey(FieldDescriptor keyField, String key) {
        try {
            return switch (keyField.getType()) {
                case INT32, SINT32, SFIXED32 -> Integer.parseInt(key);
                case UINT32, FIXED32 -> Integer.parseUnsignedInt(key);
                case INT64, SINT64, SFIXED64 -> Long.parseLong(key);
                case UINT64, FIXED64 -> Long.parseUnsignedLong(key);
                case BOOL -> Boolean.parseBoolean(key);
                default -> key;
            };
        } catch (NumberFormatException e) {
            throw new DataException("Map key '" + key + "' of field " + keyField.getContainingType().getFullName() + " is not a valid " + keyField.getType());
        }
    }

    private Object single(FieldDescriptor field, DataObject value) {
        return switch (field.getType()) {
            case INT32, SINT32, SFIXED32, UINT32, FIXED32 -> (int) integral(field, value);
            case INT64, SINT64, SFIXED64, UINT64, FIXED64 -> integral(field, value);
            case FLOAT -> switch (value) {
                case DataFloat f -> f.value();
                case DataDouble d -> (float) (double) d.value();
                default -> (float) integral(field, value);
            };
            case DOUBLE -> switch (value) {
                case DataDouble d -> d.value();
                case DataFloat f -> (double) f.value();
                default -> (double) integral(field, value);
            };
            case BOOL -> {
                if (value instanceof DataBoolean b) yield b.value();
                throw wrongType(field, value);
            }
            case STRING -> {
                if (value instanceof DataString s) yield s.value();
                throw wrongType(field, value);
            }
            case BYTES -> {
                if (value instanceof DataBytes b) yield ByteString.copyFrom(b.value());
                throw wrongType(field, value);
            }
            case ENUM -> enumValue(field, value);
            case MESSAGE, GROUP -> toMessage(value, field.getMessageType());
        };
    }

    private static Object enumValue(FieldDescriptor field, DataObject value) {
        final var enumType = field.getEnumType();
        if (value instanceof DataPrimitive<?> p && p.value() instanceof String name) {
            final var result = enumType.findValueByName(name);
            if (result == null) throw new DataException("'" + name + "' is not a value of enum " + enumType.getFullName());
            return result;
        }
        final var number = (int) integral(field, value);
        final var result = enumType.findValueByNumber(number);
        if (result != null) return result;
        if (enumType.isClosed()) throw new DataException(number + " is not a value of enum " + enumType.getFullName());
        return enumType.findValueByNumberCreatingIfUnknown(number);
    }

    private static long integral(FieldDescriptor field, DataObject value) {
        return switch (value) {
            case DataLong l -> l.value();
            case DataInteger i -> i.value();
            case DataShort s -> s.value();
            case DataByte b -> b.value();
            default -> throw wrongType(field, value);
        };
    }

    private static DataException wrongType(FieldDescriptor field, DataObject value) {
        return new DataException("Can not write " + typeName(value) + " to field " + field.getFullName() + " of type " + field.getType());
    }

    private static String typeName(DataObject value) {
        return value == null ? "null" : value.type().toString();
    }
}
