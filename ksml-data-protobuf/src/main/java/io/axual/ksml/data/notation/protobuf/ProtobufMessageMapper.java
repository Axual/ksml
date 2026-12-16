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
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import com.google.protobuf.UnknownFieldSet;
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
import io.axual.ksml.data.object.DataTuple;
import io.axual.ksml.data.object.DataUInt64;
import io.axual.ksml.data.schema.DataSchema;
import io.axual.ksml.data.schema.DataSchemaConstants;
import io.axual.ksml.data.schema.EnumSchema;
import io.axual.ksml.data.schema.ListSchema;
import io.axual.ksml.data.schema.MapSchema;
import io.axual.ksml.data.schema.StructSchema;
import io.axual.ksml.data.schema.UnionSchema;
import io.axual.ksml.data.type.DataType;
import io.axual.ksml.data.type.EnumType;
import io.axual.ksml.data.util.HiddenKeys;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Maps between Protobuf messages and KSML data, with the descriptor of the stream and the schema made from it by
 * {@link ProtobufDescriptorSchemaMapper}.
 *
 * <ul>
 *     <li>A field with presence is only in the struct when it is set. A field without presence is always there.</li>
 *     <li>uint32 and fixed32 values are KSML longs. Map keys are strings.</li>
 *     <li>An enum number that the descriptor does not list is a {@link DataInteger}.</li>
 *     <li>On write a value must fit its field, see {@link #toMessage(DataObject, Descriptor)}. A bytes field also takes
 *     base64 text, and a double or float field takes the text NaN, Infinity and -Infinity, because JSON holds these
 *     values that way.</li>
 * </ul>
 */
public final class ProtobufMessageMapper {
    private static final String VALUE_KEY = "value";
    private static final DataTypeDataSchemaMapper TYPES = new DataTypeDataSchemaMapper();
    // JSON writes these values as text, so a double or float field takes them back
    private static final Map<String, Double> NUMBERS_AS_TEXT = Map.of(
            "NaN", Double.NaN, "Infinity", Double.POSITIVE_INFINITY, "-Infinity", Double.NEGATIVE_INFINITY);
    private final ProtobufDescriptorSchemaMapper schemaMapper = new ProtobufDescriptorSchemaMapper();
    // Full schemas for messages whose schema was cut at a recursion
    private final Map<Descriptor, ProtobufStructSchema> fullSchemas = new ConcurrentHashMap<>();
    // Null means extraFields: fail
    private final ProtobufDroppedExtraFields droppedFields;

    /**
     * A mapper that fails a value with fields that the message does not have ({@code extraFields: fail}).
     */
    public ProtobufMessageMapper() {
        this(null);
    }

    /**
     * @param droppedFields the log of dropped fields for {@code extraFields: drop}, or null for {@code extraFields: fail}
     */
    ProtobufMessageMapper(ProtobufDroppedExtraFields droppedFields) {
        this.droppedFields = droppedFields;
    }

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
        final var unknown = UnknownFieldSet.newBuilder(message.getUnknownFields());
        for (final var field : message.getDescriptorForType().getFields()) {
            if (!field.isRepeated() && field.hasPresence() && !message.hasField(field)) continue;
            final var structField = full.field(field.getName());
            final var fieldSchema = structField != null ? structField.schema() : null;
            if (field.isMapField()) {
                result.put(field.getName(), toMap(field, message, fieldSchema instanceof MapSchema ms ? ms.valueSchema() : null, unknown));
            } else if (field.isRepeated()) {
                result.put(field.getName(), toList(field, message, fieldSchema instanceof ListSchema ls ? ls.valueSchema() : null));
            } else {
                result.put(field.getName(), value(field, message.getField(field), fieldSchema));
            }
        }
        result.put(HiddenKeys.DESCRIPTOR, new DataLong(ProtobufDescriptorIds.keep(message.getDescriptorForType())));
        final var unknownFields = unknown.build();
        if (!unknownFields.asMap().isEmpty()) result.put(HiddenKeys.UNKNOWN, new DataBytes(unknownFields.toByteArray()));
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

    private DataMap toMap(FieldDescriptor field, Message message, DataSchema valueSchema, UnknownFieldSet.Builder unknown) {
        final var keyField = field.getMessageType().findFieldByName("key");
        final var valueField = field.getMessageType().findFieldByName(VALUE_KEY);
        final var map = new DataMap(valueType(valueField, valueSchema));
        final var count = message.getRepeatedFieldCount(field);
        for (int i = 0; i < count; i++) {
            final var entry = (Message) message.getRepeatedField(field, i);
            // A closed enum value that the descriptor does not list: the whole entry is an unknown field of the message
            if (entry.getUnknownFields().hasField(valueField.getNumber())) {
                unknown.mergeField(field.getNumber(), UnknownFieldSet.Field.newBuilder().addLengthDelimited(entry.toByteString()).build());
                continue;
            }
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
            case INT64, SINT64, SFIXED64 -> new DataLong((Long) value);
            case UINT64, FIXED64 -> new DataUInt64((Long) value);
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
                final var type = message.getDescriptorForType();
                if (ProtobufWellKnownTypes.isWrapper(type)) {
                    final var inner = type.findFieldByName(VALUE_KEY);
                    yield value(inner, message.getField(inner), schema);
                }
                final var plain = ProtobufWellKnownTypes.read(message);
                if (plain != null) yield plain;
                final var struct = schema instanceof ProtobufStructSchema s ? s : schemaMapper.toDataSchema(message.getDescriptorForType());
                yield toDataObject(message, struct);
            }
        };
    }

    /**
     * Maps KSML data to a message of the given descriptor. A field of the data matches a field of the message by its
     * name or by its JSON name. Every value must fit its field: the range of a number, at most one member of a
     * {@code oneof}, and no field that the message does not have, unless the mapper drops such fields. Map entries
     * are written sorted by key.
     *
     * @param value      the KSML struct
     * @param descriptor the descriptor of the message to write
     * @return the message
     * @throws ProtobufWriteException when the data does not fit the message; the error names the message, the field
     *                                path and the reason
     */
    public DynamicMessage toMessage(DataObject value, Descriptor descriptor) {
        final var dropped = droppedFields != null ? new ArrayList<String>() : null;
        final var result = write(value, descriptor, dropped);
        if (dropped != null && !dropped.isEmpty()) droppedFields.report(descriptor.getFullName(), dropped);
        return result;
    }

    /**
     * Checks that KSML data fits a message of the given descriptor, like {@link #toMessage(DataObject, Descriptor)},
     * but does not log or count dropped fields.
     *
     * @param value      the KSML struct
     * @param descriptor the descriptor of the message
     * @throws ProtobufWriteException when the data does not fit the message
     */
    public void check(DataObject value, Descriptor descriptor) {
        write(value, descriptor, droppedFields != null ? new ArrayList<>() : null);
    }

    /**
     * Lists the fields of a schema that a message does not have, for the check at startup. Nested structs are
     * compared with the message type of their field. A Protobuf schema is not compared: its fields are the fields of
     * its message.
     *
     * @param source     the schema of the data, for example an Avro schema
     * @param descriptor the descriptor of the target message
     * @return the paths of the fields that the message does not have, empty when there are none
     */
    static List<String> extraFields(DataSchema source, Descriptor descriptor) {
        final var result = new ArrayList<String>();
        extraFields("", source, descriptor, result, 1);
        return result;
    }

    private static void extraFields(String path, DataSchema source, Descriptor descriptor, List<String> result, int depth) {
        if (depth > Writer.MAX_DEPTH || !(source instanceof StructSchema struct) || struct instanceof ProtobufStructSchema) return;
        for (final var field : struct.fields()) {
            if (field.name() == null || field.name().startsWith("@")) continue;
            final var fieldPath = Writer.path(path, field.name());
            final var target = Writer.field(descriptor, field.name());
            if (target == null) {
                result.add(fieldPath);
            } else if (target.getJavaType() == FieldDescriptor.JavaType.MESSAGE && !target.isMapField() && !ProtobufWellKnownTypes.isPlain(target.getMessageType())) {
                var schema = withoutNull(field.schema());
                if (target.isRepeated()) schema = schema instanceof ListSchema list ? withoutNull(list.valueSchema()) : null;
                extraFields(target.isRepeated() ? fieldPath + "[]" : fieldPath, schema, target.getMessageType(), result, depth + 1);
            }
        }
    }

    // An optional Avro field is a union of null and one other type
    private static DataSchema withoutNull(DataSchema schema) {
        if (!(schema instanceof UnionSchema union)) return schema;
        final var members = Arrays.stream(union.members()).map(UnionSchema.Member::schema)
                .filter(member -> !DataSchemaConstants.NULL_TYPE.equals(member.type())).toList();
        return members.size() == 1 ? members.getFirst() : null;
    }

    private DynamicMessage write(DataObject value, Descriptor descriptor, List<String> dropped) {
        final var writer = new Writer(descriptor.getFullName(), dropped);
        final var builder = writer.message("", dropped != null ? "" : null, value, descriptor, 1);
        if (!builder.isInitialized()) {
            throw writer.fail("", "missing required fields " + builder.findInitializationErrors(), ProtobufWriteException.REASON_VALUE);
        }
        return builder.build();
    }

    private record MapEntry(Object key, String path, DataObject value) {
    }

    /**
     * Writes one message. It knows the name of the outer message, which every error names, and collects the paths of
     * dropped fields in {@code dropped}, which is null when such fields fail. Next to the path of each value it passes
     * a pattern, the path without list indexes and map keys, which names a dropped field in the log. The pattern is
     * null when nothing is dropped.
     */
    private record Writer(String messageName, List<String> dropped) {
        private static final int MAX_DEPTH = 100;
        private static final String VALUE = ProtobufWriteException.REASON_VALUE;
        private static final String VALUE_PREFIX = "value ";

        private DynamicMessage.Builder message(String path, String pattern, DataObject value, Descriptor descriptor, int depth) {
            if (depth > MAX_DEPTH) throw fail(path, "the message is nested deeper than " + MAX_DEPTH + " levels", VALUE);
            final Set<Map.Entry<String, DataObject>> entries = switch (value) {
                case DataStruct struct -> struct.entrySet();
                case DataMap map -> map.entrySet();
                case null, default -> throw fail(path, "can not write " + typeName(value) + " as message " + descriptor.getFullName(), VALUE);
            };

            final var values = fieldValues(path, pattern, entries, descriptor);
            checkOneofs(path, values, descriptor);

            final var builder = DynamicMessage.newBuilder(descriptor);
            for (final var field : descriptor.getFields()) {
                final var fieldValue = values.get(field);
                if (!isSet(fieldValue) && !writesNull(field, fieldValue, values) || isUnsetWrapper(field, fieldValue)) continue;
                final var fieldPath = path(path, field.getName());
                final var fieldPattern = pattern != null ? path(pattern, field.getName()) : null;
                if (field.isMapField()) {
                    writeMap(builder, field, fieldPath, fieldPattern, fieldValue, depth);
                } else if (field.isRepeated()) {
                    writeList(builder, field, fieldPath, fieldPattern, fieldValue, depth);
                } else {
                    builder.setField(field, single(fieldPath, fieldPattern, field, fieldValue, depth));
                }
            }
            if (value instanceof DataStruct struct && descriptor.getFullName().equals(HiddenKeys.messageName(struct))) {
                writeUnknown(path, struct.get(HiddenKeys.UNKNOWN), values, builder);
            }
            return builder;
        }

        // Writes back the unknown fields that KSML read. A number that the message knows is parsed as that field,
        // unless the data sets a single field with this number by name
        private void writeUnknown(String path, DataObject unknown, Map<FieldDescriptor, DataObject> values, DynamicMessage.Builder builder) {
            if (unknown == null) return;
            if (!(unknown instanceof DataBytes bytes) || bytes.value() == null) {
                throw fail(path, HiddenKeys.UNKNOWN + " must hold bytes, but holds " + typeName(unknown), VALUE);
            }
            final UnknownFieldSet fields;
            try {
                fields = UnknownFieldSet.parseFrom(bytes.value());
            } catch (InvalidProtocolBufferException _) {
                throw fail(path, HiddenKeys.UNKNOWN + " does not hold valid Protobuf fields", VALUE);
            }
            final var rest = UnknownFieldSet.newBuilder();
            for (final var entry : fields.asMap().entrySet()) {
                final var field = builder.getDescriptorForType().findFieldByNumber(entry.getKey());
                if (field == null) {
                    rest.mergeField(entry.getKey(), entry.getValue());
                } else if (field.isRepeated() || !isSet(values.get(field))) {
                    try {
                        builder.mergeFrom(entry.getValue().toByteString(entry.getKey()));
                    } catch (InvalidProtocolBufferException _) {
                        throw fail(path(path, field.getName()), "the unknown field " + entry.getKey() + " does not fit the field", VALUE);
                    }
                }
            }
            builder.setUnknownFields(rest.mergeFrom(builder.getUnknownFields()).build());
        }

        private Map<FieldDescriptor, DataObject> fieldValues(String path, String pattern, Set<Map.Entry<String, DataObject>> entries, Descriptor descriptor) {
            final var values = new HashMap<FieldDescriptor, DataObject>();
            final var keys = new HashMap<FieldDescriptor, String>();
            final var extraFields = new ArrayList<String>();
            for (final var entry : entries) {
                final var key = entry.getKey();
                // Keys that start with @ are KSML's own, not fields of the message
                if (key.startsWith("@")) continue;
                final var field = field(descriptor, key);
                if (field == null) {
                    // A dropped None loses no data, so it is not reported
                    if (dropped == null || isSet(entry.getValue())) extraFields.add(key);
                } else {
                    final var otherKey = keys.putIfAbsent(field, key);
                    if (otherKey != null) {
                        throw fail(path(path, field.getName()), "the data has both '" + otherKey + "' and '" + key + "', so KSML can not know which one to write", VALUE);
                    }
                    values.put(field, entry.getValue());
                }
            }
            if (!extraFields.isEmpty() && dropped != null) {
                for (final var key : extraFields) {
                    final var fieldPattern = path(pattern, key);
                    if (!dropped.contains(fieldPattern)) dropped.add(fieldPattern);
                }
            } else if (!extraFields.isEmpty()) {
                final var where = path.isEmpty() ? "" : ", field '" + path + "': message " + descriptor.getFullName();
                throw new ProtobufWriteException("Protobuf message " + messageName + where + " has no fields " + extraFields + oneofHint(descriptor, extraFields), ProtobufWriteException.REASON_EXTRA_FIELD);
            }
            return values;
        }

        // KSML 1.x used the name of a oneof as the field name
        private static String oneofHint(Descriptor descriptor, List<String> extraFields) {
            final var hint = new StringBuilder();
            for (final var oneof : descriptor.getRealOneofs()) {
                if (extraFields.contains(oneof.getName())) {
                    hint.append(". '").append(oneof.getName()).append("' is a oneof: set one of its members ")
                            .append(oneof.getFields().stream().map(FieldDescriptor::getName).toList());
                }
            }
            return hint.toString();
        }

        private void checkOneofs(String path, Map<FieldDescriptor, DataObject> values, Descriptor descriptor) {
            for (final var oneof : descriptor.getRealOneofs()) {
                final var setMembers = oneof.getFields().stream().filter(f -> isSet(values.get(f)) && !isUnsetWrapper(f, values.get(f)))
                        .map(FieldDescriptor::getName).toList();
                if (setMembers.size() > 1) {
                    throw fail(path(path, oneof.getName()), "more than one member of the oneof is set: " + setMembers, VALUE);
                }
            }
        }

        private void writeList(DynamicMessage.Builder builder, FieldDescriptor field, String path, String pattern, DataObject value, int depth) {
            if (!(value instanceof DataList list)) throw wrongType(path, field, value);
            final var itemPattern = pattern != null ? pattern + "[]" : null;
            for (int i = 0; i < list.size(); i++) {
                final var itemPath = path + "[" + i + "]";
                final var item = list.get(i);
                if (!isSet(item) && !holdsNull(field) || isUnsetWrapper(field, item)) throw fail(itemPath, "a list can not hold None", VALUE);
                builder.addRepeatedField(field, single(itemPath, itemPattern, field, item, depth));
            }
        }

        // None for a Value field is its null value, but not when another member of its oneof is set
        private static boolean writesNull(FieldDescriptor field, DataObject value, Map<FieldDescriptor, DataObject> values) {
            if (value == null || !holdsNull(field)) return false;
            final var oneof = field.getRealContainingOneof();
            return oneof == null || oneof.getFields().stream().noneMatch(member -> isSet(values.get(member)));
        }

        // The old form {'value': None} or {} of a wrapper means not set, like None
        private static boolean isUnsetWrapper(FieldDescriptor field, DataObject value) {
            if (value == null || field.getJavaType() != FieldDescriptor.JavaType.MESSAGE) return false;
            if (!ProtobufWellKnownTypes.isWrapper(field.getMessageType()) || !isWrapperStruct(value)) return false;
            final DataObject inner = switch (value) {
                case DataStruct struct -> struct.get(VALUE_KEY);
                case DataMap map -> map.get(VALUE_KEY);
                default -> null;
            };
            return !isSet(inner);
        }

        // A google.protobuf.Value holds None as its null value
        private static boolean holdsNull(FieldDescriptor field) {
            return field.getJavaType() == FieldDescriptor.JavaType.MESSAGE && ProtobufWellKnownTypes.VALUE.equals(field.getMessageType().getFullName());
        }

        private static boolean isSet(DataObject value) {
            if (value == null || value == DataNull.INSTANCE) return false;
            if (value instanceof DataStruct s) return !s.isNull();
            if (value instanceof DataList l) return !l.isNull();
            if (value instanceof DataMap m) return !m.isNull();
            if (value instanceof DataPrimitive<?> p) return p.value() != null;
            return true;
        }

        private static String typeName(DataObject value) {
            return switch (value) {
                case null -> "null";
                case DataList _ -> "list";
                case DataMap _ -> "map";
                case DataStruct _ -> "struct";
                case DataTuple _ -> "tuple";
                default -> value.type().toString();
            };
        }

        private static FieldDescriptor field(Descriptor descriptor, String key) {
            final var field = descriptor.findFieldByName(key);
            if (field != null) return field;
            for (final var candidate : descriptor.getFields()) {
                if (candidate.getJsonName().equals(key)) return candidate;
            }
            return null;
        }

        private void writeMap(DynamicMessage.Builder builder, FieldDescriptor field, String path, String pattern, DataObject value, int depth) {
            final Set<Map.Entry<String, DataObject>> entries = switch (value) {
                case DataMap map -> map.entrySet();
                case DataStruct struct -> struct.entrySet();
                default -> throw wrongType(path, field, value);
            };
            final var entryType = field.getMessageType();
            final var keyField = entryType.findFieldByName("key");
            final var valueField = entryType.findFieldByName(VALUE_KEY);
            final var entryPattern = pattern != null ? pattern + "[]" : null;
            final var sorted = new ArrayList<MapEntry>(entries.size());
            for (final var entry : entries) {
                final var entryPath = path + "[" + entry.getKey() + "]";
                if (!isSet(entry.getValue()) && !holdsNull(valueField) || isUnsetWrapper(valueField, entry.getValue())) {
                    throw fail(entryPath, "a map can not hold None as a value", VALUE);
                }
                sorted.add(new MapEntry(mapKey(entryPath, keyField, entry.getKey()), entryPath, entry.getValue()));
            }
            sorted.sort((a, b) -> compareKeys(keyField, a.key(), b.key()));
            for (final var entry : sorted) {
                builder.addRepeatedField(field, DynamicMessage.newBuilder(entryType)
                        .setField(keyField, entry.key())
                        .setField(valueField, single(entry.path(), entryPattern, valueField, entry.value(), depth))
                        .build());
            }
        }

        private Object mapKey(String path, FieldDescriptor keyField, String key) {
            try {
                return switch (keyField.getType()) {
                    case INT32, SINT32, SFIXED32 -> Integer.parseInt(key);
                    case UINT32, FIXED32 -> Integer.parseUnsignedInt(key);
                    case INT64, SINT64, SFIXED64 -> Long.parseLong(key);
                    case UINT64, FIXED64 -> Long.parseUnsignedLong(key);
                    case BOOL -> switch (key) {
                        case "true" -> true;
                        case "false" -> false;
                        default -> throw new NumberFormatException();
                    };
                    default -> key;
                };
            } catch (NumberFormatException _) {
                throw fail(path, "the key is not a valid " + keyField.getType().name().toLowerCase(), VALUE);
            }
        }

        private static int compareKeys(FieldDescriptor keyField, Object a, Object b) {
            return switch (keyField.getType()) {
                case UINT32, FIXED32 -> Integer.compareUnsigned((Integer) a, (Integer) b);
                case UINT64, FIXED64 -> Long.compareUnsigned((Long) a, (Long) b);
                case INT32, SINT32, SFIXED32 -> Integer.compare((Integer) a, (Integer) b);
                case INT64, SINT64, SFIXED64 -> Long.compare((Long) a, (Long) b);
                case BOOL -> Boolean.compare((Boolean) a, (Boolean) b);
                default -> ((String) a).compareTo((String) b);
            };
        }

        private Object single(String path, String pattern, FieldDescriptor field, DataObject value, int depth) {
            return switch (field.getType()) {
                case INT32, SINT32, SFIXED32 -> (int) integral(path, field, value, Integer.MIN_VALUE, Integer.MAX_VALUE);
                case UINT32, FIXED32 -> (int) integral(path, field, value, 0, 0xFFFFFFFFL);
                case INT64, SINT64, SFIXED64 -> integral(path, field, value, Long.MIN_VALUE, Long.MAX_VALUE);
                case UINT64, FIXED64 -> unsigned64(path, field, value);
                case FLOAT -> floatValue(path, field, value);
                case DOUBLE -> switch (value) {
                    case DataDouble d -> d.value();
                    case DataFloat f -> (double) f.value();
                    case DataUInt64 u -> u.doubleValue();
                    case DataString t when NUMBERS_AS_TEXT.containsKey(t.value()) -> NUMBERS_AS_TEXT.get(t.value());
                    default -> (double) integral(path, field, value, Long.MIN_VALUE, Long.MAX_VALUE);
                };
                case BOOL -> {
                    if (value instanceof DataBoolean b) yield b.value();
                    throw wrongType(path, field, value);
                }
                case STRING -> {
                    if (value instanceof DataString s) yield s.value();
                    throw wrongType(path, field, value);
                }
                case BYTES -> bytes(path, field, value);
                case ENUM -> enumValue(path, field, value);
                case MESSAGE, GROUP -> messageValue(path, pattern, field.getMessageType(), value, depth);
            };
        }

        private Message messageValue(String path, String pattern, Descriptor type, DataObject value, int depth) {
            if (ProtobufWellKnownTypes.isWrapper(type) && !isWrapperStruct(value)) {
                final var inner = type.findFieldByName(VALUE_KEY);
                return DynamicMessage.newBuilder(type).setField(inner, single(path, pattern, inner, value, depth)).build();
            }
            final ProtobufWellKnownTypes.Failure failure = (p, reason) -> fail(p, reason, VALUE);
            final var plain = ProtobufWellKnownTypes.write(path, value, type, failure);
            if (plain != null) return plain;
            if (value instanceof DataString text) {
                final var message = ProtobufWellKnownTypes.writeText(path, text.value(), type, failure);
                if (message != null) return message;
            }
            return message(path, pattern, value, type, depth + 1).buildPartial();
        }

        // KSML 1.x showed a wrapper as a dict with the key 'value'
        private static boolean isWrapperStruct(DataObject value) {
            final Set<Map.Entry<String, DataObject>> entries = switch (value) {
                case DataStruct struct -> struct.entrySet();
                case DataMap map -> map.entrySet();
                default -> null;
            };
            return entries != null && entries.stream().allMatch(entry -> entry.getKey().equals(VALUE_KEY) || entry.getKey().startsWith("@"));
        }

        private float floatValue(String path, FieldDescriptor field, DataObject value) {
            if (value instanceof DataFloat f) return f.value();
            if (value instanceof DataUInt64 u) return (float) u.doubleValue();
            if (value instanceof DataString t && NUMBERS_AS_TEXT.containsKey(t.value())) return NUMBERS_AS_TEXT.get(t.value()).floatValue();
            if (value instanceof DataDouble d) {
                if (Double.isFinite(d.value()) && Math.abs(d.value()) > Float.MAX_VALUE) {
                    throw fail(path, VALUE_PREFIX + d.value() + " out of range of a float", VALUE);
                }
                return (float) (double) d.value();
            }
            return (float) integral(path, field, value, Long.MIN_VALUE, Long.MAX_VALUE);
        }

        private ByteString bytes(String path, FieldDescriptor field, DataObject value) {
            if (value instanceof DataBytes b) return ByteString.copyFrom(b.value());
            if (value instanceof DataString s) {
                try {
                    return ByteString.copyFrom(Base64.getDecoder().decode(s.value()));
                } catch (IllegalArgumentException _) {
                    throw fail(path, "can not write string to a field of type bytes: the text is not valid base64", VALUE);
                }
            }
            if (!(value instanceof DataList list)) throw wrongType(path, field, value);
            final var result = new byte[list.size()];
            for (int i = 0; i < list.size(); i++) {
                result[i] = (byte) integral(path + "[" + i + "]", field, list.get(i), 0, 255);
            }
            return ByteString.copyFrom(result);
        }

        private EnumValueDescriptor enumValue(String path, FieldDescriptor field, DataObject value) {
            final var enumType = field.getEnumType();
            if (value instanceof DataEnum || value instanceof DataString) {
                final var name = String.valueOf(((DataPrimitive<?>) value).value());
                final var result = enumType.findValueByName(name);
                if (result == null) throw fail(path, "'" + name + "' is not a value of enum " + enumType.getFullName(), VALUE);
                return result;
            }
            final var number = (int) integral(path, field, value, Integer.MIN_VALUE, Integer.MAX_VALUE);
            final var result = enumType.findValueByNumber(number);
            if (result != null) return result;
            if (enumType.isClosed()) throw fail(path, number + " is not a value of enum " + enumType.getFullName(), VALUE);
            return enumType.findValueByNumberCreatingIfUnknown(number);
        }

        // The bits of a value from 0 to 2^64 - 1. A DataUInt64 already holds them; any other number must be 0 or more
        private long unsigned64(String path, FieldDescriptor field, DataObject value) {
            if (value instanceof DataUInt64 u) return u.value();
            final var result = integral(path, field, value, Long.MIN_VALUE, Long.MAX_VALUE);
            if (result < 0) throw fail(path, VALUE_PREFIX + result + " out of range [0, " + DataUInt64.MAX_VALUE + "]", VALUE);
            return result;
        }

        private long integral(String path, FieldDescriptor field, DataObject value, long min, long max) {
            if (value instanceof DataUInt64 u && u.value() < 0) {
                throw fail(path, VALUE_PREFIX + u + " out of range [" + min + ", " + max + "]", VALUE);
            }
            final long result = switch (value) {
                case DataLong l -> l.value();
                case DataInteger i -> i.value();
                case DataShort s -> s.value();
                case DataByte b -> b.value();
                case null, default -> throw wrongType(path, field, value);
            };
            if (result < min || result > max) {
                throw fail(path, VALUE_PREFIX + result + " out of range [" + min + ", " + max + "]", VALUE);
            }
            return result;
        }

        private ProtobufWriteException wrongType(String path, FieldDescriptor field, DataObject value) {
            return fail(path, "can not write " + typeName(value) + " to a field of type " + field.getType().name().toLowerCase(), VALUE);
        }

        private ProtobufWriteException fail(String path, String reason, String errorReason) {
            final var where = path.isEmpty() ? ": " : ", field '" + path + "': ";
            return new ProtobufWriteException("Protobuf message " + messageName + where + reason, errorReason);
        }

        private static String path(String parent, String name) {
            return parent.isEmpty() ? name : parent + "." + name;
        }
    }
}
