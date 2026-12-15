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

import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Message;
import io.axual.ksml.data.object.DataBoolean;
import io.axual.ksml.data.object.DataByte;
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
import io.axual.ksml.data.object.DataUInt64;
import io.axual.ksml.data.schema.DataSchema;
import io.axual.ksml.data.schema.ListSchema;
import io.axual.ksml.data.schema.MapSchema;
import io.axual.ksml.data.type.DataType;
import io.axual.ksml.data.util.HiddenKeys;

import java.math.BigDecimal;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.DateTimeParseException;
import java.time.format.ResolverStyle;
import java.time.temporal.ChronoField;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * The Protobuf well-known types that KSML shows as plain values. A wrapper such as {@code google.protobuf.Int64Value}
 * is its inner value, and {@code Struct}, {@code Value} and {@code ListValue} are a dict, a value and a list, the way
 * ProtoJSON writes them. {@code Timestamp} and {@code Duration} stay a dict of {@code seconds} and {@code nanos}, but
 * also take their ProtoJSON text on write.
 */
final class ProtobufWellKnownTypes {
    static final String STRUCT = "google.protobuf.Struct";
    static final String VALUE = "google.protobuf.Value";
    static final String LIST_VALUE = "google.protobuf.ListValue";
    static final String TIMESTAMP = "google.protobuf.Timestamp";
    static final String DURATION = "google.protobuf.Duration";
    private static final Set<String> WRAPPERS = Set.of(
            "google.protobuf.DoubleValue", "google.protobuf.FloatValue", "google.protobuf.Int64Value",
            "google.protobuf.UInt64Value", "google.protobuf.Int32Value", "google.protobuf.UInt32Value",
            "google.protobuf.BoolValue", "google.protobuf.StringValue", "google.protobuf.BytesValue");
    // The largest integer that a double holds exactly
    private static final long MAX_EXACT_DOUBLE = 1L << 53;
    // The range of a Timestamp: 0001-01-01T00:00:00Z to 9999-12-31T23:59:59.999999999Z
    private static final long MIN_TIMESTAMP_SECONDS = -62_135_596_800L;
    private static final long MAX_TIMESTAMP_SECONDS = 253_402_300_799L;
    private static final long MAX_DURATION_SECONDS = 315_576_000_000L;
    // ProtoJSON needs the seconds, which ISO_OFFSET_DATE_TIME lets out
    private static final DateTimeFormatter RFC_3339 = new DateTimeFormatterBuilder()
            .parseCaseInsensitive()
            .append(DateTimeFormatter.ISO_LOCAL_DATE)
            .appendLiteral('T')
            .appendPattern("HH:mm:ss")
            .optionalStart().appendFraction(ChronoField.NANO_OF_SECOND, 1, 9, true).optionalEnd()
            .appendOffset("+HH:MM", "Z")
            .toFormatter()
            .withResolverStyle(ResolverStyle.STRICT);
    private static final Pattern DURATION_TEXT = Pattern.compile("(-)?(\\d+)(?:\\.(\\d{1,9}))?s");

    /**
     * Makes the error of a value that does not fit, with the path of the value.
     */
    interface Failure {
        ProtobufWriteException fail(String path, String reason);
    }

    private ProtobufWellKnownTypes() {
    }

    static boolean isWrapper(Descriptor descriptor) {
        return WRAPPERS.contains(descriptor.getFullName());
    }

    /**
     * @return true for the types that KSML shows as plain values: the wrappers, {@code Struct}, {@code Value} and
     * {@code ListValue}
     */
    static boolean isPlain(Descriptor descriptor) {
        return isWrapper(descriptor) || plainSchema(descriptor) != null;
    }

    /**
     * @return the schema of {@code Struct}, {@code Value} or {@code ListValue}, or null for another message
     */
    static DataSchema plainSchema(Descriptor descriptor) {
        return switch (descriptor.getFullName()) {
            case STRUCT -> new MapSchema(DataSchema.ANY_SCHEMA);
            case VALUE -> DataSchema.ANY_SCHEMA;
            case LIST_VALUE -> new ListSchema(DataSchema.ANY_SCHEMA);
            default -> null;
        };
    }

    /**
     * Reads a {@code Struct}, {@code Value} or {@code ListValue} as plain data: numbers are doubles and null is
     * {@link DataNull}.
     *
     * @return the data, or null for another message
     */
    static DataObject read(Message message) {
        return switch (message.getDescriptorForType().getFullName()) {
            case STRUCT -> readStruct(message);
            case VALUE -> readValue(message);
            case LIST_VALUE -> readList(message);
            default -> null;
        };
    }

    private static DataMap readStruct(Message struct) {
        final var result = new DataMap(DataType.UNKNOWN);
        final var fields = struct.getDescriptorForType().findFieldByName("fields");
        final var count = struct.getRepeatedFieldCount(fields);
        for (int i = 0; i < count; i++) {
            final var entry = (Message) struct.getRepeatedField(fields, i);
            final var type = entry.getDescriptorForType();
            result.put((String) entry.getField(type.findFieldByName("key")), readValue((Message) entry.getField(type.findFieldByName("value"))));
        }
        return result;
    }

    private static DataList readList(Message list) {
        final var result = new DataList(DataType.UNKNOWN);
        final var values = list.getDescriptorForType().findFieldByName("values");
        final var count = list.getRepeatedFieldCount(values);
        for (int i = 0; i < count; i++) result.add(readValue((Message) list.getRepeatedField(values, i)));
        return result;
    }

    private static DataObject readValue(Message value) {
        final var kind = value.getOneofFieldDescriptor(value.getDescriptorForType().getOneofs().getFirst());
        if (kind == null) return DataNull.INSTANCE;
        final var content = value.getField(kind);
        return switch (kind.getName()) {
            case "number_value" -> new DataDouble((Double) content);
            case "string_value" -> new DataString((String) content);
            case "bool_value" -> new DataBoolean((Boolean) content);
            case "struct_value" -> readStruct((Message) content);
            case "list_value" -> readList((Message) content);
            default -> DataNull.INSTANCE;
        };
    }

    /**
     * Writes plain data as a {@code Struct}, {@code Value} or {@code ListValue}.
     *
     * @return the message, or null for another message type
     */
    static Message write(String path, DataObject value, Descriptor descriptor, Failure failure) {
        return switch (descriptor.getFullName()) {
            case STRUCT -> writeStruct(path, value, descriptor, failure);
            case VALUE -> writeValue(path, value, descriptor, failure);
            case LIST_VALUE -> writeList(path, value, descriptor, failure);
            default -> null;
        };
    }

    private static Message writeStruct(String path, DataObject value, Descriptor descriptor, Failure failure) {
        final Set<Map.Entry<String, DataObject>> entries = switch (value) {
            case DataStruct struct -> struct.entrySet();
            case DataMap map -> map.entrySet();
            case null, default -> throw failure.fail(path, "can not write " + typeName(value) + " as " + STRUCT + ", it needs a dict");
        };
        final var fields = descriptor.findFieldByName("fields");
        final var entryType = fields.getMessageType();
        final var builder = DynamicMessage.newBuilder(descriptor);
        // A Struct is free JSON, so only the hidden keys of a KSML message are left out
        final boolean own = value instanceof DataStruct struct && HiddenKeys.messageName(struct) != null;
        for (final var entry : entries) {
            if (own && (entry.getKey().equals(HiddenKeys.DESCRIPTOR) || entry.getKey().equals(HiddenKeys.UNKNOWN))) continue;
            final var entryValue = writeValue(path + "[" + entry.getKey() + "]", entry.getValue(), entryType.findFieldByName("value").getMessageType(), failure);
            builder.addRepeatedField(fields, DynamicMessage.newBuilder(entryType)
                    .setField(entryType.findFieldByName("key"), entry.getKey())
                    .setField(entryType.findFieldByName("value"), entryValue)
                    .build());
        }
        return builder.build();
    }

    private static Message writeList(String path, DataObject value, Descriptor descriptor, Failure failure) {
        if (!(value instanceof DataList list)) {
            throw failure.fail(path, "can not write " + typeName(value) + " as " + LIST_VALUE + ", it needs a list");
        }
        final var values = descriptor.findFieldByName("values");
        final var builder = DynamicMessage.newBuilder(descriptor);
        for (int i = 0; i < list.size(); i++) {
            builder.addRepeatedField(values, writeValue(path + "[" + i + "]", list.get(i), values.getMessageType(), failure));
        }
        return builder.build();
    }

    private static Message writeValue(String path, DataObject value, Descriptor descriptor, Failure failure) {
        final var builder = DynamicMessage.newBuilder(descriptor);
        if (value == null || value instanceof DataNull || value instanceof DataPrimitive<?> p && p.value() == null) {
            final var nullField = descriptor.findFieldByName("null_value");
            return builder.setField(nullField, nullField.getEnumType().findValueByNumber(0)).build();
        }
        switch (value) {
            case DataBoolean b -> builder.setField(descriptor.findFieldByName("bool_value"), b.value());
            case DataString s -> builder.setField(descriptor.findFieldByName("string_value"), s.value());
            case DataEnum e -> builder.setField(descriptor.findFieldByName("string_value"), e.value());
            case DataDouble d -> builder.setField(descriptor.findFieldByName("number_value"), d.value());
            case DataFloat f -> builder.setField(descriptor.findFieldByName("number_value"), (double) f.value());
            case DataUInt64 u when u.value() < 0 -> throw failure.fail(path, "the number " + u + " does not fit a " + VALUE + " exactly, because it holds numbers as doubles");
            case DataLong l -> builder.setField(descriptor.findFieldByName("number_value"), exactDouble(path, l.value(), failure));
            case DataInteger i -> builder.setField(descriptor.findFieldByName("number_value"), (double) i.value());
            case DataShort s -> builder.setField(descriptor.findFieldByName("number_value"), (double) s.value());
            case DataByte b -> builder.setField(descriptor.findFieldByName("number_value"), (double) b.value());
            case DataStruct _, DataMap _ -> {
                final var field = descriptor.findFieldByName("struct_value");
                builder.setField(field, writeStruct(path, value, field.getMessageType(), failure));
            }
            case DataList _ -> {
                final var field = descriptor.findFieldByName("list_value");
                builder.setField(field, writeList(path, value, field.getMessageType(), failure));
            }
            default -> throw failure.fail(path, "can not write " + typeName(value) + " to " + VALUE);
        }
        return builder.build();
    }

    private static double exactDouble(String path, long value, Failure failure) {
        if (value > MAX_EXACT_DOUBLE || value < -MAX_EXACT_DOUBLE) {
            throw failure.fail(path, "the number " + value + " does not fit a " + VALUE + " exactly, because it holds numbers as doubles");
        }
        return value;
    }

    /**
     * Writes ProtoJSON text, such as {@code "2026-11-28T10:00:00.123456789Z"} or {@code "1.5s"}, as a
     * {@code Timestamp} or {@code Duration}.
     *
     * @return the message, or null when the type is not {@code Timestamp} or {@code Duration}
     */
    static Message writeText(String path, String text, Descriptor descriptor, Failure failure) {
        final long seconds;
        final int nanos;
        switch (descriptor.getFullName()) {
            case TIMESTAMP -> {
                try {
                    final var time = OffsetDateTime.parse(text, RFC_3339).toInstant();
                    seconds = time.getEpochSecond();
                    nanos = time.getNano();
                } catch (DateTimeParseException _) {
                    throw failure.fail(path, "'" + text + "' is not a valid " + TIMESTAMP + ", write it like 2026-11-28T10:00:00Z");
                }
                if (seconds < MIN_TIMESTAMP_SECONDS || seconds > MAX_TIMESTAMP_SECONDS) {
                    throw failure.fail(path, "'" + text + "' is out of range of a " + TIMESTAMP + ", which runs from year 1 to year 9999");
                }
            }
            case DURATION -> {
                final var matcher = DURATION_TEXT.matcher(text);
                if (!matcher.matches()) {
                    throw failure.fail(path, "'" + text + "' is not a valid " + DURATION + ", write it like 1.5s");
                }
                final var amount = new BigDecimal(matcher.group(2) + (matcher.group(3) != null ? "." + matcher.group(3) : ""));
                if (amount.compareTo(BigDecimal.valueOf(MAX_DURATION_SECONDS)) > 0) {
                    throw failure.fail(path, "'" + text + "' is out of range of a " + DURATION);
                }
                final var sign = matcher.group(1) != null ? -1 : 1;
                seconds = sign * amount.longValue();
                nanos = sign * amount.remainder(BigDecimal.ONE).movePointRight(9).intValue();
            }
            default -> {
                return null;
            }
        }
        return DynamicMessage.newBuilder(descriptor)
                .setField(descriptor.findFieldByName("seconds"), seconds)
                .setField(descriptor.findFieldByName("nanos"), nanos)
                .build();
    }

    private static String typeName(DataObject value) {
        return switch (value) {
            case null -> "null";
            case DataList _ -> "list";
            case DataMap _ -> "map";
            case DataStruct _ -> "struct";
            default -> value.type().toString();
        };
    }
}
