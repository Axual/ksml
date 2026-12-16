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
import com.google.protobuf.Descriptors.EnumDescriptor;
import com.google.protobuf.Descriptors.EnumValueDescriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import io.axual.ksml.data.object.DataBoolean;
import io.axual.ksml.data.object.DataBytes;
import io.axual.ksml.data.object.DataDouble;
import io.axual.ksml.data.object.DataEnum;
import io.axual.ksml.data.object.DataFloat;
import io.axual.ksml.data.object.DataInteger;
import io.axual.ksml.data.object.DataLong;
import io.axual.ksml.data.object.DataObject;
import io.axual.ksml.data.object.DataString;
import io.axual.ksml.data.object.DataUInt64;
import io.axual.ksml.data.schema.DataSchema;
import io.axual.ksml.data.schema.EnumSchema;
import io.axual.ksml.data.schema.ListSchema;
import io.axual.ksml.data.schema.LogicalSchema;
import io.axual.ksml.data.schema.MapSchema;
import io.axual.ksml.data.schema.StructSchema;
import io.axual.ksml.data.schema.logical.LogicalTypeConstants;
import io.axual.ksml.data.type.EnumType;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Maps a Protobuf message descriptor to a KSML internal schema. The mapping goes one way only: the descriptor stays
 * the source of truth, and no descriptor is ever built from a KSML schema.
 */
public class ProtobufDescriptorSchemaMapper {
    private static final LogicalSchema UINT64_SCHEMA = new LogicalSchema(LogicalTypeConstants.UINT64_TYPE);

    /**
     * Maps a message descriptor to a struct schema. Each oneof member becomes its own optional field, a map becomes a
     * map schema of its value type, and a message that contains itself is cut at the point of recursion, because a KSML
     * struct schema can not refer to itself. A wrapper field such as {@code google.protobuf.Int64Value} has the schema
     * of its inner value, and {@code Struct}, {@code Value} and {@code ListValue} are a map, any value and a list.
     *
     * @param descriptor the message descriptor
     * @return the struct schema, which keeps a link to the descriptor
     */
    public ProtobufStructSchema toDataSchema(Descriptor descriptor) {
        return new Mapping().struct(descriptor);
    }

    private static final class Mapping {
        private final Set<Descriptor> inProgress = new HashSet<>();
        private final Map<Descriptor, ProtobufStructSchema> structs = new HashMap<>();
        private final Map<EnumDescriptor, ProtobufEnumSchema> enums = new HashMap<>();
        private int cuts = 0;

        private ProtobufStructSchema struct(Descriptor descriptor) {
            final var known = structs.get(descriptor);
            if (known != null) return known;
            final var namespace = namespace(descriptor.getFullName(), descriptor.getName());
            if (inProgress.contains(descriptor)) {
                cuts++;
                return new ProtobufStructSchema(descriptor, namespace, descriptor.getName(),
                        "Recursive reference to " + descriptor.getFullName() + ", the schema is cut here", List.of(), true);
            }
            inProgress.add(descriptor);
            final var cutsBefore = cuts;
            final var fields = new ArrayList<StructSchema.Field>();
            for (final var field : descriptor.getFields()) {
                fields.add(new StructSchema.Field(field.getName(), fieldSchema(field), null, field.getNumber(), field.isRequired(), false, defaultValue(field)));
            }
            inProgress.remove(descriptor);
            final var result = new ProtobufStructSchema(descriptor, namespace, descriptor.getName(), null, fields, false);
            // A schema with a cut depends on where the mapping started, so only keep it when nothing was cut
            if (cuts == cutsBefore) structs.put(descriptor, result);
            return result;
        }

        private DataSchema fieldSchema(FieldDescriptor field) {
            if (field.isMapField()) return new MapSchema(singleSchema(field.getMessageType().findFieldByName("value")));
            final var schema = singleSchema(field);
            return field.isRepeated() ? new ListSchema(schema) : schema;
        }

        private DataSchema singleSchema(FieldDescriptor field) {
            return switch (field.getType()) {
                case INT32, SINT32, SFIXED32 -> DataSchema.INTEGER_SCHEMA;
                case UINT32, FIXED32, INT64, SINT64, SFIXED64 -> DataSchema.LONG_SCHEMA;
                case UINT64, FIXED64 -> UINT64_SCHEMA;
                case FLOAT -> DataSchema.FLOAT_SCHEMA;
                case DOUBLE -> DataSchema.DOUBLE_SCHEMA;
                case BOOL -> DataSchema.BOOLEAN_SCHEMA;
                case STRING -> DataSchema.STRING_SCHEMA;
                case BYTES -> DataSchema.BYTES_SCHEMA;
                case ENUM -> enumSchema(field.getEnumType());
                case MESSAGE, GROUP -> messageSchema(field.getMessageType());
            };
        }

        private DataSchema messageSchema(Descriptor descriptor) {
            if (ProtobufWellKnownTypes.isWrapper(descriptor)) return singleSchema(descriptor.findFieldByName("value"));
            final var plain = ProtobufWellKnownTypes.plainSchema(descriptor);
            return plain != null ? plain : struct(descriptor);
        }

        private ProtobufEnumSchema enumSchema(EnumDescriptor descriptor) {
            return enums.computeIfAbsent(descriptor, e -> new ProtobufEnumSchema(
                    namespace(e.getFullName(), e.getName()),
                    e.getName(),
                    e.getValues().stream().map(v -> new EnumSchema.Symbol(v.getName(), null, v.getNumber())).toList(),
                    !e.isClosed()));
        }

        // Only proto2 fields have an explicit default value
        private DataObject defaultValue(FieldDescriptor field) {
            if (!field.hasDefaultValue() || field.isRepeated()) return null;
            final var value = field.getDefaultValue();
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
                case ENUM -> new DataEnum(new EnumType(enumSchema(field.getEnumType())), ((EnumValueDescriptor) value).getName());
                case MESSAGE, GROUP -> null;
            };
        }

        // The full name without the simple name, or null for a type in a file without a package
        private static String namespace(String fullName, String name) {
            return fullName.length() > name.length() ? fullName.substring(0, fullName.length() - name.length() - 1) : null;
        }
    }
}
