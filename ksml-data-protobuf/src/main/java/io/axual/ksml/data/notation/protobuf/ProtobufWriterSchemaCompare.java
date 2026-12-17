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
import com.google.protobuf.Descriptors.EnumDescriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Descriptors.FieldDescriptor.Type;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Compares the message of a producer's schema with the local message that KSML reads it with.
 *
 * <p>The compare goes in one direction, from the writer's type to the local type: a pair is safe when a local read
 * gives exactly the value that the producer wrote, for every value. A new field, a renamed field, a removed field and
 * a new enum value are safe. Unsafe are: a type change by the type rule, a name with another number, two writer fields
 * in one local {@code oneof}, an enum value with another number, a writer field with presence where the local field
 * has none, and another full name of the message.</p>
 */
public final class ProtobufWriterSchemaCompare {
    private static final String FIELD = "field '";
    private static final Map<Type, Set<Type>> SAFE = Map.of(
            Type.INT32, Set.of(Type.INT64),
            Type.ENUM, Set.of(Type.INT64, Type.INT32),
            Type.UINT32, Set.of(Type.INT64, Type.UINT64),
            Type.BOOL, Set.of(Type.INT32, Type.INT64, Type.UINT32, Type.UINT64),
            Type.SINT32, Set.of(Type.SINT64),
            Type.STRING, Set.of(Type.BYTES),
            Type.MESSAGE, Set.of(Type.BYTES));

    /**
     * The result of a compare.
     *
     * @param difference the first difference in words, or null when the writer's schema is safe to read
     * @param newFields  whether the writer's schema has fields that the local schema does not have
     * @param renamed    the fields whose number has another name in the local schema, as {@code old -> new}
     */
    public record Result(String difference, boolean newFields, List<String> renamed) {
    }

    private static final String PRODUCER = "the producer";

    private ProtobufWriterSchemaCompare() {
    }

    /**
     * Compares a writer's message with the local message.
     *
     * @param writer the message of the producer's schema
     * @param local  the message that KSML reads with
     * @return the result
     */
    public static Result compare(Descriptor writer, Descriptor local) {
        if (!writer.getFullName().equals(local.getFullName())) {
            return new Result("the producer wrote message " + writer.getFullName() + ", but the stream reads message " + local.getFullName(), false, List.of());
        }
        return walk(writer, local, PRODUCER);
    }

    /**
     * Compares the message that KSML wrote to a store or an internal topic before with the local message. The rules
     * are those of {@link #compare}, and the words name the old {@code .proto} in place of the producer.
     *
     * @param stored the message of the descriptor that KSML kept for the store or topic
     * @param local  the message that KSML reads with now
     * @return the result
     */
    public static Result compareStored(Descriptor stored, Descriptor local) {
        if (!stored.getFullName().equals(local.getFullName())) {
            return new Result("the old .proto has message " + stored.getFullName() + " and the local .proto has message " + local.getFullName(), false, List.of());
        }
        return walk(stored, local, "the old .proto");
    }

    private static Result walk(Descriptor writer, Descriptor local, String writerName) {
        final var walk = new Walk(writerName);
        final var difference = walk.message(writer, local, "");
        return new Result(difference != null ? "message " + local.getFullName() + ", " + difference : null, walk.newFields, List.copyOf(walk.renamed));
    }

    private static final class Walk {
        private final Set<String> seen = new HashSet<>();
        private final List<String> renamed = new ArrayList<>();
        private final String writerName;
        private boolean newFields;

        private Walk(String writerName) {
            this.writerName = writerName;
        }

        private String message(Descriptor writer, Descriptor local, String path) {
            if (!seen.add(writer.getFullName() + "/" + local.getFullName())) return null;
            final var localOneofs = new HashMap<String, FieldDescriptor>();
            for (final var writerField : writer.getFields()) {
                final var named = local.findFieldByName(writerField.getName());
                if (named != null && named.getNumber() != writerField.getNumber()) {
                    return FIELD + path + writerField.getName() + "': " + writerName + " has number " + writerField.getNumber()
                            + " and the local schema has number " + named.getNumber();
                }
                final var localField = local.findFieldByNumber(writerField.getNumber());
                if (localField == null) {
                    newFields = true;
                    continue;
                }
                if (!localField.getName().equals(writerField.getName())) {
                    renamed.add(path + writerField.getName() + " -> " + path + localField.getName());
                }
                final var oneof = localField.getRealContainingOneof();
                if (oneof != null) {
                    final var other = localOneofs.putIfAbsent(oneof.getName(), writerField);
                    if (other != null && (writerField.getRealContainingOneof() == null
                            || other.getRealContainingOneof() != writerField.getRealContainingOneof())) {
                        return "fields '" + path + other.getName() + "' and '" + path + writerField.getName()
                                + "' of " + writerName + " are both in the local oneof '" + path + oneof.getName() + "'";
                    }
                }
                final var difference = field(writerField, localField, path + localField.getName());
                if (difference != null) return difference;
            }
            return null;
        }

        private String field(FieldDescriptor writer, FieldDescriptor local, String name) {
            if (writer.isRepeated() && !local.isRepeated()) {
                return typeText(name, writer, local);
            }
            if (!writer.isRepeated() && !local.isRepeated() && writer.hasPresence() && !local.hasPresence()) {
                return FIELD + name + "': " + writerName + "'s field has presence and the local field has none";
            }
            if (!writer.isMapField() && local.isMapField() && writer.isRepeated()) {
                return FIELD + name + "': " + writerName + " has a repeated " + writer.getMessageType().getFullName()
                        + " and the local schema has a map";
            }
            if (writer.isMapField() && local.isMapField()) {
                final var key = field(writer.getMessageType().findFieldByNumber(1), local.getMessageType().findFieldByNumber(1), name + "[key]");
                if (key != null) return key;
                return field(writer.getMessageType().findFieldByNumber(2), local.getMessageType().findFieldByNumber(2), name + "[value]");
            }
            final var writerType = writer.getType();
            final var localType = local.getType();
            if (isMessage(writerType) && isMessage(localType)) {
                return message(writer.getMessageType(), local.getMessageType(), name + ".");
            }
            if (writerType == Type.ENUM && localType == Type.ENUM) {
                return enumValues(writer.getEnumType(), local.getEnumType(), name);
            }
            if (localType == Type.ENUM && (writerType == Type.INT32 || writerType == Type.BOOL)) {
                return local.getEnumType().isClosed() ? typeText(name, writer, local) : null;
            }
            if (writerType == localType) return null;
            return SAFE.getOrDefault(writerType, Set.of()).contains(localType) ? null : typeText(name, writer, local);
        }

        private String enumValues(EnumDescriptor writer, EnumDescriptor local, String name) {
            for (final var value : writer.getValues()) {
                final var named = local.findValueByName(value.getName());
                if (named != null && named.getNumber() != value.getNumber()) {
                    return FIELD + name + "': enum value " + value.getName() + " has number " + value.getNumber()
                            + " in " + writerName + "'s schema and " + named.getNumber() + " in the local schema";
                }
            }
            return null;
        }

        private static boolean isMessage(Type type) {
            return type == Type.MESSAGE || type == Type.GROUP;
        }

        private String typeText(String name, FieldDescriptor writer, FieldDescriptor local) {
            return FIELD + name + "': " + writerName + "'s type " + typeName(writer) + " can not be read exactly as the local type " + typeName(local);
        }

        private static String typeName(FieldDescriptor field) {
            final var type = switch (field.getType()) {
                case MESSAGE, GROUP -> field.getMessageType().getFullName();
                case ENUM -> field.getEnumType().getFullName();
                default -> field.getType().name().toLowerCase();
            };
            return field.isRepeated() ? "repeated " + type : type;
        }
    }
}
