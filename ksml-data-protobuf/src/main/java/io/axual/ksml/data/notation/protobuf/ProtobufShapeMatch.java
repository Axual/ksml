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
import com.google.protobuf.Descriptors.EnumValueDescriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.Descriptors.OneofDescriptor;

import java.util.HashSet;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * Checks whether a registered schema has the same shape as the local schema of a message, so that KSML can write the
 * id of that version.
 *
 * <p>The check compares the names of the message and every type it reaches, the syntax of their files, the field
 * numbers, names, exact types, labels, presence, {@code oneof} membership, {@code packed}, map fields and the numbers
 * and names of enum values. It does not compare comments, formatting, the order of nested types, other options,
 * {@code json_name}, reserved ranges, file names and import paths.</p>
 */
public final class ProtobufShapeMatch {
    private static final String MESSAGE_PREFIX = "message ";
    private static final String ENUM_PREFIX = "enum ";
    private static final String IN_LOCAL_AND = " in the local schema and ";
    private static final String IN_REGISTERED = " in the registered schema";

    private ProtobufShapeMatch() {
    }

    /**
     * Returns the first difference between two messages, or null when they have the same shape.
     *
     * @param local      the message of the local schema
     * @param registered the message of the registered schema
     * @return the first difference in words, or null
     */
    public static String firstDifference(Descriptor local, Descriptor registered) {
        return new Walk().message(local, registered);
    }

    private static final class Walk {
        private final Set<String> seen = new HashSet<>();

        private String message(Descriptor local, Descriptor registered) {
            if (!local.getFullName().equals(registered.getFullName())) {
                return "the local schema has message " + local.getFullName() + " where the registered schema has message " + registered.getFullName();
            }
            if (!seen.add(MESSAGE_PREFIX + local.getFullName())) return null;
            final var syntax = syntax(local.getFile(), registered.getFile(), MESSAGE_PREFIX + local.getFullName());
            if (syntax != null) return syntax;
            if (local.getOptions().getMapEntry() != registered.getOptions().getMapEntry()) {
                return MESSAGE_PREFIX + local.getFullName() + " is a map entry in only one of the schemas";
            }

            final var localFields = new TreeMap<Integer, FieldDescriptor>();
            local.getFields().forEach(f -> localFields.put(f.getNumber(), f));
            final var registeredFields = new TreeMap<Integer, FieldDescriptor>();
            registered.getFields().forEach(f -> registeredFields.put(f.getNumber(), f));
            final var numbers = new TreeSet<>(localFields.keySet());
            numbers.addAll(registeredFields.keySet());
            for (final var number : numbers) {
                final var localField = localFields.get(number);
                final var registeredField = registeredFields.get(number);
                if (registeredField == null) {
                    return "field " + number + " (" + localField.getName() + ") of message " + local.getFullName() + " is not in the registered schema";
                }
                if (localField == null) {
                    return "the registered schema has field " + number + " (" + registeredField.getName() + ") in message " + local.getFullName() + ", which the local schema does not have";
                }
                final var difference = field(localField, registeredField);
                if (difference != null) return difference;
            }
            return null;
        }

        private String field(FieldDescriptor local, FieldDescriptor registered) {
            final var where = "field " + local.getNumber() + " (" + local.getName() + ") of message " + local.getContainingType().getFullName();
            if (!local.getName().equals(registered.getName())) {
                return where + " is named " + registered.getName() + IN_REGISTERED;
            }
            if (local.getType() != registered.getType()) {
                return where + " has type " + typeName(local) + IN_LOCAL_AND + typeName(registered) + IN_REGISTERED;
            }
            if (local.isRepeated() != registered.isRepeated() || local.isRequired() != registered.isRequired()) {
                return where + " is " + label(local) + IN_LOCAL_AND + label(registered) + IN_REGISTERED;
            }
            if (local.hasPresence() != registered.hasPresence()) {
                return where + (local.hasPresence() ? " has" : " has no") + " field presence in the local schema, but"
                        + (registered.hasPresence() ? "" : " not") + IN_REGISTERED;
            }
            if (!Objects.equals(oneofName(local.getRealContainingOneof()), oneofName(registered.getRealContainingOneof()))) {
                return where + " is in " + oneofText(local.getRealContainingOneof()) + " in the local schema and in "
                        + oneofText(registered.getRealContainingOneof()) + IN_REGISTERED;
            }
            if (local.isPacked() != registered.isPacked()) {
                return where + " is" + (local.isPacked() ? "" : " not") + " packed in the local schema, but"
                        + (registered.isPacked() ? "" : " not") + IN_REGISTERED;
            }
            if (local.isMapField() != registered.isMapField()) {
                return where + " is a map in only one of the schemas";
            }
            return switch (local.getJavaType()) {
                case MESSAGE -> message(local.getMessageType(), registered.getMessageType());
                case ENUM -> enumType(local.getEnumType(), registered.getEnumType());
                default -> null;
            };
        }

        private String enumType(EnumDescriptor local, EnumDescriptor registered) {
            if (!local.getFullName().equals(registered.getFullName())) {
                return "the local schema has enum " + local.getFullName() + " where the registered schema has enum " + registered.getFullName();
            }
            if (!seen.add(ENUM_PREFIX + local.getFullName())) return null;
            final var syntax = syntax(local.getFile(), registered.getFile(), ENUM_PREFIX + local.getFullName());
            if (syntax != null) return syntax;
            final var localValues = new TreeSet<String>();
            local.getValues().forEach(v -> localValues.add(valueText(v)));
            final var registeredValues = new TreeSet<String>();
            registered.getValues().forEach(v -> registeredValues.add(valueText(v)));
            for (final var value : localValues) {
                if (!registeredValues.contains(value)) return "enum value " + value + " of enum " + local.getFullName() + " is not in the registered schema";
            }
            for (final var value : registeredValues) {
                if (!localValues.contains(value)) return "the registered schema has enum value " + value + " in enum " + local.getFullName() + ", which the local schema does not have";
            }
            return null;
        }

        private static String syntax(FileDescriptor local, FileDescriptor registered, String type) {
            final var localSyntax = syntaxOf(local);
            final var registeredSyntax = syntaxOf(registered);
            if (localSyntax.equals(registeredSyntax)) return null;
            return type + " has syntax " + localSyntax + IN_LOCAL_AND + registeredSyntax + IN_REGISTERED;
        }

        private static String syntaxOf(FileDescriptor file) {
            final var proto = file.toProto();
            if (proto.getSyntax().isEmpty() || proto.getSyntax().equals("proto2")) return "proto2";
            if (proto.getSyntax().equals("editions")) return "edition " + proto.getEdition();
            return proto.getSyntax();
        }

        private static String typeName(FieldDescriptor field) {
            return switch (field.getJavaType()) {
                case MESSAGE -> field.getType().name().toLowerCase() + " " + field.getMessageType().getFullName();
                case ENUM -> ENUM_PREFIX + field.getEnumType().getFullName();
                default -> field.getType().name().toLowerCase();
            };
        }

        private static String label(FieldDescriptor field) {
            if (field.isRepeated()) return "repeated";
            return field.isRequired() ? "required" : "singular";
        }

        private static String oneofName(OneofDescriptor oneof) {
            return oneof != null ? oneof.getName() : null;
        }

        private static String oneofText(OneofDescriptor oneof) {
            return oneof != null ? "oneof " + oneof.getName() : "no oneof";
        }

        private static String valueText(EnumValueDescriptor value) {
            return value.getName() + " = " + value.getNumber();
        }
    }
}
