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
import com.google.protobuf.Descriptors.GenericDescriptor;
import io.axual.ksml.data.util.HiddenKeys;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayDeque;
import java.util.Comparator;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The descriptor id: a 64-bit hash of the normalized descriptor of a message and of every message and enum it reaches.
 * It counts the full names, field numbers, field names, types, labels, presence, {@code oneof} groups, and enum value
 * names and numbers. Options, file names and the order of declarations do not count, so a changed option gives the
 * same id. KSML keeps every descriptor that it loads by its id.
 */
public final class ProtobufDescriptorIds {
    private static final Map<Descriptor, Long> IDS = new ConcurrentHashMap<>();
    private static final Map<Long, Descriptor> DESCRIPTORS = new ConcurrentHashMap<>();

    private ProtobufDescriptorIds() {
    }

    /**
     * Gives the id of a descriptor and keeps the descriptor by its id.
     *
     * @param descriptor the message descriptor
     * @return the descriptor id
     */
    public static long keep(Descriptor descriptor) {
        final long id = IDS.computeIfAbsent(descriptor, ProtobufDescriptorIds::compute);
        if (DESCRIPTORS.putIfAbsent(id, descriptor) == null) HiddenKeys.register(id, descriptor.getFullName());
        return id;
    }

    /**
     * @param id a descriptor id
     * @return a loaded descriptor with this id, or {@code null} when KSML loaded none
     */
    public static Descriptor find(long id) {
        return DESCRIPTORS.get(id);
    }

    /**
     * @param id a descriptor id
     * @return the id as 16 hex digits, as errors and logs show it
     */
    public static String toHex(long id) {
        return "%016x".formatted(id);
    }

    private static long compute(Descriptor descriptor) {
        // Collect every reached type by full name, so the order of declarations does not count
        final var types = new TreeMap<String, GenericDescriptor>();
        final var todo = new ArrayDeque<GenericDescriptor>();
        todo.add(descriptor);
        while (!todo.isEmpty()) {
            final var type = todo.poll();
            if (types.putIfAbsent(type.getFullName(), type) != null || !(type instanceof Descriptor message)) continue;
            for (final var field : message.getFields()) {
                if (field.getJavaType() == FieldDescriptor.JavaType.MESSAGE) todo.add(field.getMessageType());
                if (field.getJavaType() == FieldDescriptor.JavaType.ENUM) todo.add(field.getEnumType());
            }
        }

        final var text = new StringBuilder("root ").append(descriptor.getFullName()).append('\n');
        for (final var type : types.values()) {
            if (type instanceof Descriptor message) {
                text.append("message ").append(message.getFullName()).append('\n');
                message.getFields().stream().sorted(Comparator.comparingInt(FieldDescriptor::getNumber))
                        .forEach(field -> appendField(text, field));
            } else if (type instanceof EnumDescriptor enumType) {
                text.append("enum ").append(enumType.getFullName()).append('\n');
                enumType.getValues().stream()
                        .sorted(Comparator.comparingInt(EnumValueDescriptor::getNumber).thenComparing(EnumValueDescriptor::getName))
                        .forEach(value -> text.append(" value ").append(value.getNumber()).append(' ').append(value.getName()).append('\n'));
            }
        }
        return hash(text.toString());
    }

    private static void appendField(StringBuilder text, FieldDescriptor field) {
        final var oneof = field.getRealContainingOneof();
        text.append(" field ").append(field.getNumber())
                .append(' ').append(field.getName())
                .append(' ').append(field.getType())
                .append(' ').append(label(field))
                .append(field.hasPresence() ? " presence" : "")
                .append(" oneof=").append(oneof != null ? oneof.getName() : "")
                .append(" type=").append(switch (field.getJavaType()) {
                    case MESSAGE -> field.getMessageType().getFullName();
                    case ENUM -> field.getEnumType().getFullName();
                    default -> "";
                })
                .append('\n');
    }

    private static String label(FieldDescriptor field) {
        if (field.isRepeated()) return "repeated";
        return field.isRequired() ? "required" : "optional";
    }

    private static long hash(String text) {
        try {
            final var digest = MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8));
            return ByteBuffer.wrap(digest, 0, Long.BYTES).getLong();
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is not available", e);
        }
    }
}
