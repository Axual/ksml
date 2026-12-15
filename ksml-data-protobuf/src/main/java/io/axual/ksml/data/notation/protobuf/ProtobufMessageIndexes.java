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
import com.squareup.wire.schema.Location;
import com.squareup.wire.schema.internal.parser.MessageElement;
import com.squareup.wire.schema.internal.parser.ProtoFileElement;
import com.squareup.wire.schema.internal.parser.ProtoParser;
import com.squareup.wire.schema.internal.parser.TypeElement;

import java.util.ArrayList;
import java.util.List;

/**
 * The message indexes of the Confluent wire format: the position of a message in the registered schema text.
 *
 * <p>{@link #serializerIndexes} computes them as the Apicurio and Confluent serializers do (without
 * {@code normalize.schemas}), and {@link #messageNameAt} finds the message at them as a Confluent reader does. The two
 * differ for some schemas, for example when a package part has the name of a top-level message.</p>
 */
public final class ProtobufMessageIndexes {
    private ProtobufMessageIndexes() {
    }

    /**
     * Parses schema text without its imports, as the serializers and readers do to find message indexes.
     *
     * @param fileName the name of the file, for errors
     * @param text     the schema text
     * @return the parsed file
     */
    public static ProtoFileElement parse(String fileName, String text) {
        return ProtoParser.Companion.parse(Location.get(fileName), text);
    }

    /**
     * Computes the message indexes that a serializer writes for a message.
     *
     * @param file     the registered schema
     * @param fullName the full name of the message
     * @return the indexes; empty when no part of the name is a message
     */
    public static List<Integer> serializerIndexes(ProtoFileElement file, String fullName) {
        final var result = new ArrayList<Integer>();
        List<TypeElement> types = file.getTypes();
        // Each part of the name is looked up, also the package parts
        for (final var part : fullName.split("\\.")) {
            final var messages = types.stream().filter(MessageElement.class::isInstance).toList();
            for (var index = 0; index < messages.size(); index++) {
                if (messages.get(index).getName().equals(part)) {
                    result.add(index);
                    types = messages.get(index).getNestedTypes();
                    break;
                }
            }
        }
        return List.copyOf(result);
    }

    /**
     * Finds the message at message indexes, as a Confluent reader does.
     *
     * @param file    the registered schema
     * @param indexes the indexes; an empty list means the first message
     * @return the full name of the message, or null when no message is at the indexes
     */
    public static String messageNameAt(ProtoFileElement file, List<Integer> indexes) {
        final var path = indexes.isEmpty() ? List.of(0) : indexes;
        final var name = new StringBuilder();
        List<TypeElement> types = file.getTypes();
        for (final int index : path) {
            final var message = messageAt(types, index);
            if (message == null) return null;
            if (!name.isEmpty()) name.append('.');
            name.append(message.getName());
            types = message.getNestedTypes();
        }
        final var packageName = file.getPackageName();
        return packageName != null && !packageName.isEmpty() ? packageName + "." + name : name.toString();
    }

    private static MessageElement messageAt(List<TypeElement> types, int index) {
        var count = 0;
        for (final var type : types) {
            if (type instanceof MessageElement message) {
                if (count == index) return message;
                count++;
            }
        }
        return null;
    }

    /**
     * Checks that a reader finds a message at the indexes that a serializer writes for it.
     *
     * @param file     the registered schema
     * @param fullName the full name of the message
     * @return null when the reader finds the message, otherwise the problem in words
     */
    public static String mismatch(ProtoFileElement file, String fullName) {
        final var indexes = serializerIndexes(file, fullName);
        final var found = messageNameAt(file, indexes);
        return fullName.equals(found) ? null : mismatchText(fullName, indexes, found);
    }

    /**
     * Checks a message of a local schema, as {@link #mismatch(ProtoFileElement, String)} does for a registered one. A
     * serializer that registers the schema itself prints it from this file, so the messages keep their order.
     *
     * @param message the message to write
     * @return null when a reader finds the message, otherwise the problem in words
     */
    public static String mismatch(Descriptor message) {
        final var file = message.getFile();
        final var fullName = message.getFullName();
        final var indexes = new ArrayList<Integer>();
        var types = file.getMessageTypes();
        for (final var part : fullName.split("\\.")) {
            for (var index = 0; index < types.size(); index++) {
                if (types.get(index).getName().equals(part)) {
                    indexes.add(index);
                    types = types.get(index).getNestedTypes();
                    break;
                }
            }
        }
        final var path = indexes.isEmpty() ? List.of(0) : indexes;
        final var name = new StringBuilder(file.getPackage());
        types = file.getMessageTypes();
        for (final int index : path) {
            if (index >= types.size()) return mismatchText(fullName, indexes, null);
            if (!name.isEmpty()) name.append('.');
            name.append(types.get(index).getName());
            types = types.get(index).getNestedTypes();
        }
        return fullName.contentEquals(name) ? null : mismatchText(fullName, List.copyOf(indexes), name.toString());
    }

    /**
     * @param fullName the full name of the message
     * @param indexes  the indexes that the serializer writes
     * @param found    the full name of the message that a reader finds, or null when it finds none
     * @return the problem in words
     */
    public static String mismatchText(String fullName, List<Integer> indexes, String found) {
        return "the serializer writes the message indexes " + indexes + " for message " + fullName + ", but a reader finds "
                + (found != null ? "message " + found : "no message") + " at these indexes. This happens when a part of the package"
                + " name is also the name of a top-level message. Rename the package or the message";
    }
}
