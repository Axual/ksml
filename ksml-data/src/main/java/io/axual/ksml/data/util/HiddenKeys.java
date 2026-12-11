package io.axual.ksml.data.util;

/*-
 * ========================LICENSE_START=================================
 * KSML Data Library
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

import io.axual.ksml.data.object.DataBytes;
import io.axual.ksml.data.object.DataList;
import io.axual.ksml.data.object.DataLong;
import io.axual.ksml.data.object.DataMap;
import io.axual.ksml.data.object.DataObject;
import io.axual.ksml.data.object.DataPrimitive;
import io.axual.ksml.data.object.DataStruct;
import io.axual.ksml.data.object.DataTuple;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The keys {@code @descriptor} and {@code @unknown} that KSML adds to every Protobuf message it reads. They are KSML's
 * own only when {@code @descriptor} holds the id of a descriptor that KSML loaded; otherwise they are normal fields.
 */
public final class HiddenKeys {
    public static final String DESCRIPTOR = "@descriptor";
    public static final String UNKNOWN = "@unknown";
    // The full message name of every loaded descriptor, by its id
    private static final Map<Long, String> MESSAGE_NAMES = new ConcurrentHashMap<>();

    private HiddenKeys() {
    }

    /**
     * Remembers a loaded descriptor, so its id makes the keys KSML's own.
     *
     * @param id       the descriptor id
     * @param fullName the full name of its message
     */
    public static void register(long id, String fullName) {
        MESSAGE_NAMES.putIfAbsent(id, fullName);
    }

    /**
     * @param value the value of {@code @descriptor}
     * @return the id, or {@code null} when the value is no number or no loaded descriptor has this id
     */
    public static Long ownId(Object value) {
        final Object number = value instanceof DataPrimitive<?> primitive ? primitive.value() : value;
        if (!(number instanceof Long || number instanceof Integer || number instanceof Short || number instanceof Byte)) return null;
        final long id = ((Number) number).longValue();
        return MESSAGE_NAMES.containsKey(id) ? id : null;
    }

    /**
     * @param struct a struct
     * @return the full message name of its own {@code @descriptor}, or {@code null} when it has none
     */
    public static String messageName(DataStruct struct) {
        if (struct == null || struct.isNull()) return null;
        final var id = ownId(struct.get(DESCRIPTOR));
        return id != null ? MESSAGE_NAMES.get(id) : null;
    }

    /**
     * Gives the keys their own types in a map that comes from Python or Java code: {@code @descriptor} a long and
     * {@code @unknown} bytes. Other values stay as they are.
     *
     * @param key   the key
     * @param value the value
     * @param own   whether the map has an own {@code @descriptor}
     * @return the typed value, or {@code null} when the key needs no other type
     */
    public static DataObject typed(String key, Object value, boolean own) {
        if (!own) return null;
        if (DESCRIPTOR.equals(key)) return new DataLong(ownId(value));
        if (UNKNOWN.equals(key)) {
            if (value instanceof byte[] bytes) return new DataBytes(bytes);
            if (value instanceof List<?> list) return new DataBytes(toBytes(list));
        }
        return null;
    }

    private static byte[] toBytes(List<?> list) {
        final var result = new byte[list.size()];
        for (int i = 0; i < result.length; i++) {
            if (!(list.get(i) instanceof Number number) || number.longValue() < 0 || number.longValue() > 255) {
                throw new IllegalArgumentException(UNKNOWN + " must hold bytes, but holds " + list.get(i) + " at index " + i);
            }
            result[i] = (byte) number.intValue();
        }
        return result;
    }

    /**
     * Removes the own keys at every level, for a target that is not the Protobuf message of the data. Changes no
     * value: a struct, list, map or tuple is copied only when something in it is removed.
     *
     * @param value the value
     * @return the value without the own keys
     */
    public static DataObject strip(DataObject value) {
        if (MESSAGE_NAMES.isEmpty()) return value;
        return switch (value) {
            case DataStruct struct when !struct.isNull() -> stripStruct(struct);
            case DataList list when !list.isNull() -> stripList(list);
            case DataMap map when !map.isNull() -> stripMap(map);
            case DataTuple tuple -> stripTuple(tuple);
            case null, default -> value;
        };
    }

    private static DataObject stripStruct(DataStruct struct) {
        final var own = messageName(struct) != null;
        DataStruct result = null;
        for (final var entry : struct.entrySet()) {
            final var key = entry.getKey();
            final var removed = own && (DESCRIPTOR.equals(key) || UNKNOWN.equals(key));
            final var stripped = removed ? null : strip(entry.getValue());
            if (result == null && (removed || stripped != entry.getValue())) {
                result = new DataStruct(struct.type().schema());
                for (final var earlier : struct.entrySet()) {
                    if (earlier.getKey().equals(key)) break;
                    result.put(earlier.getKey(), earlier.getValue());
                }
            }
            if (result != null && !removed) result.put(key, stripped);
        }
        return result != null ? result : struct;
    }

    private static DataObject stripList(DataList list) {
        DataList result = null;
        for (int i = 0; i < list.size(); i++) {
            final var element = list.get(i);
            final var stripped = strip(element);
            if (result == null && stripped != element) {
                result = new DataList(list.valueType());
                for (int j = 0; j < i; j++) result.add(list.get(j));
            }
            if (result != null) result.add(stripped);
        }
        return result != null ? result : list;
    }

    private static DataObject stripMap(DataMap map) {
        DataMap result = null;
        for (final var entry : map.entrySet()) {
            final var stripped = strip(entry.getValue());
            if (result == null && stripped != entry.getValue()) {
                result = new DataMap(map.valueType());
                for (final var earlier : map.entrySet()) {
                    if (earlier.getKey().equals(entry.getKey())) break;
                    result.put(earlier.getKey(), earlier.getValue());
                }
            }
            if (result != null) result.put(entry.getKey(), stripped);
        }
        return result != null ? result : map;
    }

    private static DataObject stripTuple(DataTuple tuple) {
        final var elements = new DataObject[tuple.elements().size()];
        var changed = false;
        for (int i = 0; i < elements.length; i++) {
            elements[i] = strip(tuple.elements().get(i));
            changed |= elements[i] != tuple.elements().get(i);
        }
        return changed ? new DataTuple(elements) : tuple;
    }
}
