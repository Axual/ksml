package io.axual.ksml.data.util;

/*-
 * ========================LICENSE_START=================================
 * KSML Data Library
 * %%
 * Copyright (C) 2021 - 2025 Axual B.V.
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

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.NullNode;
import tools.jackson.databind.node.ObjectNode;
import io.axual.ksml.data.exception.DataException;
import io.axual.ksml.data.value.Tuple;
import lombok.extern.slf4j.Slf4j;

import javax.annotation.Nullable;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Utility methods for converting between Jackson JsonNode trees and native Java structures
 * (List, Map, primitives), as well as simple KSML value helpers.
 */
@Slf4j
public class JsonNodeUtil {
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    /**
     * Parse a JSON array string into a Java List of native values.
     *
     * @param value JSON string representing an array; if null, returns a JSON null node mapped to null
     * @return a List of native values if parsing succeeds and the input is a JSON array; otherwise null
     */
    @Nullable
    public static List<Object> convertStringToList(String value) {
        final var tree = convertStringToJsonNode(value);
        return tree != null && tree.isArray() ? convertArrayNodeToList((ArrayNode) tree) : null;
    }

    /**
     * Parse a JSON object string into a Java Map with String keys and native values.
     *
     * @param value JSON string representing an object; if null, returns a JSON null node mapped to null
     * @return a Map<String, Object> if parsing succeeds and the input is a JSON object; otherwise null
     */
    @Nullable
    public static Map<String, Object> convertStringToMap(String value) {
        final var tree = convertStringToJsonNode(value);
        return tree != null && tree.isObject() ? convertObjectNodeToMap((ObjectNode) tree) : null;
    }

    /**
     * Parse a string into a Jackson JsonNode.
     *
     * @param value JSON string; if null, returns a JSON null node
     * @return the parsed JsonNode if successful; otherwise null
     */
    @Nullable
    public static JsonNode convertStringToJsonNode(String value) {
        if (value == null) return NullNode.getInstance(); // Allow null strings as input, returning null as native output
        try {
            return OBJECT_MAPPER.readTree(value);
        } catch (Exception mapException) {
            // Returning null is the documented contract (callers in ConvertUtil decide whether to
            // throw based on their `allowFail` flag). Log the cause at debug level so malformed JSON
            // in pipelines is at least diagnosable instead of silently swallowed.
            log.debug("Failed to parse string as JSON: {}", mapException.getMessage());
        }
        return null;
    }

    /**
     * Convert native Java values (List, Map, primitives) into a JsonNode tree.
     *
     * @param value native value to convert; null yields a JSON null node
     * @return a JsonNode representing the input value
     * @throws io.axual.ksml.data.exception.DataException if the type is unsupported
     */
    public static JsonNode convertNativeToJsonNode(Object value) {
        if (value == null) return NullNode.getInstance();
        if (value instanceof List<?> list) return convertListToJsonNode(list);
        if (value instanceof Map<?, ?> map) return convertMapToJsonNode(map);
        throw new DataException("Can not convert to JsonNode: " + value.getClass().getSimpleName());
    }

    private static JsonNode convertListToJsonNode(List<?> list) {
        final var result = OBJECT_MAPPER.createArrayNode();
        for (Object element : list) {
            addValueToArrayNode(result, element);
        }
        return result;
    }

    private static JsonNode convertMapToJsonNode(Map<?, ?> map) {
        final var result = OBJECT_MAPPER.createObjectNode();
        for (Map.Entry<?, ?> entry : map.entrySet()) {
            final var key = entry.getKey().toString();
            final var value = convertValueToJsonNode(entry.getValue());
            addKeyValueToObjectNode(result, key, value);
        }
        return result;
    }

    private static JsonNode convertTupleToJsonNode(Tuple<?> value) {
        final var result = OBJECT_MAPPER.createArrayNode();
        for (Object element : value.elements())
            addValueToArrayNode(result, convertValueToJsonNode(element));
        return result;
    }

    private static Object convertValueToJsonNode(Object value) {
        if (value == null) return NullNode.getInstance();
        if (value instanceof List<?>) return convertNativeToJsonNode(value);
        if (value instanceof Map<?, ?>) return convertNativeToJsonNode(value);
        return value;
    }

    private static JsonNode addValueToArrayNode(ArrayNode node, Object value) {
        if (value == null) return node.add(OBJECT_MAPPER.nullNode());
        if (value instanceof Boolean val) return node.add(val);
        if (value instanceof Byte val) return node.add(val);
        if (value instanceof Short val) return node.add(val);
        if (value instanceof Integer val) return node.add(val);
        if (value instanceof Long val) return node.add(val);
        if (value instanceof BigInteger val) return node.add(val);
        if (value instanceof Double val) return node.add(val);
        if (value instanceof Float val) return node.add(val);
        if (value instanceof byte[] val) return node.add(val);
        if (value instanceof String val) return node.add(val);
        if (value instanceof JsonNode val) return node.add(val);
        if (value instanceof Tuple<?> val) return node.add(convertTupleToJsonNode(val));
        if (value instanceof List<?> || value instanceof Map<?, ?>)
            return node.add(convertNativeToJsonNode(value));
        throw new DataException("Can not add value to ObjectNode: " + value.getClass().getSimpleName());
    }

    private static JsonNode addKeyValueToObjectNode(ObjectNode node, String key, Object value) {
        if (value == null) return node.set(key, OBJECT_MAPPER.nullNode());
        if (value instanceof Boolean val) return node.put(key, val);
        if (value instanceof Byte val) return node.put(key, val);
        if (value instanceof Short val) return node.put(key, val);
        if (value instanceof Integer val) return node.put(key, val);
        if (value instanceof Long val) return node.put(key, val);
        if (value instanceof BigInteger val) return node.put(key, val);
        if (value instanceof Double val) return node.put(key, val);
        if (value instanceof Float val) return node.put(key, val);
        if (value instanceof byte[] val) return node.put(key, val);
        if (value instanceof String val) return node.put(key, val);
        if (value instanceof JsonNode val) return node.set(key, val);
        if (value instanceof Tuple<?> val) return node.set(key, convertTupleToJsonNode(val));
        if (value instanceof List<?> || value instanceof Map<?, ?>)
            node.set(key, convertNativeToJsonNode(value));
        throw new DataException("Can not add value to ObjectNode: " + value.getClass().getSimpleName());
    }

    /**
     * Convert a JsonNode tree into native Java values.
     *
     * @param node the JsonNode to convert; arrays yield List and objects yield Map
     * @return native Java representation of the JsonNode
     * @throws io.axual.ksml.data.exception.DataException if the node type is unsupported
     */
    public static Object convertJsonNodeToNative(JsonNode node) {
        if (node.isArray()) return convertArrayNodeToList((ArrayNode) node);
        if (node.isObject()) return convertObjectNodeToMap((ObjectNode) node);
        throw new DataException("Can not convert from JsonNode: " + node.toPrettyString());
    }

    private static List<Object> convertArrayNodeToList(ArrayNode node) {
        final var result = new ArrayList<>();
        for (final var element : node.elements()) {
            result.add(convertJsonNodeValueToNative(element));
        }
        return result;
    }

    private static Map<String, Object> convertObjectNodeToMap(ObjectNode node) {
        final var result = new HashMap<String, Object>();
        for (final Map.Entry<String, JsonNode> entry : node.properties()) {
            result.put(entry.getKey(), convertJsonNodeValueToNative(entry.getValue()));
        }
        return result;
    }

    private static Object convertJsonNodeValueToNative(JsonNode value) {
        try {
            if (value.isNull()) return null;
            if (value.isBoolean()) return value.booleanValue();
            if (value.isShort()) return value.shortValue();
            if (value.isInt()) return value.intValue();
            if (value.isLong()) return value.longValue();
            // A uint64 value above 2^63 - 1
            if (value.isBigInteger()) return value.bigIntegerValue();
            if (value.isDouble()) return value.doubleValue();
            if (value.isFloat()) return value.floatValue();
            if (value.isBinary()) return value.binaryValue();
            if (value.isString()) return value.stringValue();
            if (value.isArray()) return convertJsonNodeToNative(value);
            if (value.isObject()) return convertJsonNodeToNative(value);
        } catch (Exception e) {
            throw new DataException("Can not convert from JSON value: " + value.getClass().getSimpleName(), e);
        }
        throw new DataException("Can not convert from JSON value: " + value.getClass().getSimpleName());
    }

    private JsonNodeUtil() {
        // Prevent instantiation
    }
}
