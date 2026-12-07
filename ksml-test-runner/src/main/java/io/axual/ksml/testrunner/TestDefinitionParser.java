package io.axual.ksml.testrunner;

/*-
 * ========================LICENSE_START=================================
 * KSML Test Runner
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

import io.axual.ksml.parser.DurationParser;
import lombok.extern.slf4j.Slf4j;
import tools.jackson.core.JacksonException;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.dataformat.yaml.YAMLMapper;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * Parses a YAML test suite definition file into a {@link TestSuiteDefinition}.
 *
 * <p>Format overview: a flat YAML document (no outer wrapper) with top-level fields
 * {@code name} (optional), {@code definition} (required, path to a KSML pipeline definition
 * YAML), {@code schemaDirectory}, {@code moduleDirectory}, {@code notations} (optional map of
 * named notations with their settings), {@code streams} (map keyed by
 * logical stream name with topic/keyType/valueType), and {@code tests} (map keyed by
 * stable identifier with per-test {@code description}, {@code produce}, {@code assert}).
 */
@Slf4j
public class TestDefinitionParser {

    /** Top-level fields permitted at the suite level. Anything else triggers a "did you misplace this?" error when it appears under a test entry. */
    private static final Set<String> SUITE_LEVEL_FIELDS = Set.of(
            KSMLTestDSL.NAME, KSMLTestDSL.DEFINITION, KSMLTestDSL.SCHEMA_DIRECTORY,
            KSMLTestDSL.MODULE_DIRECTORY, KSMLTestDSL.NOTATIONS, KSMLTestDSL.STREAMS, KSMLTestDSL.TESTS);

    private static final Set<String> NOTATION_FIELDS = Set.of(
            KSMLTestDSL.Notations.TYPE, KSMLTestDSL.Notations.WIRE_FORMAT,
            KSMLTestDSL.Notations.EXTRA_FIELDS, KSMLTestDSL.Notations.WRITER_SCHEMA_CHECK);
    private static final Set<String> NOTATION_TYPES = Set.of(
            NotationDefinition.APICURIO_PROTOBUF, NotationDefinition.CONFLUENT_PROTOBUF);

    // STRICT_DUPLICATE_DETECTION makes Jackson throw on duplicate keys at any nesting level
    // instead of silently keeping one of them. The thrown JsonParseException carries line/column
    // info we surface in the error message.
    private static final ObjectMapper YAML_MAPPER = YAMLMapper.builder()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .build();

    /**
     * Parse a test suite definition file into a {@link TestSuiteDefinition}.
     * @param testFile {@link @link Path} to the test suite definition file.
     * @return a TestSuiteDefinition object.
     * @throws IOException if the file cannot be read or parsed.
     * @throws TestDefinitionException if the file is malformed.
     */
    public TestSuiteDefinition parse(Path testFile) throws IOException {
        log.debug("Parsing test suite definition from {}", testFile);
        var content = Files.readString(testFile);

        JsonNode root;
        try {
            root = YAML_MAPPER.readTree(content);
        } catch (JacksonException e) {
            // Catches duplicate-key detection and other YAML-level malformation
            throw new TestDefinitionException(
                    "Invalid YAML in " + testFile + ": " + e.getOriginalMessage(), e);
        }
        if (root == null || !root.isObject()) {
            throw new TestDefinitionException("Top-level YAML node must be an object in " + testFile);
        }

        var fieldExtractor = new FieldExtractor(root, testFile);

        var declaredName = fieldExtractor.optionalString(KSMLTestDSL.NAME);
        var name = (declaredName != null && !declaredName.isEmpty())
                ? declaredName
                : filenameWithoutExtension(testFile);
        var definition = fieldExtractor.requireString(KSMLTestDSL.DEFINITION);
        var schemaDirectory = fieldExtractor.optionalString(KSMLTestDSL.SCHEMA_DIRECTORY);
        var moduleDirectory = fieldExtractor.optionalString(KSMLTestDSL.MODULE_DIRECTORY);

        var notations = parseNotations(root.get(KSMLTestDSL.NOTATIONS), testFile);
        var streams = parseStreams(root.get(KSMLTestDSL.STREAMS), testFile);
        var tests = parseTests(root.get(KSMLTestDSL.TESTS), streams.keySet(), testFile);

        return new TestSuiteDefinition(name, definition, schemaDirectory, moduleDirectory, notations, streams, tests);
    }

    /**
     * Return the filename portion of {@code path} without its extension.
     */
    public static String filenameWithoutExtension(Path path) {
        var name = path.getFileName().toString();
        var dot = name.lastIndexOf('.');
        return dot > 0 ? name.substring(0, dot) : name;
    }

    /**
     * Build a topic-to-stream map for callers that need to look up types by topic name
     * (e.g., the assertion runner's deserializer resolution and the schema registry population).
     * @param suite the parsed test suite definition.
     * @return a map of topic name to stream definition.
     */
    public static Map<String, StreamDefinition> buildTopicTypeMap(TestSuiteDefinition suite) {
        var map = new LinkedHashMap<String, StreamDefinition>();
        if (suite.streams() != null) {
            for (var entry : suite.streams().values()) {
                map.put(entry.topic(), entry);
            }
        }
        return map;
    }

    /**
     * Parse the optional notations map from the YAML test definition.
     * @param notationsNode the notations node in the YAML test definition, or null.
     * @param testFile the path to the test suite definition file.
     * @return a map of notation name to notation definition, empty when the file has none.
     */
    private LinkedHashMap<String, NotationDefinition> parseNotations(JsonNode notationsNode, Path testFile) {
        var result = new LinkedHashMap<String, NotationDefinition>();
        if (notationsNode == null || notationsNode.isNull()) {
            return result;
        }
        if (!notationsNode.isObject()) {
            throw new TestDefinitionException("'" + KSMLTestDSL.NOTATIONS + "' must be a map in " + testFile);
        }
        for (var entry : notationsNode.properties()) {
            var notationName = entry.getKey();
            validateIdentifier("notation", notationName, testFile);
            var entryNode = entry.getValue();
            if (!entryNode.isObject()) {
                throw new TestDefinitionException(
                        "Notation entry '" + notationName + "' must be an object in " + testFile);
            }
            entryNode.forEachEntry((field, ignored) -> {
                if (!NOTATION_FIELDS.contains(field)) {
                    throw new TestDefinitionException("Notation '" + notationName + "' has the unknown field '" + field
                            + "'; allowed fields: " + String.join(", ", new TreeSet<>(NOTATION_FIELDS)) + " (" + testFile + ")");
                }
            });
            var ef = new FieldExtractor(entryNode, testFile);
            var type = ef.requireString(KSMLTestDSL.Notations.TYPE);
            if (!NOTATION_TYPES.contains(type)) {
                throw new TestDefinitionException("Notation '" + notationName + "' has the type '" + type
                        + "'; allowed types: " + String.join(", ", new TreeSet<>(NOTATION_TYPES)) + " (" + testFile + ")");
            }
            result.put(notationName, new NotationDefinition(type,
                    ef.optionalString(KSMLTestDSL.Notations.WIRE_FORMAT),
                    ef.optionalString(KSMLTestDSL.Notations.EXTRA_FIELDS),
                    ef.optionalString(KSMLTestDSL.Notations.WRITER_SCHEMA_CHECK)));
        }
        return result;
    }

    /**
     * Parse the streams map from the YAML test definition.
     * @param streamsNode the streams node in the YAML test definition.
     * @param testFile the path to the test suite definition file.
     * @return a map of stream key to stream definition.
     */
    private LinkedHashMap<String, StreamDefinition> parseStreams(JsonNode streamsNode, Path testFile) {
        var result = new LinkedHashMap<String, StreamDefinition>();
        if (streamsNode == null || streamsNode.isNull()) {
            throw new TestDefinitionException("Missing required '" + KSMLTestDSL.STREAMS + "' map in " + testFile);
        }
        if (!streamsNode.isObject()) {
            throw new TestDefinitionException("'" + KSMLTestDSL.STREAMS + "' must be a map in " + testFile);
        }
        if (streamsNode.isEmpty()) {
            throw new TestDefinitionException(
                    "'" + KSMLTestDSL.STREAMS + "' map must contain at least one entry in " + testFile);
        }

        var seenTopics = new HashMap<String, String>(); // topic -> first stream key that used it
        var fields = streamsNode.properties();
        for (var entry : fields) {
            var streamKey = entry.getKey();
            validateIdentifier("stream", streamKey, testFile);

            var entryNode = entry.getValue();
            if (!entryNode.isObject()) {
                throw new TestDefinitionException(
                        "Stream entry '" + streamKey + "' must be an object in " + testFile);
            }
            var ef = new FieldExtractor(entryNode, testFile);
            var topic = ef.requireString(KSMLTestDSL.Streams.TOPIC);
            var keyType = ef.optionalString(KSMLTestDSL.Streams.KEY_TYPE, "string");
            var valueType = ef.optionalString(KSMLTestDSL.Streams.VALUE_TYPE, "string");

            // Note: type-string validation (e.g., rejection of bare 'confluent_avro' or 'json:Foo')
            // is deferred to runtime. UserTypeParser depends on the global notation library, which
            // is registered in TestExecutionContext.setup() which happens after parsing. Errors
            // surface as a runtime ERROR result when the runner tries to construct a serde for
            // the type.

            // Reject duplicate topic across streams
            var existing = seenTopics.put(topic, streamKey);
            if (existing != null) {
                throw new TestDefinitionException(
                        "Streams '" + existing + "' and '" + streamKey + "' both reference topic '"
                                + topic + "'; each topic may appear at most once in 'streams' (" + testFile + ")");
            }

            result.put(streamKey, new StreamDefinition(topic, keyType, valueType));
        }
        return result;
    }

    /**
     * Parse the tests map from the YAML test definition.
     * @param testsNode the tests node in the YAML test definition.
     * @param streamKeys the keys of the streams map.
     * @param testFile the path to the test suite definition file.
     * @return a map of test key to test definition.
     */
    private LinkedHashMap<String, TestCaseDefinition> parseTests(JsonNode testsNode,
                                                                 Set<String> streamKeys,
                                                                 Path testFile) {
        validateTestsNode(testsNode, testFile);

        var result = new LinkedHashMap<String, TestCaseDefinition>();
        var fields = testsNode.properties();
        for (var entry : fields) {
            var testKey = entry.getKey();
            result.put(testKey, parseTestEntry(testKey, entry.getValue(), streamKeys, testFile));
        }
        return result;
    }

    private static void validateTestsNode(JsonNode testsNode, Path testFile) {
        if (testsNode == null || testsNode.isNull()) {
            throw new TestDefinitionException("Missing required '" + KSMLTestDSL.TESTS + "' map in " + testFile);
        }
        if (!testsNode.isObject()) {
            throw new TestDefinitionException("'" + KSMLTestDSL.TESTS + "' must be a map in " + testFile);
        }
        if (testsNode.isEmpty()) {
            throw new TestDefinitionException(
                    "'" + KSMLTestDSL.TESTS + "' map must contain at least one entry in " + testFile);
        }
    }

    private TestCaseDefinition parseTestEntry(String testKey, JsonNode entryNode, Set<String> streamKeys, Path testFile) {
        validateIdentifier("test", testKey, testFile);

        if (!entryNode.isObject()) {
            throw new TestDefinitionException(
                    "Test entry '" + testKey + "' must be an object in " + testFile);
        }

        // Reject suite-level fields appearing inside a test entry
        entryNode.forEachEntry((field, ignored) -> {
            if (SUITE_LEVEL_FIELDS.contains(field)) {
                throw new TestDefinitionException(
                        "Field '" + field + "' is a suite-level field and cannot appear under test '"
                                + testKey + "' (" + testFile + ")");
            }
        });

        var description = optionalText(entryNode.get(KSMLTestDSL.Tests.DESCRIPTION));
        var produceNode = entryNode.get(KSMLTestDSL.Tests.PRODUCE);
        if (produceNode == null) {
            throw new TestDefinitionException(
                    "Test '" + testKey + "' is missing required field '" + KSMLTestDSL.Tests.PRODUCE + "' in " + testFile);
        }
        if (!produceNode.isArray()) {
            throw new TestDefinitionException(
                    "Test '" + testKey + "' field '" + KSMLTestDSL.Tests.PRODUCE + "' must be an array in " + testFile);
        }
        var assertNode = entryNode.get(KSMLTestDSL.Tests.ASSERT);
        if (assertNode == null) {
            throw new TestDefinitionException(
                    "Test '" + testKey + "' is missing required field '" + KSMLTestDSL.Tests.ASSERT + "' in " + testFile);
        }
        if (!assertNode.isArray()) {
            throw new TestDefinitionException(
                    "Test '" + testKey + "' field '" + KSMLTestDSL.Tests.ASSERT + "' must be an array in " + testFile);
        }

        var produceBlocks = parseProduceBlocks(produceNode, streamKeys, testKey, testFile);
        var assertBlocks = parseAssertBlocks(assertNode, streamKeys, testKey, testFile);

        return new TestCaseDefinition(description, produceBlocks, assertBlocks);
    }

    /**
     * Parse the produce blocks from the YAML test definition.
     * @param produceArray the produce array in the YAML test definition.
     * @param streamKeys the keys of the streams map.
     * @param testKey the name of the test in the YAML test definition.
     * @param testFile the path to the test suite definition file.
     * @return a list of {@link ProduceBlock}.
     */
    private List<ProduceBlock> parseProduceBlocks(JsonNode produceArray, Set<String> streamKeys,
                                                  String testKey, Path testFile) {
        var blocks = new ArrayList<ProduceBlock>();
        for (var blockNode : produceArray) {
            var f = new FieldExtractor(blockNode, testFile);
            var to = f.requireString(KSMLTestDSL.Produce.TO);
            if (!streamKeys.contains(to)) {
                throw new TestDefinitionException(
                        "Produce block in test '" + testKey + "' references stream '" + to
                                + "' that is not declared in '" + KSMLTestDSL.STREAMS + ":' (" + testFile + ")");
            }
            var messages = parseMessages(blockNode.get(KSMLTestDSL.Produce.MESSAGES));
            var generator = f.mapField(KSMLTestDSL.Produce.GENERATOR);
            var count = f.optionalLong(KSMLTestDSL.Produce.COUNT).orElse(null);
            var advanceWallClockTime = parseAdvanceWallClockTime(blockNode, to, testKey, testFile);

            var block = new ProduceBlock(to, messages, generator, count, advanceWallClockTime);
            block.validate();
            blocks.add(block);
        }
        return blocks;
    }

    /**
     * Parse the optional wall-clock time step of a produce block: a KSML duration, not negative.
     * @return the duration, or null when the block has none.
     */
    private Duration parseAdvanceWallClockTime(JsonNode blockNode, String to, String testKey, Path testFile) {
        var node = blockNode.get(KSMLTestDSL.Produce.ADVANCE_WALL_CLOCK_TIME);
        if (node == null || node.isNull()) return null;
        var error = "Invalid '" + KSMLTestDSL.Produce.ADVANCE_WALL_CLOCK_TIME + "' in produce block to '" + to
                + "' in test '" + testKey + "' (" + testFile + "): ";
        if (!node.isString() && !node.isIntegralNumber()) {
            throw new TestDefinitionException(error + "expected a duration such as '1m', got " + node);
        }
        Duration result;
        try {
            result = DurationParser.parseDuration(node.asString(), false);
        } catch (RuntimeException e) {
            throw new TestDefinitionException(error + e.getMessage());
        }
        if (result.isNegative()) {
            throw new TestDefinitionException(error + "must not be negative, got " + node.asString());
        }
        return result;
    }

    /**
     * Parse the assert blocks from the YAML test definition.
     * @param assertArray the assert array in the YAML test definition.
     * @param streamKeys the keys of the streams map.
     * @param testKey the name of the test in the YAML test definition.
     * @param testFile the path to the test suite definition file.
     * @return a list of {@link AssertBlock}.
     */
    private List<AssertBlock> parseAssertBlocks(JsonNode assertArray, Set<String> streamKeys,
                                                String testKey, Path testFile) {
        var blocks = new ArrayList<AssertBlock>();
        for (var blockNode : assertArray) {
            var f = new FieldExtractor(blockNode, testFile);
            var on = f.optionalString(KSMLTestDSL.Assert.ON);
            if (on != null && !streamKeys.contains(on)) {
                throw new TestDefinitionException(
                        "Assert block in test '" + testKey + "' references stream '" + on
                                + "' that is not declared in '" + KSMLTestDSL.STREAMS + ":' (" + testFile + ")");
            }
            var stores = f.stringListField(KSMLTestDSL.Assert.STORES);
            var code = f.requireString(KSMLTestDSL.Assert.CODE);

            var block = new AssertBlock(on, stores, code);
            block.validate();
            blocks.add(block);
        }
        return blocks;
    }

    /**
     * Parse a list of messages from a YAML messages array.
     * @param messagesNode the messages array node in the YAML test definition.
     * @return the parsed {@link TestMessage} list, or an empty list if {@code messagesNode} is absent.
     */
    private List<TestMessage> parseMessages(JsonNode messagesNode) {
        if (messagesNode == null || !messagesNode.isArray()) {
            return List.of();
        }
        var messages = new ArrayList<TestMessage>();
        for (var msgNode : messagesNode) {
            var key = FieldExtractor.nodeToObject(msgNode.get(KSMLTestDSL.Message.KEY));
            var value = FieldExtractor.nodeToObject(msgNode.get(KSMLTestDSL.Message.VALUE));
            Long timestamp = null;
            if (msgNode.has(KSMLTestDSL.Message.TIMESTAMP)) {
                timestamp = msgNode.get(KSMLTestDSL.Message.TIMESTAMP).asLong();
            }
            messages.add(new TestMessage(key, value, timestamp));
        }
        return messages;
    }

    private static String optionalText(JsonNode node) {
        if (node == null || node.isNull()) {
            return null;
        }
        return node.asString();
    }

    private static void validateIdentifier(String kind, String key, Path testFile) {
        if (!KSMLTestDSL.IDENTIFIER_PATTERN.matcher(key).matches()) {
            throw new TestDefinitionException(
                    "Invalid " + kind + " key '" + key + "': must match "
                            + KSMLTestDSL.IDENTIFIER_PATTERN.pattern()
                            + " (alphanumeric and underscore, starting with a letter) in " + testFile);
        }
    }

}
