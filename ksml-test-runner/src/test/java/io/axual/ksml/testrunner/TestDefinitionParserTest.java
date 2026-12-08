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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;

class TestDefinitionParserTest {

    private final TestDefinitionParser parser = new TestDefinitionParser();

    private Path resource(String name) {
        var url = getClass().getClassLoader().getResource(name);
        assertNotNull(url, "Test resource not found: " + name);
        return Path.of(url.getPath());
    }

    @Test
    void parsesValidSuiteDefinition() throws IOException {
        var suite = parser.parse(resource("valid-test-definition.yaml"));

        assertEquals("Filter keeps only blue sensors", suite.name());
        assertEquals("pipelines/test-filter.yaml", suite.definition());
        assertEquals("schemas", suite.schemaDirectory());

        // Streams
        assertEquals(2, suite.streams().size());
        assertTrue(suite.streams().containsKey("sensor_source"));
        assertTrue(suite.streams().containsKey("sensor_filtered"));
        assertEquals("ksml_sensordata_avro", suite.streams().get("sensor_source").topic());
        assertEquals("avro:SensorData", suite.streams().get("sensor_source").valueType());

        // Tests
        assertEquals(1, suite.tests().size());
        var testCase = suite.tests().get("blue_sensors_pass");
        assertNotNull(testCase);

        // Produce block references stream by name
        assertEquals(1, testCase.produce().size());
        var produce = testCase.produce().getFirst();
        assertEquals("sensor_source", produce.to());
        assertEquals(3, produce.messages().size());
        assertTrue(produce.generator().isEmpty());

        // First message: no timestamp
        var msg1 = produce.messages().getFirst();
        assertEquals("sensor1", msg1.key());
        assertInstanceOf(Map.class, msg1.value());
        assertNull(msg1.timestamp());

        // Third message: has timestamp
        var msg3 = produce.messages().get(2);
        assertEquals(1000L, msg3.timestamp());

        // Assert blocks
        assertEquals(1, testCase.assertions().size());
        var assertBlock = testCase.assertions().getFirst();
        assertEquals("sensor_filtered", assertBlock.on());
        assertTrue(assertBlock.stores().isEmpty());
        assertNotNull(assertBlock.code());
        assertTrue(assertBlock.code().contains("assert len(records) == 2"));
    }

    @Test
    void suiteNameFallsBackToFilenameWhenYamlOmitsName() throws IOException {
        // defaults-test.yaml declares its own name explicitly, so to test the fallback we copy
        // its contents into a temp file with no `name:` field and parse that.
        var original = resource("defaults-test.yaml");
        var content = java.nio.file.Files.readString(original)
                .lines()
                .filter(line -> !line.startsWith("name:"))
                .collect(java.util.stream.Collectors.joining("\n"));
        var tmp = java.nio.file.Files.createTempFile("anonymous-suite", ".yaml");
        try {
            java.nio.file.Files.writeString(tmp, content);
            var suite = parser.parse(tmp);
            assertNotNull(suite.name(), "Parser must populate a name fallback when YAML omits it");
            assertEquals(TestDefinitionParser.filenameWithoutExtension(tmp), suite.name());
        } finally {
            java.nio.file.Files.deleteIfExists(tmp);
        }
    }

    @Test
    void parsesTestWithStoreAssertions() throws IOException {
        var suite = parser.parse(resource("valid-test-with-stores.yaml"));

        assertEquals("State store tracks last sensor reading", suite.name());

        var testCase = suite.tests().values().iterator().next();
        var assertBlock = testCase.assertions().getFirst();
        assertNull(assertBlock.on());
        assertNotNull(assertBlock.stores());
        assertEquals(1, assertBlock.stores().size());
        assertEquals("last_sensor_data_store", assertBlock.stores().getFirst());
    }

    @Test
    void rejectsMissingTests() {
        var path = resource("missing-tests.yaml");
        var ex = assertThrows(TestDefinitionException.class,
                () -> parser.parse(path));
        assertTrue(ex.getMessage().contains("Missing required 'tests' map")
                        || ex.getMessage().contains("at least one entry"),
                "expected missing-tests message but got: " + ex.getMessage());
    }

    @Test
    void rejectsMissingProduce() {
        var path = resource("missing-produce.yaml");
        var ex = assertThrows(TestDefinitionException.class,
                () -> parser.parse(path));
        assertTrue(ex.getMessage().contains("missing required field 'produce'"),
                "expected missing-produce message but got: " + ex.getMessage());
    }

    @Test
    void rejectsAssertWithoutOnOrStores() {
        var path = resource("assert-no-topic-no-stores.yaml");
        var ex = assertThrows(TestDefinitionException.class,
                () -> parser.parse(path));
        assertTrue(ex.getMessage().contains("must have at least 'on' or non-empty 'stores'"),
                "expected on-or-stores message but got: " + ex.getMessage());
    }

    @Test
    void rejectsInvalidTestKey() {
        var path = resource("invalid-test-key.yaml");
        var ex = assertThrows(TestDefinitionException.class,
                () -> parser.parse(path));
        assertTrue(ex.getMessage().contains("Invalid test key"),
                "expected invalid-test-key message but got: " + ex.getMessage());
    }

    @Test
    void rejectsInvalidStreamKey() {
        var path = resource("invalid-stream-key.yaml");
        var ex = assertThrows(TestDefinitionException.class,
                () -> parser.parse(path));
        assertTrue(ex.getMessage().contains("Invalid stream key"),
                "expected invalid-stream-key message but got: " + ex.getMessage());
    }

    @Test
    void rejectsDuplicateTestKey() {
        var path = resource("duplicate-test-key.yaml");
        var ex = assertThrows(TestDefinitionException.class,
                () -> parser.parse(path));
        assertTrue(ex.getMessage().contains("Duplicate"),
                "expected Duplicate message but got: " + ex.getMessage());
    }

    @Test
    void rejectsDuplicateStreamTopic() {
        var path = resource("duplicate-stream-topic.yaml");
        var ex = assertThrows(TestDefinitionException.class,
                () -> parser.parse(path));
        assertTrue(ex.getMessage().contains("both reference topic"),
                "expected duplicate-topic message but got: " + ex.getMessage());
    }

    @Test
    void rejectsUndefinedStreamReference() {
        var path = resource("undefined-stream-reference.yaml");
        var ex = assertThrows(TestDefinitionException.class,
                () -> parser.parse(path));
        assertTrue(ex.getMessage().contains("not declared in 'streams:'"),
                "expected undefined-reference message but got: " + ex.getMessage());
    }

    // Note: rejection of bare schema-bearing notations (e.g., 'confluent_avro' without a schema
    // name) and other UserTypeParser-driven errors happen at runtime, not parse time, because the
    // parser does not depend on the global notation library. End-to-end coverage lives in
    // KSMLTestRunnerTest.invalidDefinitionsReturnNonPass.

    @Test
    void parsesMessageValueAsMap() throws IOException {
        var suite = parser.parse(resource("valid-test-definition.yaml"));
        var testCase = suite.tests().get("blue_sensors_pass");
        var value = testCase.produce().getFirst().messages().getFirst().value();
        assertInstanceOf(Map.class, value);

        @SuppressWarnings("unchecked")
        var map = (Map<String, Object>) value;
        assertEquals("sensor1", map.get("name"));
        assertEquals("blue", map.get("color"));
        assertEquals("Amsterdam", map.get("city"));
    }

    @Test
    void parsesOptionalSchemaDirectory() throws IOException {
        var suite = parser.parse(resource("valid-test-with-stores.yaml"));
        assertEquals("schemas", suite.schemaDirectory());
    }

    @Test
    void omittedKeyTypeAndValueTypeDefaultToString() throws IOException {
        var suite = parser.parse(resource("defaults-test.yaml"));

        var inputStream = suite.streams().get("input");
        assertEquals("string", inputStream.keyType());
        assertEquals("string", inputStream.valueType());
    }

    @Test
    void buildTopicTypeMapKeysByTopic() throws IOException {
        var suite = parser.parse(resource("sample-filter-test-confluent-avro.yaml"));
        var map = TestDefinitionParser.buildTopicTypeMap(suite);

        assertTrue(map.containsKey("ksml_sensordata_avro"));
        assertTrue(map.containsKey("ksml_sensordata_filtered"));

        var inputEntry = map.get("ksml_sensordata_avro");
        assertEquals("string", inputEntry.keyType());
        assertEquals("avro:SensorData", inputEntry.valueType());
    }

    @Test
    void parsesAdvanceWallClockTime() throws IOException {
        var suite = parser.parse(resource("sample-punctuate-test.yaml"));
        var blocks = suite.tests().get("interleaved_time_steps").produce();
        assertEquals(java.time.Duration.ofMinutes(1), blocks.get(0).advanceWallClockTime());
        assertNull(blocks.get(1).advanceWallClockTime());
        // A block with only a time step has no messages
        assertTrue(blocks.get(2).messages().isEmpty());
        assertEquals(java.time.Duration.ofSeconds(60), blocks.get(2).advanceWallClockTime());
    }

    @Test
    void parsesAdvanceWallClockTimeInMilliseconds() throws IOException {
        var suite = parser.parse(resource("advance-wall-clock-millis.yaml"));
        var block = suite.tests().get("millis_time_step").produce().get(0);
        assertEquals(java.time.Duration.ofMillis(500), block.advanceWallClockTime());
    }

    @Test
    void rejectsNegativeAdvanceWallClockTime() {
        var path = resource("advance-wall-clock-negative.yaml");
        var e = assertThrows(TestDefinitionException.class, () -> parser.parse(path));
        assertTrue(e.getMessage().contains("Invalid 'advanceWallClockTime' in produce block to 'input' in test 'bad_time_step'"), e.getMessage());
        assertTrue(e.getMessage().contains("must not be negative"), e.getMessage());
    }

    @Test
    void rejectsInvalidAdvanceWallClockTime() {
        var path = resource("advance-wall-clock-invalid.yaml");
        var e = assertThrows(TestDefinitionException.class, () -> parser.parse(path));
        assertTrue(e.getMessage().contains("Invalid 'advanceWallClockTime' in produce block to 'input' in test 'bad_time_step'"), e.getMessage());
    }

    @Test
    void parsesNotationsBlock()throws IOException {
        var suite = parser.parse(resource("sample-filter-test-protobuf-notations.yaml"));
        var notation = suite.notations().get("sensor_protobuf");
        assertNotNull(notation, "notation 'sensor_protobuf' not parsed");
        assertEquals(NotationDefinition.CONFLUENT_PROTOBUF, notation.type());
        assertEquals(Map.of("extraFields", "fail", "writerSchemaCheck", "fail"), notation.settings());
    }

    @Test
    void suiteWithoutNotationsBlockHasNoNotations() throws IOException {
        assertTrue(parser.parse(resource("sample-filter-test.yaml")).notations().isEmpty());
    }

    static Stream<Arguments> invalidNotations() {
        return Stream.of(
                Arguments.of("""
                          my_proto:
                            type: apicurio_protobuf
                            extraField: drop
                        """, List.of("Notation 'my_proto' has the unknown field 'extraField'",
                        "extraFields, type, wireFormat, writerSchemaCheck")),
                Arguments.of("""
                          my_proto:
                            type: protobuf
                        """, List.of("Notation 'my_proto' has the type 'protobuf'; allowed types: apicurio_protobuf, confluent_protobuf")),
                Arguments.of("""
                          my_proto:
                            extraFields: fail
                        """, List.of("Missing required field 'type'")),
                Arguments.of("""
                          - my_proto
                        """, List.of("'notations' must be a map")));
    }

    @ParameterizedTest
    @MethodSource("invalidNotations")
    void rejectsInvalidNotations(String notations, List<String> expectedTexts, @TempDir Path dir) throws IOException {
        var path = suiteWithNotations(dir, notations);
        var e = assertThrows(TestDefinitionException.class, () -> parser.parse(path));
        for (var text : expectedTexts) {
            assertTrue(e.getMessage().contains(text), e.getMessage());
        }
    }

    private static Path suiteWithNotations(Path dir, String notations) throws IOException {
        var file = dir.resolve("suite.yaml");
        Files.writeString(file, """
                definition: pipelines/test-passthrough.yaml
                notations:
                """ + notations + """
                streams:
                  source:
                    topic: input_topic
                tests:
                  one:
                    produce:
                      - to: source
                        messages:
                          - key: "k1"
                            value: "v1"
                    assert:
                      - on: source
                        code: |
                          assert len(records) == 1
                """);
        return file;
    }
}
