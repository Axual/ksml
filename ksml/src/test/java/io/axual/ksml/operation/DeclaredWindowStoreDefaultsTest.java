package io.axual.ksml.operation;

/*-
 * ========================LICENSE_START=================================
 * KSML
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

import io.axual.ksml.TopologyGenerator;
import io.axual.ksml.data.mapper.DataObjectFlattener;
import io.axual.ksml.data.mapper.DataTypeFlattener;
import io.axual.ksml.data.notation.NotationContext;
import io.axual.ksml.data.notation.binary.BinaryNotation;
import io.axual.ksml.definition.parser.TopologyDefinitionParser;
import io.axual.ksml.execution.ExecutionContext;
import io.axual.ksml.generator.YAMLObjectMapper;
import io.axual.ksml.parser.ParseNode;
import io.axual.ksml.testutil.TestStreamsBuilder;
import io.axual.ksml.type.UserType;
import org.apache.kafka.common.serialization.LongSerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.kstream.Windowed;
import org.apache.kafka.streams.state.ReadOnlyWindowStore;
import org.graalvm.home.Version;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.condition.EnabledIf;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import tools.jackson.databind.JsonNode;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Map;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A window or session store declared on a windowed count, reduce or aggregate without {@code retention} (and, for a
 * window store, without {@code windowSize}) gets those that Kafka Streams gives a store it builds itself, as a
 * generated store does. So a store that KSML 1.x left unnamed can be pinned with {@code name} and {@code type} only
 * (AXPD-12452, task 5.3). Before, the store had retention 0, which Kafka Streams rejects.
 */
@EnabledIf(value = "isRunningOnGraalVM", disabledReason = "The reduce and aggregate functions need GraalVM")
class DeclaredWindowStoreDefaultsTest {
    private static final String TUMBLING = """
                  - type: windowByTime
                    windowType: tumbling
                    duration: 1m
                    grace: 10s
            """;
    private static final String SLIDING = """
                  - type: windowByTime
                    windowType: sliding
                    timeDifference: 2m
                    grace: 10s
            """;
    private static final String SESSION = """
                  - type: windowBySession
                    inactivityGap: 1m
                    grace: 10s
            """;
    private static final String COUNT = """
                  - type: count
            """;
    private static final String REDUCE = """
                  - type: reduce
                    reducer:
                      expression: value1 + value2
                      resultType: long
            """;
    private static final String AGGREGATE = """
                  - type: aggregate
                    initializer:
                      expression: 0
                      resultType: long
                    aggregator:
                      expression: aggregatedValue + value
                      resultType: long
            """;
    private static final String SESSION_AGGREGATE = AGGREGATE + """
                    merger:
                      expression: value1 + value2
                      resultType: long
            """;
    private static final String COGROUP = """
                  - type: cogroup
                    aggregator:
                      expression: aggregatedValue + value
                      resultType: long
            """;
    private static final String COGROUP_AGGREGATE = """
                  - type: aggregate
                    initializer:
                      expression: 0
                      resultType: long
            """;
    private static final String COGROUP_SESSION_AGGREGATE = COGROUP_AGGREGATE + """
                    merger:
                      expression: value1 + value2
                      resultType: long
            """;

    private TopologyGenerator generator;
    private TopologyTestDriver driver;

    @BeforeAll
    static void registerNotations() {
        final var binaryNotation = new BinaryNotation(new NotationContext(new DataObjectFlattener(), new DataTypeFlattener()), null);
        ExecutionContext.INSTANCE.notationLibrary().register(UserType.DEFAULT_NOTATION, binaryNotation);
        ExecutionContext.INSTANCE.notationLibrary().register(BinaryNotation.NOTATION_NAME, binaryNotation);
    }

    @AfterEach
    void close() {
        if (driver != null) driver.close();
        if (generator != null) generator.close();
    }

    static Stream<Arguments> windowStores() {
        return Stream.of(
                Arguments.of("count in tumbling windows", "", TUMBLING, COUNT, Duration.ofMinutes(1)),
                Arguments.of("count in sliding windows", "", SLIDING, COUNT, Duration.ofMinutes(2)),
                Arguments.of("reduce in tumbling windows", "", TUMBLING, REDUCE, Duration.ofMinutes(1)),
                Arguments.of("aggregate in tumbling windows", "", TUMBLING, AGGREGATE, Duration.ofMinutes(1)),
                Arguments.of("cogrouped aggregate in tumbling windows", COGROUP, TUMBLING, COGROUP_AGGREGATE, Duration.ofMinutes(1)));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("windowStores")
    @DisplayName("a window store with only a name and a type gets the retention and window size of the windows")
    void windowStoreWithoutRetention(String description, String cogroup, String windowing, String operation, Duration windowSize) throws Exception {
        build(cogroup, windowing, withStore(operation, "window"));
        driver.createInputTopic("clicks", new StringSerializer(), new LongSerializer())
                .pipeInput("a", 1L, Instant.ofEpochMilli(600_000));

        // The window store gives each window an end of start + its window size
        final ReadOnlyWindowStore<Object, Object> store = driver.getWindowStore("pinned_store");
        final var windows = new ArrayList<Windowed<Object>>();
        try (var iterator = store.all()) {
            iterator.forEachRemaining(entry -> windows.add(entry.key));
        }
        assertThat(windows).isNotEmpty().allSatisfy(window ->
                assertThat(window.window().end() - window.window().start()).as("window size").isEqualTo(windowSize.toMillis()));
    }

    static Stream<Arguments> sessionStores() {
        return Stream.of(
                Arguments.of("count in session windows", "", COUNT),
                Arguments.of("reduce in session windows", "", REDUCE),
                Arguments.of("aggregate in session windows", "", SESSION_AGGREGATE),
                Arguments.of("cogrouped aggregate in session windows", COGROUP, COGROUP_SESSION_AGGREGATE));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("sessionStores")
    @DisplayName("a session store with only a name and a type gets the retention of the sessions")
    void sessionStoreWithoutRetention(String description, String cogroup, String operation) throws Exception {
        build(cogroup, SESSION, withStore(operation, "session"));

        assertThat(driver.getAllStateStores()).containsKey("pinned_store");
    }

    private static String withStore(String operation, String type) {
        return operation + """
                    store:
                      name: pinned_store
                      type: %s
            """.formatted(type);
    }

    private void build(String cogroup, String windowing, String operation) throws Exception {
        final var definition = """
                streams:
                  clicks:
                    topic: clicks
                    keyType: string
                    valueType: long
                pipelines:
                  counts:
                    from: clicks
                    via:
                      - type: groupByKey
                """ + cogroup + windowing + operation + """
                      - type: toStream
                    forEach:
                      code: log.info("key={}", key)
                """;
        final var parsed = new TopologyDefinitionParser("stable")
                .parse(ParseNode.fromRoot(YAMLObjectMapper.INSTANCE.readValue(definition, JsonNode.class), "stable"));
        generator = new TopologyGenerator("stable.app");
        driver = new TopologyTestDriver(generator.create(TestStreamsBuilder.create(), Map.of("definition", parsed)));
    }

    static boolean isRunningOnGraalVM() {
        return Version.getCurrent().isRelease();
    }
}
