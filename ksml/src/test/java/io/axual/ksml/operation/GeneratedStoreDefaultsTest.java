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
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.processor.StateStore;
import org.apache.kafka.streams.state.SessionStore;
import org.apache.kafka.streams.state.TimestampedKeyValueStore;
import org.apache.kafka.streams.state.TimestampedWindowStore;
import org.apache.kafka.streams.state.internals.WrappedStateStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** A generated store is built like a declared store without options (AXPD-12452, task 2.6). */
class GeneratedStoreDefaultsTest {
    private static final String DEFINITION = """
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
                  - type: count
                  - type: toStream
                forEach:
                  code: log.info("count - key={}", key)
              tumbling_counts:
                from: clicks
                via:
                  - type: groupByKey
                  - type: windowByTime
                    windowType: tumbling
                    duration: 1m
                  - type: count
                  - type: toStream
                forEach:
                  code: log.info("tumbling - key={}", key)
              session_counts:
                from: clicks
                via:
                  - type: groupByKey
                  - type: windowBySession
                    inactivityGap: 1m
                  - type: count
                  - type: toStream
                forEach:
                  code: log.info("session - key={}", key)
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

    @Test
    @DisplayName("a count without a store gets a persistent, timestamped, cached and logged store")
    void countStore() throws Exception {
        final var store = store("stable_counts_count");

        assertThat(store).isInstanceOf(TimestampedKeyValueStore.class);
        assertThat(store.persistent()).isTrue();
        assertThat(hasLayer(store, "Caching")).as("cached").isTrue();
        assertThat(hasLayer(store, "ChangeLogging")).as("logged").isTrue();
    }

    @Test
    @DisplayName("a count in time windows without a store gets a persistent, timestamped, cached and logged window store")
    void windowStore() throws Exception {
        final var store = store("stable_tumbling_counts_count");

        assertThat(store).isInstanceOf(TimestampedWindowStore.class);
        assertThat(store.persistent()).isTrue();
        assertThat(hasLayer(store, "Caching")).as("cached").isTrue();
        assertThat(hasLayer(store, "ChangeLogging")).as("logged").isTrue();
    }

    @Test
    @DisplayName("a count in session windows without a store gets a persistent, cached and logged session store")
    void sessionStore() throws Exception {
        final var store = store("stable_session_counts_count");

        assertThat(store).isInstanceOf(SessionStore.class);
        assertThat(store.persistent()).isTrue();
        assertThat(hasLayer(store, "Caching")).as("cached").isTrue();
        assertThat(hasLayer(store, "ChangeLogging")).as("logged").isTrue();
    }

    private StateStore store(String name) throws Exception {
        if (driver == null) {
            final var definition = new TopologyDefinitionParser("stable")
                    .parse(ParseNode.fromRoot(YAMLObjectMapper.INSTANCE.readValue(DEFINITION, JsonNode.class), "stable"));
            generator = new TopologyGenerator("stable.app");
            driver = new TopologyTestDriver(generator.create(TestStreamsBuilder.create(), Map.of("definition", definition)));
        }
        final var store = driver.getAllStateStores().get(name);
        assertThat(store).as("store " + name).isNotNull();
        return store;
    }

    // Kafka Streams builds a store as layers (metered, caching, change logging, inner store); look for one by class name
    private static boolean hasLayer(StateStore store, String prefix) {
        StateStore current = store;
        while (current instanceof WrappedStateStore<?, ?, ?> wrapped) {
            if (current.getClass().getSimpleName().startsWith(prefix)) return true;
            current = wrapped.wrapped();
        }
        return false;
    }
}
