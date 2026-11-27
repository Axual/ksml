package io.axual.ksml.generator;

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

import io.axual.ksml.data.mapper.DataObjectFlattener;
import io.axual.ksml.data.mapper.DataTypeFlattener;
import io.axual.ksml.data.notation.NotationContext;
import io.axual.ksml.data.notation.binary.BinaryNotation;
import io.axual.ksml.definition.KeyValueStateStoreDefinition;
import io.axual.ksml.exception.TopologyException;
import io.axual.ksml.execution.ExecutionContext;
import io.axual.ksml.parser.UserTypeParser;
import io.axual.ksml.python.PythonContextConfig;
import io.axual.ksml.type.UserType;
import org.apache.kafka.streams.StreamsBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Stores without a name get the name of their operation (AXPD-12452, design D1, D2 and D7). */
class GeneratedStoreTest {
    private static UserType stringType;
    private static UserType longType;
    private TopologyResources resources;
    private TopologyBuildContext context;

    @BeforeAll
    static void registerNotations() {
        final var binaryNotation = new BinaryNotation(new NotationContext(new DataObjectFlattener(), new DataTypeFlattener()), null);
        ExecutionContext.INSTANCE.notationLibrary().register(UserType.DEFAULT_NOTATION, binaryNotation);
        ExecutionContext.INSTANCE.notationLibrary().register(BinaryNotation.NOTATION_NAME, binaryNotation);
        stringType = new UserTypeParser().parse("string").result();
        longType = new UserTypeParser().parse("long").result();
    }

    @BeforeEach
    void createContext() {
        resources = new TopologyResources("myapp");
        context = new TopologyBuildContext(new StreamsBuilder(), resources, PythonContextConfig.builder().build(), false);
    }

    @AfterEach
    void closeContext() {
        context.close();
    }

    @Test
    @DisplayName("a generated store takes the name of its operation")
    void namedAfterOperation() {
        // The operation name follows the pipeline, the type and the step's name: (TopologyResources.getStoreOperationName)
        assertThat(context.generatedStoreName("myapp_count_clicks_count")).isEqualTo("myapp_count_clicks_count");
        assertThat(context.generatedStoreName("myapp_clicks_per_user")).isEqualTo("myapp_clicks_per_user");
    }

    @Test
    @DisplayName("a generated keyValue store has the operation's types and the defaults of a declared store without options")
    void keyValueStoreDefaults() {
        final var store = context.generatedKeyValueStore("myapp_count_clicks_count", stringType, longType);

        assertThat(store.name()).isEqualTo("myapp_count_clicks_count");
        assertThat(store.keyType()).isEqualTo(stringType);
        assertThat(store.valueType()).isEqualTo(longType);
        assertThat(store.persistent()).isTrue();
        assertThat(store.timestamped()).isTrue();
        assertThat(store.logging()).isTrue();
        assertThat(store.versioned()).isFalse();
        // Left out, so it gets the default of a store that an operation materializes: cached
        assertThat(store.caching()).isNull();
        assertThat(store.declaredTimestamped()).isNull();
        assertThat(store.declaredLogging()).isNull();
    }

    @Test
    @DisplayName("a generated store is registered, and generating it again for the same operation returns the same store")
    void registeredOnce() {
        final var store = context.generatedKeyValueStore("myapp_count_clicks_count", stringType, longType);

        assertThat(context.stateStore("myapp_count_clicks_count")).isEqualTo(store);
        assertThat(context.generatedKeyValueStore("myapp_count_clicks_count", stringType, longType)).isEqualTo(store);
        // Materializing it registers it again, which must not count as a collision
        context.materialize(store);
    }

    @Test
    @DisplayName("a name Kafka doesn't allow fails with an error that names it")
    void invalidName() {
        assertThatThrownBy(() -> context.generatedStoreName("myapp_clicks per user_count"))
                .isInstanceOf(TopologyException.class)
                .hasMessageContaining("myapp_clicks per user_count");
    }

    @Test
    @DisplayName("a declared store with the generated name, registered before it, fails")
    void declaredStoreBefore() {
        resources.register("myapp_count_clicks_count", declaredStore("myapp_count_clicks_count"));

        assertThatThrownBy(() -> context.generatedKeyValueStore("myapp_count_clicks_count", stringType, longType))
                .isInstanceOf(TopologyException.class)
                .hasMessageContaining("myapp_count_clicks_count");
    }

    @Test
    @DisplayName("a declared store with the generated name, registered after it, fails")
    void declaredStoreAfter() {
        context.generatedKeyValueStore("myapp_count_clicks_count", stringType, longType);

        assertThatThrownBy(() -> context.materialize(declaredStore("myapp_count_clicks_count")))
                .isInstanceOf(TopologyException.class)
                .hasMessageContaining("myapp_count_clicks_count");
    }

    @Test
    @DisplayName("a declared store that differs only in . and _ fails, in either order")
    void declaredStoreDotUnderscore() {
        resources.register("myapp.count_clicks_count", declaredStore("myapp.count_clicks_count"));
        assertThatThrownBy(() -> context.generatedKeyValueStore("myapp_count_clicks_count", stringType, longType))
                .isInstanceOf(TopologyException.class)
                .hasMessageContaining("myapp.count_clicks_count");

        context.generatedKeyValueStore("myapp_count_pages_count", stringType, longType);
        assertThatThrownBy(() -> context.materialize(declaredStore("myapp.count_pages_count")))
                .isInstanceOf(TopologyException.class)
                .hasMessageContaining("myapp_count_pages_count");
    }

    @Test
    @DisplayName("two generated stores that differ only in . and _ fail")
    void generatedStoresDotUnderscore() {
        context.generatedKeyValueStore("myapp_a.b_count", stringType, longType);

        assertThatThrownBy(() -> context.generatedKeyValueStore("myapp_a_b_count", stringType, longType))
                .isInstanceOf(TopologyException.class)
                .hasMessageContaining("myapp_a.b_count");
    }

    @Test
    @DisplayName("declared stores that differ only in . and _ are not checked: only generated names are")
    void declaredStoresNotChecked() {
        resources.register("a.b", declaredStore("a.b"));
        resources.register("a_b", declaredStore("a_b"));

        assertThat(resources.stateStores()).containsKeys("a.b", "a_b");
    }

    private static KeyValueStateStoreDefinition declaredStore(String name) {
        return new KeyValueStateStoreDefinition(name, false, null, null, null, null, stringType, longType, null, null);
    }
}
