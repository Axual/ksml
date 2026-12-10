package io.axual.ksml.operation;

/*-
 * ========================LICENSE_START=================================
 * KSML
 * %%
 * Copyright (C) 2021 - 2024 Axual B.V.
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

import io.axual.ksml.exception.TopologyException;
import io.axual.ksml.stream.KGroupedStreamWrapper;
import io.axual.ksml.stream.KGroupedTableWrapper;
import io.axual.ksml.stream.KTableWrapper;
import io.axual.ksml.stream.SessionWindowedKStreamWrapper;
import io.axual.ksml.stream.TimeWindowedKStreamWrapper;
import org.apache.kafka.streams.kstream.KGroupedStream;
import org.apache.kafka.streams.kstream.KGroupedTable;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.kstream.Reducer;
import org.apache.kafka.streams.kstream.SessionWindowedKStream;
import org.apache.kafka.streams.kstream.TimeWindowedKStream;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static io.axual.ksml.operation.OperationTestSupport.groupedStream;
import static io.axual.ksml.operation.OperationTestSupport.groupedTable;
import static io.axual.ksml.operation.OperationTestSupport.key;
import static io.axual.ksml.operation.OperationTestSupport.keyValueStore;
import static io.axual.ksml.operation.OperationTestSupport.mockContext;
import static io.axual.ksml.operation.OperationTestSupport.mockContextWithGeneratedStores;
import static io.axual.ksml.operation.OperationTestSupport.reducer;
import static io.axual.ksml.operation.OperationTestSupport.sessionStore;
import static io.axual.ksml.operation.OperationTestSupport.sessionWindowed;
import static io.axual.ksml.operation.OperationTestSupport.storeConfig;
import static io.axual.ksml.operation.OperationTestSupport.timeWindowed;
import static io.axual.ksml.operation.OperationTestSupport.value;
import static io.axual.ksml.operation.OperationTestSupport.windowStore;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

class ReduceOperationTest extends OperationTestBase {

    @Test
    @DisplayName("reduce on a grouped stream returns a KTable and registers the reducer user function")
    @SuppressWarnings("unchecked")
    void applyToGroupedStreamCallsReduce() {
        final KGroupedStream<Object, Object> grouped = mock(KGroupedStream.class);
        final var input = new KGroupedStreamWrapper(grouped, key(), value());
        final var operation = new ReduceOperation(storeConfig("reduce"), reducer());
        final var context = mockContextWithGeneratedStores();

        assertThat(operation.apply(input, context)).isInstanceOf(KTableWrapper.class);
        verify(context).generatedKeyValueStore(eq("reduce"), any(), any());
        verify(grouped).reduce(any(Reducer.class), any(Named.class), any(Materialized.class));
        verify(context).createUserFunction(any());
    }

    @Test
    @DisplayName("reduce on a named grouped stream generates a store with the name of the step")
    void applyToGroupedStreamWithNameUsesNamed() {
        final var operation = new ReduceOperation(storeConfig("myReduce"), reducer());
        final var context = mockContextWithGeneratedStores();

        final var result = operation.apply(groupedStream(), context);

        assertThat(result).isInstanceOf(KTableWrapper.class);
        verify(context).generatedKeyValueStore(eq("myReduce"), any(), any());
    }

    @Test
    @DisplayName("reduce on a grouped table without a store generates a store and reduces with the adder and subtractor")
    @SuppressWarnings("unchecked")
    void applyToGroupedTableCallsReduce() {
        final KGroupedTable<Object, Object> grouped = mock(KGroupedTable.class);
        final var input = new KGroupedTableWrapper(grouped, key(), value());
        final var operation = new ReduceOperation(storeConfig("reduce"), reducer(), reducer());
        final var context = mockContextWithGeneratedStores();

        assertThat(operation.apply(input, context)).isInstanceOf(KTableWrapper.class);
        verify(context).generatedKeyValueStore(eq("reduce"), any(), any());
        verify(grouped).reduce(any(Reducer.class), any(Reducer.class), any(Named.class), any(Materialized.class));
    }

    @Test
    @DisplayName("reduce on a session-windowed stream without a store generates a session store, whose retention Kafka Streams sets")
    @SuppressWarnings("unchecked")
    void applyToSessionWindowedCallsReduce() {
        final SessionWindowedKStream<Object, Object> windowed = mock(SessionWindowedKStream.class);
        final var input = new SessionWindowedKStreamWrapper(windowed, Duration.ofMinutes(5), key(), value());
        final var operation = new ReduceOperation(storeConfig("reduce"), reducer());
        final var context = mockContextWithGeneratedStores();

        assertThat(operation.apply(input, context)).isInstanceOf(KTableWrapper.class);
        verify(context).generatedSessionStore(eq("reduce"), any(), any());
        verify(windowed).reduce(any(Reducer.class), any(Named.class), any(Materialized.class));
    }

    @Test
    @DisplayName("reduce on a time-windowed stream without a store generates a window store, whose size and retention Kafka Streams sets")
    @SuppressWarnings("unchecked")
    void applyToTimeWindowedCallsReduce() {
        final TimeWindowedKStream<Object, Object> windowed = mock(TimeWindowedKStream.class);
        final var input = new TimeWindowedKStreamWrapper(windowed, Duration.ofMinutes(1), Duration.ofMinutes(5), key(), value());
        final var operation = new ReduceOperation(storeConfig("reduce"), reducer());
        final var context = mockContextWithGeneratedStores();

        assertThat(operation.apply(input, context)).isInstanceOf(KTableWrapper.class);
        verify(context).generatedWindowStore(eq("reduce"), any(), any());
        verify(windowed).reduce(any(Reducer.class), any(Named.class), any(Materialized.class));
    }

    @Test
    @DisplayName("reduce on a grouped stream with a configured store materializes that store")
    void applyToGroupedStreamWithStoreMaterializes() {
        final var store = keyValueStore("store");
        final var operation = new ReduceOperation(storeConfig("reduce", store), reducer());
        final var context = mockContext();

        final var result = operation.apply(groupedStream(), context);

        assertThat(result).isInstanceOf(KTableWrapper.class);
        verify(context).materialize(store);
    }

    @Test
    @DisplayName("reduce on a grouped table with a configured store materializes that store")
    void applyToGroupedTableWithStoreMaterializes() {
        final var store = keyValueStore("store");
        final var operation = new ReduceOperation(storeConfig("reduce", store), reducer(), reducer());
        final var context = mockContext();

        final var result = operation.apply(groupedTable(), context);

        assertThat(result).isInstanceOf(KTableWrapper.class);
        verify(context).materialize(store);
    }

    @Test
    @DisplayName("reduce on a session windowed stream with a configured session store materializes that store")
    void applyToSessionWindowedWithStoreMaterializes() {
        final var store = sessionStore("store");
        final var operation = new ReduceOperation(storeConfig("reduce", store), reducer());
        final var context = mockContext();

        final var result = operation.apply(sessionWindowed(), context);

        assertThat(result).isInstanceOf(KTableWrapper.class);
        verify(context).materialize(store, store);
    }

    @Test
    @DisplayName("reduce on a time windowed stream with a configured window store materializes that store")
    void applyToTimeWindowedWithStoreMaterializes() {
        final var store = windowStore("store");
        final var operation = new ReduceOperation(storeConfig("reduce", store), reducer());
        final var context = mockContext();

        final var result = operation.apply(timeWindowed(), context);

        assertThat(result).isInstanceOf(KTableWrapper.class);
        verify(context).materialize(store, store);
    }

    @Test
    @DisplayName("reduce on a grouped table without an adder is rejected with a clear message")
    void applyToGroupedTableWithoutAdderIsRejected() {
        final var operation = new ReduceOperation(storeConfig("reduce"), reducer());
        final var input = groupedTable();
        final var context = mockContext();

        assertThatThrownBy(() -> operation.apply(input, context))
                .isInstanceOf(TopologyException.class)
                .hasMessageContaining("After groupBy on a table, reduce needs an adder and a subtractor instead of a reducer");
    }

    @Test
    @DisplayName("reduce on a grouped table without a subtractor is rejected with a clear message")
    void applyToGroupedTableWithoutSubtractorIsRejected() {
        final var operation = new ReduceOperation(storeConfig("reduce"), reducer(), null);
        final var input = groupedTable();
        final var context = mockContext();

        assertThatThrownBy(() -> operation.apply(input, context))
                .isInstanceOf(TopologyException.class)
                .hasMessageContaining("After groupBy on a table, reduce needs an adder and a subtractor instead of a reducer");
    }

    @Test
    @DisplayName("reduce on a grouped or windowed stream without a reducer is rejected with a clear message")
    void applyToStreamWithoutReducerIsRejected() {
        final var operation = new ReduceOperation(storeConfig("reduce"), reducer(), reducer());
        final var grouped = groupedStream();
        final var sessionWindowed = sessionWindowed();
        final var timeWindowed = timeWindowed();
        final var context = mockContext();

        assertThatThrownBy(() -> operation.apply(grouped, context))
                .isInstanceOf(TopologyException.class)
                .hasMessageContaining("reducer not defined");
        assertThatThrownBy(() -> operation.apply(sessionWindowed, context))
                .isInstanceOf(TopologyException.class)
                .hasMessageContaining("reducer not defined");
        assertThatThrownBy(() -> operation.apply(timeWindowed, context))
                .isInstanceOf(TopologyException.class)
                .hasMessageContaining("reducer not defined");
    }
}
