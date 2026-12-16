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
import io.axual.ksml.stream.CogroupedKStreamWrapper;
import io.axual.ksml.stream.KGroupedStreamWrapper;
import io.axual.ksml.stream.KGroupedTableWrapper;
import io.axual.ksml.stream.KTableWrapper;
import io.axual.ksml.stream.SessionWindowedKStreamWrapper;
import io.axual.ksml.stream.TimeWindowedCogroupedKStreamWrapper;
import io.axual.ksml.stream.TimeWindowedKStreamWrapper;
import org.apache.kafka.streams.kstream.Aggregator;
import org.apache.kafka.streams.kstream.CogroupedKStream;
import org.apache.kafka.streams.kstream.Initializer;
import org.apache.kafka.streams.kstream.KGroupedStream;
import org.apache.kafka.streams.kstream.KGroupedTable;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Merger;
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.kstream.SessionWindowedKStream;
import org.apache.kafka.streams.kstream.TimeWindowedCogroupedKStream;
import org.apache.kafka.streams.kstream.TimeWindowedKStream;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;

import static io.axual.ksml.operation.OperationTestSupport.aggregator;
import static io.axual.ksml.operation.OperationTestSupport.cogroupedStream;
import static io.axual.ksml.operation.OperationTestSupport.groupedStream;
import static io.axual.ksml.operation.OperationTestSupport.groupedTable;
import static io.axual.ksml.operation.OperationTestSupport.initializer;
import static io.axual.ksml.operation.OperationTestSupport.key;
import static io.axual.ksml.operation.OperationTestSupport.keyValueStore;
import static io.axual.ksml.operation.OperationTestSupport.merger;
import static io.axual.ksml.operation.OperationTestSupport.mockContext;
import static io.axual.ksml.operation.OperationTestSupport.mockContextWithGeneratedStores;
import static io.axual.ksml.operation.OperationTestSupport.sessionStore;
import static io.axual.ksml.operation.OperationTestSupport.sessionWindowed;
import static io.axual.ksml.operation.OperationTestSupport.sessionWindowedCogrouped;
import static io.axual.ksml.operation.OperationTestSupport.storeConfig;
import static io.axual.ksml.operation.OperationTestSupport.timeWindowed;
import static io.axual.ksml.operation.OperationTestSupport.timeWindowedCogrouped;
import static io.axual.ksml.operation.OperationTestSupport.value;
import static io.axual.ksml.operation.OperationTestSupport.windowStore;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

class AggregateOperationTest extends OperationTestBase {

    private AggregateOperation operation() {
        return new AggregateOperation(storeConfig("aggregate"), initializer(), aggregator(), merger(), aggregator(), aggregator());
    }

    private AggregateOperation operation(io.axual.ksml.definition.StateStoreDefinition store) {
        return new AggregateOperation(storeConfig("aggregate", store), initializer(), aggregator(), merger(), aggregator(), aggregator());
    }

    @Test
    @DisplayName("aggregate on a grouped stream without a store generates a store named after the operation and materializes it")
    @SuppressWarnings("unchecked")
    void applyToGroupedStreamCallsAggregate() {
        final KGroupedStream<Object, Object> grouped = mock(KGroupedStream.class);
        final var input = new KGroupedStreamWrapper(grouped, key(), value());
        final var context = mockContextWithGeneratedStores();

        assertThat(operation().apply(input, context)).isInstanceOf(KTableWrapper.class);
        verify(context).generatedKeyValueStore(eq("aggregate"), any(), any());
        verify(grouped).aggregate(any(Initializer.class), any(Aggregator.class), any(Named.class), any(Materialized.class));
    }

    @Test
    @DisplayName("applying to a grouped table invokes aggregate and returns a KTable")
    @SuppressWarnings("unchecked")
    void applyToGroupedTableCallsAggregate() {
        final KGroupedTable<Object, Object> grouped = mock(KGroupedTable.class);
        final var input = new KGroupedTableWrapper(grouped, key(), value());
        final var context = mockContextWithGeneratedStores();

        assertThat(operation().apply(input, context)).isInstanceOf(KTableWrapper.class);
        verify(context).generatedKeyValueStore(eq("aggregate"), any(), any());
        verify(grouped).aggregate(any(Initializer.class), any(Aggregator.class), any(Aggregator.class), any(Named.class), any(Materialized.class));
    }

    @Test
    @DisplayName("applying to a session-windowed stream invokes aggregate and returns a KTable")
    @SuppressWarnings("unchecked")
    void applyToSessionWindowedCallsAggregate() {
        final SessionWindowedKStream<Object, Object> windowed = mock(SessionWindowedKStream.class);
        final var input = new SessionWindowedKStreamWrapper(windowed, Duration.ofMinutes(1), key(), value());
        final var context = mockContextWithGeneratedStores();

        assertThat(operation().apply(input, context)).isInstanceOf(KTableWrapper.class);
        verify(context).generatedSessionStore(eq("aggregate"), any(), any());
        verify(windowed).aggregate(any(Initializer.class), any(Aggregator.class), any(Merger.class), any(Named.class), any(Materialized.class));
    }

    @Test
    @DisplayName("applying to a time-windowed stream invokes aggregate and returns a KTable")
    @SuppressWarnings("unchecked")
    void applyToTimeWindowedCallsAggregate() {
        final TimeWindowedKStream<Object, Object> windowed = mock(TimeWindowedKStream.class);
        final var input = new TimeWindowedKStreamWrapper(windowed, Duration.ofMinutes(1), Duration.ofMinutes(1), key(), value());
        final var context = mockContextWithGeneratedStores();

        assertThat(operation().apply(input, context)).isInstanceOf(KTableWrapper.class);
        verify(context).generatedWindowStore(eq("aggregate"), any(), any());
        verify(windowed).aggregate(any(Initializer.class), any(Aggregator.class), any(Named.class), any(Materialized.class));
    }

    @Test
    @DisplayName("applying to a cogrouped stream invokes aggregate and returns a KTable")
    @SuppressWarnings("unchecked")
    void applyToCogroupedStreamCallsAggregate() {
        final CogroupedKStream<Object, Object> cogrouped = mock(CogroupedKStream.class);
        final var input = new CogroupedKStreamWrapper(cogrouped, List.of(), key(), value());
        final var context = mockContextWithGeneratedStores();

        assertThat(operation().apply(input, context)).isInstanceOf(KTableWrapper.class);
        verify(context).generatedKeyValueStore(eq("aggregate"), any(), any());
        verify(cogrouped).aggregate(any(Initializer.class), any(Named.class), any(Materialized.class));
    }

    @Test
    @DisplayName("aggregate on a cogrouped stream that another pipeline added a stream to is rejected")
    void applyToExtendedCogroupedStreamIsRejected() {
        final var input = cogroupedStream();
        input.markExtended();
        final var operation = operation();
        final var context = mockContext();

        assertThatThrownBy(() -> operation.apply(input, context))
                .isInstanceOf(TopologyException.class)
                .hasMessageContaining("already has a stream added by another pipeline");
    }

    @Test
    @DisplayName("two aggregates on the same cogrouped stream are allowed")
    void applyTwiceToCogroupedStreamIsAllowed() {
        final var input = cogroupedStream();
        final var context = mockContext();
        operation().apply(input, context);

        assertThat(operation().apply(input, context)).isInstanceOf(KTableWrapper.class);
    }

    @Test
    @DisplayName("applying to a session-windowed cogrouped stream invokes aggregate with the merger and returns a KTable")
    @SuppressWarnings("unchecked")
    void applyToSessionWindowedCogroupedCallsAggregate() {
        final var input = sessionWindowedCogrouped();
        final var context = mockContextWithGeneratedStores();

        assertThat(operation().apply(input, context)).isInstanceOf(KTableWrapper.class);
        verify(context).generatedSessionStore(eq("aggregate"), any(), any());
        verify(input.sessionWindowedCogroupedKStream).aggregate(any(Initializer.class), any(Merger.class), any(Named.class), any(Materialized.class));
    }

    @Test
    @DisplayName("applying to a time-windowed cogrouped stream invokes aggregate and returns a KTable")
    @SuppressWarnings("unchecked")
    void applyToTimeWindowedCogroupedCallsAggregate() {
        final TimeWindowedCogroupedKStream<Object, Object> cogrouped = mock(TimeWindowedCogroupedKStream.class);
        final var input = new TimeWindowedCogroupedKStreamWrapper(cogrouped, cogroupedStream(), Duration.ofMinutes(1), Duration.ofMinutes(1), key(), value());
        final var context = mockContextWithGeneratedStores();

        assertThat(operation().apply(input, context)).isInstanceOf(KTableWrapper.class);
        verify(context).generatedWindowStore(eq("aggregate"), any(), any());
        verify(cogrouped).aggregate(any(Initializer.class), any(Named.class), any(Materialized.class));
    }

    @Test
    @DisplayName("aggregate on a time-windowed cogrouped stream whose cogroup another pipeline added a stream to is rejected")
    void applyToTimeWindowedCogroupedOfExtendedCogroupIsRejected() {
        final var input = timeWindowedCogrouped();
        input.source.markExtended();
        final var operation = operation();
        final var context = mockContext();

        assertThatThrownBy(() -> operation.apply(input, context))
                .isInstanceOf(TopologyException.class)
                .hasMessageContaining("already has a stream added by another pipeline");
    }

    @Test
    @DisplayName("aggregate on a session-windowed cogrouped stream whose cogroup another pipeline added a stream to is rejected")
    void applyToSessionWindowedCogroupedOfExtendedCogroupIsRejected() {
        final var input = sessionWindowedCogrouped();
        input.source.markExtended();
        final var operation = operation();
        final var context = mockContext();

        assertThatThrownBy(() -> operation.apply(input, context))
                .isInstanceOf(TopologyException.class)
                .hasMessageContaining("already has a stream added by another pipeline");
    }

    @Test
    @DisplayName("applying to a grouped stream with a store materializes that store")
    void applyToGroupedStreamWithStoreMaterializes() {
        final var store = keyValueStore("store");
        final var context = mockContext();

        assertThat(operation(store).apply(groupedStream(), context)).isInstanceOf(KTableWrapper.class);
        verify(context).materialize(store);
    }

    @Test
    @DisplayName("applying to a grouped table with a store materializes that store")
    void applyToGroupedTableWithStoreMaterializes() {
        final var store = keyValueStore("store");
        final var context = mockContext();

        assertThat(operation(store).apply(groupedTable(), context)).isInstanceOf(KTableWrapper.class);
        verify(context).materialize(store);
    }

    @Test
    @DisplayName("applying to a session-windowed stream with a store materializes that store")
    void applyToSessionWindowedWithStoreMaterializes() {
        final var store = sessionStore("store");
        final var context = mockContext();

        assertThat(operation(store).apply(sessionWindowed(), context)).isInstanceOf(KTableWrapper.class);
        verify(context).materialize(store, store);
    }

    @Test
    @DisplayName("applying to a time-windowed stream with a store materializes that store")
    void applyToTimeWindowedWithStoreMaterializes() {
        final var store = windowStore("store");
        final var context = mockContext();

        assertThat(operation(store).apply(timeWindowed(), context)).isInstanceOf(KTableWrapper.class);
        verify(context).materialize(store, store);
    }

    @Test
    @DisplayName("aggregate on a grouped table with an aggregator instead of an adder and subtractor is rejected with a clear message")
    void applyToGroupedTableWithAggregatorIsRejected() {
        final var operation = new AggregateOperation(storeConfig("aggregate"), initializer(), aggregator(), null, null, null);
        final var input = groupedTable();
        final var context = mockContext();

        assertThatThrownBy(() -> operation.apply(input, context))
                .isInstanceOf(TopologyException.class)
                .hasMessageContaining("After groupBy on a table, aggregate needs an adder and a subtractor instead of an aggregator");
    }

    @Test
    @DisplayName("aggregate on a grouped table without a subtractor is rejected with a clear message")
    void applyToGroupedTableWithoutSubtractorIsRejected() {
        final var operation = new AggregateOperation(storeConfig("aggregate"), initializer(), null, null, aggregator(), null);
        final var input = groupedTable();
        final var context = mockContext();

        assertThatThrownBy(() -> operation.apply(input, context))
                .isInstanceOf(TopologyException.class)
                .hasMessageContaining("After groupBy on a table, aggregate needs an adder and a subtractor instead of an aggregator");
    }
}
