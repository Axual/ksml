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

import io.axual.ksml.stream.KStreamWrapper;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Repartitioned;
import org.apache.kafka.streams.kstream.internals.RepartitionedInternal;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import static io.axual.ksml.operation.OperationTestSupport.key;
import static io.axual.ksml.operation.OperationTestSupport.mockStream;
import static io.axual.ksml.operation.OperationTestSupport.mockContext;
import static io.axual.ksml.operation.OperationTestSupport.operationConfig;
import static io.axual.ksml.operation.OperationTestSupport.value;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

class RepartitionOperationTest extends OperationTestBase {

    @Test
    @DisplayName("repartition on a stream returns a KStream and invokes repartition with the given partition count")
    @SuppressWarnings("unchecked")
    void applyToStreamRepartitions() {
        final KStream<Object, Object> cleaned = mock(KStream.class);
        final var stream = mockStream(cleaned);
        final var input = new KStreamWrapper(stream, key(), value());
        final var operation = new RepartitionOperation(operationConfig("repartition"), 3, null);

        assertThat(operation.apply(input, mockContext())).isInstanceOf(KStreamWrapper.class);
        verify(cleaned).repartition(any(Repartitioned.class));
    }

    @Test
    @DisplayName("repartition without numberOfPartitions and partitioner passes the serdes and the name of the step")
    void applyWithoutOptionsPassesSerdesAndName() {
        final var repartitioned = repartitionedFor(new RepartitionOperation(operationConfig("my_repartition"), null, null));
        assertThat(repartitioned.keySerde()).isNotNull();
        assertThat(repartitioned.valueSerde()).isNotNull();
        // A generated name counts over the whole topology, so the topic would change when a pipeline is added above it
        assertThat(repartitioned.name()).isEqualTo("my_repartition");
    }

    @Test
    @DisplayName("repartition with numberOfPartitions passes the serdes and the name of the step")
    void applyWithNumberOfPartitionsPassesSerdesAndName() {
        final var repartitioned = repartitionedFor(new RepartitionOperation(operationConfig("my_repartition"), 3, null));
        assertThat(repartitioned.keySerde()).isNotNull();
        assertThat(repartitioned.valueSerde()).isNotNull();
        assertThat(repartitioned.name()).isEqualTo("my_repartition");
        assertThat(repartitioned.numberOfPartitions()).isEqualTo(3);
    }

    @SuppressWarnings("unchecked")
    private static RepartitionedInternal<Object, Object> repartitionedFor(RepartitionOperation operation) {
        final KStream<Object, Object> cleaned = mock(KStream.class);
        final var stream = mockStream(cleaned);
        operation.apply(new KStreamWrapper(stream, key(), value()), mockContext());
        final ArgumentCaptor<Repartitioned<Object, Object>> captor = ArgumentCaptor.forClass(Repartitioned.class);
        verify(cleaned).repartition(captor.capture());
        return new RepartitionedInternal<>(captor.getValue());
    }
}
