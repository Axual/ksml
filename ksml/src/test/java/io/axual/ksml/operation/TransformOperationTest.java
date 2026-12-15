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
import org.apache.kafka.streams.kstream.KeyValueMapper;
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.kstream.ValueMapperWithKey;
import org.apache.kafka.streams.processor.api.FixedKeyProcessorSupplier;
import org.apache.kafka.streams.processor.api.ProcessorSupplier;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.InOrder;

import java.util.function.Consumer;
import java.util.stream.Stream;

import static io.axual.ksml.operation.OperationTestSupport.key;
import static io.axual.ksml.operation.OperationTestSupport.keyTransformer;
import static io.axual.ksml.operation.OperationTestSupport.keyTransformerWithStore;
import static io.axual.ksml.operation.OperationTestSupport.keyValueToKeyValueListTransformer;
import static io.axual.ksml.operation.OperationTestSupport.keyValueToKeyValueListTransformerWithStore;
import static io.axual.ksml.operation.OperationTestSupport.keyValueToValueListTransformer;
import static io.axual.ksml.operation.OperationTestSupport.keyValueToValueListTransformerWithStore;
import static io.axual.ksml.operation.OperationTestSupport.keyValueTransformer;
import static io.axual.ksml.operation.OperationTestSupport.keyValueTransformerWithStore;
import static io.axual.ksml.operation.OperationTestSupport.metadataTransformer;
import static io.axual.ksml.operation.OperationTestSupport.mockContext;
import static io.axual.ksml.operation.OperationTestSupport.operationConfig;
import static io.axual.ksml.operation.OperationTestSupport.value;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class TransformOperationTest extends OperationTestBase {

    @ParameterizedTest(name = "{0}")
    @DisplayName("a transform operation on a stream returns a stream and wires the expected processor")
    @MethodSource("transformCases")
    @SuppressWarnings("unchecked")
    void transformOnStreamWiresExpectedProcessor(String name, StreamOperation operation, Consumer<KStream<Object, Object>> verification) {
        // Returns itself, so that a step can call the stream that process() returns
        final KStream<Object, Object> stream = mock(KStream.class, RETURNS_SELF);
        final var input = new KStreamWrapper(stream, key(), value());
        // As with optimization 'all', which merges repartition topics
        final var context = mockContext();
        when(context.mergesRepartitionTopics()).thenReturn(true);

        assertThat(operation.apply(input, context)).isInstanceOf(KStreamWrapper.class);
        verification.accept(stream);
    }

    @ParameterizedTest(name = "{0}")
    @DisplayName("a key operation adds no header step and no key change marker when optimization does not merge repartition topics")
    @MethodSource("keyOperationsWithoutMerge")
    @SuppressWarnings("unchecked")
    void keyOperationWithoutMergeHasNoHeaderStepOrMarker(String name, StreamOperation operation, Consumer<KStream<Object, Object>> verification) {
        final KStream<Object, Object> stream = mock(KStream.class, RETURNS_SELF);
        final var input = new KStreamWrapper(stream, key(), value());

        assertThat(operation.apply(input, mockContext())).isInstanceOf(KStreamWrapper.class);
        verification.accept(stream);
        verify(stream, never()).processValues(any(FixedKeyProcessorSupplier.class), any(Named.class), any(String[].class));
    }

    static Stream<Arguments> keyOperationsWithoutMerge() {
        return Stream.of(
                Arguments.of("transformKey without stores",
                        new TransformKeyOperation(operationConfig("mapKey"), keyTransformer()),
                        (Consumer<KStream<Object, Object>>) s -> verify(s).selectKey(any(KeyValueMapper.class), any(Named.class))),
                Arguments.of("transformKey with stores",
                        new TransformKeyOperation(operationConfig("mapKey"), keyTransformerWithStore("store")),
                        (Consumer<KStream<Object, Object>>) s -> {
                            verify(s).process(any(ProcessorSupplier.class), any(Named.class), any(String[].class));
                            verify(s, never()).selectKey(any(KeyValueMapper.class), any(Named.class));
                        }),
                Arguments.of("transformKeyValue without stores",
                        new TransformKeyValueOperation(operationConfig("map"), keyValueTransformer()),
                        (Consumer<KStream<Object, Object>>) s -> {
                            verify(s).map(any(KeyValueMapper.class), any(Named.class));
                            verify(s, never()).selectKey(any(KeyValueMapper.class), any(Named.class));
                        }),
                Arguments.of("transformKeyValue with stores",
                        new TransformKeyValueOperation(operationConfig("map"), keyValueTransformerWithStore("store")),
                        (Consumer<KStream<Object, Object>>) s -> {
                            verify(s).process(any(ProcessorSupplier.class), any(Named.class), any(String[].class));
                            verify(s, never()).selectKey(any(KeyValueMapper.class), any(Named.class));
                        }),
                Arguments.of("transformKeyValueToKeyValueList without stores",
                        new TransformKeyValueToKeyValueListOperation(operationConfig("flatMap"), keyValueToKeyValueListTransformer()),
                        (Consumer<KStream<Object, Object>>) s -> {
                            verify(s).flatMap(any(KeyValueMapper.class), any(Named.class));
                            verify(s, never()).selectKey(any(KeyValueMapper.class), any(Named.class));
                        }),
                Arguments.of("transformKeyValueToKeyValueList with stores",
                        new TransformKeyValueToKeyValueListOperation(operationConfig("flatMap"), keyValueToKeyValueListTransformerWithStore("store")),
                        (Consumer<KStream<Object, Object>>) s -> {
                            verify(s).process(any(ProcessorSupplier.class), any(Named.class), any(String[].class));
                            verify(s, never()).selectKey(any(KeyValueMapper.class), any(Named.class));
                        })
        );
    }

    static Stream<Arguments> transformCases() {
        return Stream.of(
                Arguments.of("transformKey without stores removes the headers, then uses selectKey",
                        new TransformKeyOperation(operationConfig("mapKey"), keyTransformer()),
                        (Consumer<KStream<Object, Object>>) s -> {
                            afterHeaderStep(s).verify(s).selectKey(any(KeyValueMapper.class), any(Named.class));
                            verify(s, never()).process(any(ProcessorSupplier.class), any(Named.class), any(String[].class));
                        }),
                Arguments.of("transformKey with stores removes the headers, processes records via a processor supplier and marks the key change",
                        new TransformKeyOperation(operationConfig("mapKey"), keyTransformerWithStore("store")),
                        (Consumer<KStream<Object, Object>>) s -> {
                            final var order = afterHeaderStep(s);
                            order.verify(s).process(any(ProcessorSupplier.class), any(Named.class), any(String[].class));
                            order.verify(s).selectKey(any(KeyValueMapper.class), any(Named.class));
                        }),
                Arguments.of("transformKeyValue without stores removes the headers, then uses map, without a key change marker",
                        new TransformKeyValueOperation(operationConfig("map"), keyValueTransformer()),
                        (Consumer<KStream<Object, Object>>) s -> {
                            afterHeaderStep(s).verify(s).map(any(KeyValueMapper.class), any(Named.class));
                            verify(s, never()).process(any(ProcessorSupplier.class), any(Named.class), any(String[].class));
                            verify(s, never()).selectKey(any(KeyValueMapper.class), any(Named.class));
                        }),
                Arguments.of("transformKeyValue with stores removes the headers, processes records via a processor supplier and marks the key change",
                        new TransformKeyValueOperation(operationConfig("map"), keyValueTransformerWithStore("store")),
                        (Consumer<KStream<Object, Object>>) s -> {
                            final var order = afterHeaderStep(s);
                            order.verify(s).process(any(ProcessorSupplier.class), any(Named.class), any(String[].class));
                            order.verify(s).selectKey(any(KeyValueMapper.class), any(Named.class));
                        }),
                Arguments.of("transformMetadata processes values via a fixed-key processor supplier",
                        new TransformMetadataOperation(operationConfig("transformMetadata"), metadataTransformer()),
                        (Consumer<KStream<Object, Object>>) s -> verify(s).processValues(any(FixedKeyProcessorSupplier.class), any(Named.class), any(String[].class))),
                Arguments.of("transformKeyValueToKeyValueList without stores removes the headers, then uses flatMap, without a key change marker",
                        new TransformKeyValueToKeyValueListOperation(operationConfig("flatMap"), keyValueToKeyValueListTransformer()),
                        (Consumer<KStream<Object, Object>>) s -> {
                            afterHeaderStep(s).verify(s).flatMap(any(KeyValueMapper.class), any(Named.class));
                            verify(s, never()).process(any(ProcessorSupplier.class), any(Named.class), any(String[].class));
                            verify(s, never()).selectKey(any(KeyValueMapper.class), any(Named.class));
                        }),
                Arguments.of("transformKeyValueToKeyValueList with stores removes the headers, processes records via a processor supplier and marks the key change",
                        new TransformKeyValueToKeyValueListOperation(operationConfig("flatMap"), keyValueToKeyValueListTransformerWithStore("store")),
                        (Consumer<KStream<Object, Object>>) s -> {
                            final var order = afterHeaderStep(s);
                            order.verify(s).process(any(ProcessorSupplier.class), any(Named.class), any(String[].class));
                            order.verify(s).selectKey(any(KeyValueMapper.class), any(Named.class));
                        }),
                Arguments.of("transformKeyValueToValueList without stores uses flatMapValues",
                        new TransformKeyValueToValueListOperation(operationConfig("flatMapValues"), keyValueToValueListTransformer()),
                        (Consumer<KStream<Object, Object>>) s -> verify(s).flatMapValues(any(ValueMapperWithKey.class), any(Named.class))),
                Arguments.of("transformKeyValueToValueList with stores processes values via a fixed-key processor supplier",
                        new TransformKeyValueToValueListOperation(operationConfig("flatMapValues"), keyValueToValueListTransformerWithStore("store")),
                        (Consumer<KStream<Object, Object>>) s -> verify(s).processValues(any(FixedKeyProcessorSupplier.class), any(Named.class), any(String[].class)))
        );
    }

    // The step that removes the schema id headers comes before the key change, so it stays before the repartition topic
    @SuppressWarnings("unchecked")
    private static InOrder afterHeaderStep(KStream<Object, Object> stream) {
        final var order = inOrder(stream);
        order.verify(stream).processValues(any(FixedKeyProcessorSupplier.class), any(Named.class), any(String[].class));
        return order;
    }
}
