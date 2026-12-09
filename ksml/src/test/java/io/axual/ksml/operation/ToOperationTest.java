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

import io.axual.ksml.definition.StreamDefinition;
import io.axual.ksml.execution.ExecutionContext;
import io.axual.ksml.stream.KStreamWrapper;
import io.axual.ksml.type.UserType;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Named;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static io.axual.ksml.operation.OperationTestSupport.key;
import static io.axual.ksml.operation.OperationTestSupport.mockContext;
import static io.axual.ksml.operation.OperationTestSupport.operationConfig;
import static io.axual.ksml.operation.OperationTestSupport.topicNameExtractor;
import static io.axual.ksml.operation.OperationTestSupport.value;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ToOperationTest extends OperationTestBase {

    @AfterEach
    void removeTheTopicNameResolver() {
        ExecutionContext.INSTANCE.topicNameResolver(null);
    }

    @SuppressWarnings("unchecked")
    private static KStreamWrapper input() {
        final KStream<Object, Object> stream = mock(KStream.class);
        final KStream<Object, Object> processed = mock(KStream.class);
        when(stream.processValues(any(), any(Named.class))).thenReturn(processed);
        return new KStreamWrapper(stream, key(), value());
    }

    @Test
    @DisplayName("to checks the key and the value type against the topic name on the cluster")
    void checksTheWriteWithTheResolvedTopicName() {
        ExecutionContext.INSTANCE.topicNameResolver(topic -> "tenant-" + topic);
        final var context = mockContext();
        final var notation = ExecutionContext.INSTANCE.notationLibrary().get(UserType.DEFAULT_NOTATION);
        final var target = new StreamDefinition("orders", UserType.UNKNOWN, UserType.UNKNOWN, null, null, null);

        new ToOperation(operationConfig("to"), target, null).apply(input(), context);

        verify(notation).checkWrite(any(), eq(true), eq("tenant-orders"));
        verify(notation).checkWrite(any(), eq(false), eq("tenant-orders"));
    }

    @Test
    @DisplayName("toTopicNameExtractor checks the types without a topic, because the topic is known only per record")
    void checksTheWriteWithoutATopicForAnExtractor() {
        final var context = mockContext();
        final var notation = ExecutionContext.INSTANCE.notationLibrary().get(UserType.DEFAULT_NOTATION);

        new ToTopicNameExtractorOperation(operationConfig("toExtractor"), topicNameExtractor(), null).apply(input(), context);

        verify(notation).checkWrite(any(), eq(true), isNull());
        verify(notation, never()).checkWrite(any(), anyBoolean(), anyString());
    }
}
