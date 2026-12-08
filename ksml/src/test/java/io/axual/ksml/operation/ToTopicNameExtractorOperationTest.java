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
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.processor.TopicNameExtractor;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static io.axual.ksml.operation.OperationTestSupport.key;
import static io.axual.ksml.operation.OperationTestSupport.mockContext;
import static io.axual.ksml.operation.OperationTestSupport.operationConfig;
import static io.axual.ksml.operation.OperationTestSupport.topicNameExtractor;
import static io.axual.ksml.operation.OperationTestSupport.value;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ToTopicNameExtractorOperationTest extends OperationTestBase {

    @Test
    @DisplayName("toTopicNameExtractor is a terminal operation that removes schema id headers, writes to the extracted topic and returns null")
    @SuppressWarnings("unchecked")
    void applyIsTerminalAndReturnsNull() {
        final KStream<Object, Object> stream = mock(KStream.class);
        final KStream<Object, Object> output = mock(KStream.class);
        when(stream.processValues(any(), any(Named.class))).thenReturn(output);
        final var input = new KStreamWrapper(stream, key(), value());
        final var operation = new ToTopicNameExtractorOperation(operationConfig("toExtractor"), topicNameExtractor(), null);

        assertThat(operation.apply(input, mockContext())).isNull();
        verify(output).to(any(TopicNameExtractor.class), any(Produced.class));
    }
}
