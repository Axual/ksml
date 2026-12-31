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

import io.axual.ksml.data.object.DataString;
import io.axual.ksml.data.type.StructType;
import io.axual.ksml.data.type.WindowedType;
import io.axual.ksml.definition.FunctionDefinition;
import io.axual.ksml.exception.TopologyException;
import io.axual.ksml.stream.KStreamWrapper;
import io.axual.ksml.stream.KTableWrapper;
import io.axual.ksml.type.UserType;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.KeyValueMapper;
import org.apache.kafka.streams.kstream.Named;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.util.List;

import static io.axual.ksml.operation.OperationTestSupport.genericFunction;
import static io.axual.ksml.operation.OperationTestSupport.key;
import static io.axual.ksml.operation.OperationTestSupport.keyValueMapper;
import static io.axual.ksml.operation.OperationTestSupport.mockContext;
import static io.axual.ksml.operation.OperationTestSupport.operationConfig;
import static io.axual.ksml.operation.OperationTestSupport.value;
import static io.axual.ksml.operation.OperationTestSupport.windowedKey;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ToStreamOperationTest extends OperationTestBase {

    @Test
    @DisplayName("toStream with a key-value mapper converts a table to a KStream and selects the key with the mapper")
    @SuppressWarnings("unchecked")
    void applyWithMapperReturnsStream() {
        final KTable<Object, Object> table = mock(KTable.class);
        final KStream<Object, Object> stream = mock(KStream.class);
        final KStream<Object, Object> rekeyed = mock(KStream.class);
        when(table.toStream(any(Named.class))).thenReturn(stream);
        when(stream.selectKey(any(KeyValueMapper.class))).thenReturn(rekeyed);
        final var input = new KTableWrapper(table, key(), value());
        final var operation = new ToStreamOperation(operationConfig("toStream"), keyValueMapper());

        final var result = operation.apply(input, mockContext());
        assertThat(result).isInstanceOf(KStreamWrapper.class);
        assertThat(((KStreamWrapper) result).stream).isSameAs(rekeyed);
        verify(table).toStream(any(Named.class));
    }

    @Test
    @DisplayName("toStream without a mapper converts a table to a KStream keeping the original keys")
    @SuppressWarnings("unchecked")
    void applyWithoutMapperReturnsStream() {
        final KTable<Object, Object> table = mock(KTable.class);
        final KStream<Object, Object> stream = mock(KStream.class);
        when(table.toStream(any(Named.class))).thenReturn(stream);
        final var input = new KTableWrapper(table, key(), value());
        final var operation = new ToStreamOperation(operationConfig("toStream"), null);

        assertThat(operation.apply(input, mockContext())).isInstanceOf(KStreamWrapper.class);
        verify(table).toStream(any(Named.class));
    }

    @Test
    @DisplayName("toStream with a mapper on a windowed table gives the mapper the window key as a struct")
    @SuppressWarnings("unchecked")
    void applyWithMapperOnWindowedTableTypesTheKeyAsStruct() {
        final KTable<Object, Object> table = mock(KTable.class);
        final KStream<Object, Object> stream = mock(KStream.class);
        when(table.toStream(any(Named.class))).thenReturn(stream);
        when(stream.selectKey(any(KeyValueMapper.class))).thenReturn(mock(KStream.class));
        final var context = mockContext();

        final var mapper = keyValueMapper().withResultType(new UserType(DataString.DATATYPE));
        new ToStreamOperation(operationConfig("toStream"), mapper)
                .apply(new KTableWrapper(table, windowedKey(), value()), context);

        final var function = ArgumentCaptor.forClass(FunctionDefinition.class);
        verify(context).createUserFunction(function.capture());
        assertThat(function.getValue().parameters()[0].type())
                .isInstanceOf(StructType.class)
                .isEqualTo(windowedKey().flatten().userType().dataType());
    }

    @Test
    @DisplayName("toStream without a mapper on a windowed table keeps the windowed key type")
    @SuppressWarnings("unchecked")
    void applyWithoutMapperOnWindowedTableKeepsWindowedKey() {
        final KTable<Object, Object> table = mock(KTable.class);
        when(table.toStream(any(Named.class))).thenReturn(mock(KStream.class));

        final var result = new ToStreamOperation(operationConfig("toStream"), null)
                .apply(new KTableWrapper(table, windowedKey(), value()), mockContext());

        assertThat(((KStreamWrapper) result).keyType().userType().dataType()).isInstanceOf(WindowedType.class);
    }

    @Test
    @DisplayName("toStream rejects a mapper with state stores when the topology is built, and names the way out")
    @SuppressWarnings("unchecked")
    void applyWithStoresInMapperThrows() {
        final var mapper = genericFunction(new UserType(DataString.DATATYPE), List.of("seen"));
        final var operation = new ToStreamOperation(operationConfig("toStream"), mapper);
        final var input = new KTableWrapper(mock(KTable.class), key(), value());
        final var context = mockContext();

        assertThatThrownBy(() -> operation.apply(input, context))
                .isInstanceOf(TopologyException.class)
                .hasMessageContaining("The mapper of toStream step 'toStream' can not use state stores, but it uses seen. "
                        + "Use toStream without a mapper, followed by mapKey with the stores");
    }
}
