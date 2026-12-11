package io.axual.ksml.operation;

/*-
 * ========================LICENSE_START=================================
 * KSML
 * %%
 * Copyright (C) 2021 - 2023 Axual B.V.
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


import io.axual.ksml.definition.FunctionDefinition;
import io.axual.ksml.generator.TopologyBuildContext;
import io.axual.ksml.stream.KGroupedStreamWrapper;
import io.axual.ksml.stream.KGroupedTableWrapper;
import io.axual.ksml.stream.KTableWrapper;
import io.axual.ksml.stream.SessionWindowedKStreamWrapper;
import io.axual.ksml.stream.StreamWrapper;
import io.axual.ksml.stream.TimeWindowedKStreamWrapper;
import io.axual.ksml.user.UserReducer;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Windowed;

public class ReduceOperation extends StoreOperation {
    private static final String ADDER_NAME = "Adder";
    private static final String REDUCER_NAME = "Reducer";
    private static final String SUBTRACTOR_NAME = "Subtractor";
    private final FunctionDefinition reducer;
    private final FunctionDefinition adder;
    private final FunctionDefinition subtractor;

    public ReduceOperation(StoreOperationConfig config, FunctionDefinition reducer) {
        super(config);
        this.reducer = reducer;
        this.adder = null;
        this.subtractor = null;
    }

    public ReduceOperation(StoreOperationConfig config, FunctionDefinition adder, FunctionDefinition subtractor) {
        super(config);
        this.reducer = null;
        this.adder = adder;
        this.subtractor = subtractor;
    }

    @Override
    public StreamWrapper apply(KGroupedStreamWrapper input, TopologyBuildContext context) {
        checkNotNull(reducer, REDUCER_NAME.toLowerCase());
        final var k = input.keyType();
        final var v = input.valueType();
        final var red = userFunctionOf(context, REDUCER_NAME, reducer, v, equalTo(v), equalTo(v));
        final var userRed = new UserReducer(red, tags);
        final var kvStore = validateKeyValueStore(store(), k, v);
        final var mat = materializedOf(context, kvStore);
        final var named = namedOf();
        final KTable<Object, Object> output;
        if (named != null && mat != null) {
            output = input.groupedStream.reduce(userRed, named, mat);
        } else {
            output = mat != null
                    ? input.groupedStream.reduce(userRed, mat)
                    : input.groupedStream.reduce(userRed);
        }
        return new KTableWrapper(output, k, v);
    }

    @Override
    public StreamWrapper apply(KGroupedTableWrapper input, TopologyBuildContext context) {
        /*    Kafka Streams method signature:
         *    KTable<K, V> reduce(
         *          final Reducer<V> adder,
         *          final Reducer<V> subtractor,
         *          final Named named,
         *          final Materialized<K, V, KeyValueStore<Bytes, byte[]>> materialized)
         */

        if (adder == null || subtractor == null)
            throw topologyError("After groupBy on a table, reduce needs an adder and a subtractor instead of a reducer");
        final var k = input.keyType();
        final var v = input.valueType();
        final var add = userFunctionOf(context, ADDER_NAME, adder, v, equalTo(v), equalTo(v));
        final var userAdd = new UserReducer(add, tags);
        final var sub = userFunctionOf(context, SUBTRACTOR_NAME, subtractor, v, equalTo(v), equalTo(v));
        final var userSub = new UserReducer(sub, tags);
        final var kvStore = validateKeyValueStore(store(), k, v);
        final var mat = materializedOf(context, kvStore);
        final var named = namedOf();
        final KTable<Object, Object> output;
        if (named != null && mat != null) {
            output = input.groupedTable.reduce(userAdd, userSub, named, mat);
        } else {
            output = mat != null
                    ? input.groupedTable.reduce(userAdd, userSub, mat)
                    : input.groupedTable.reduce(userAdd, userSub);
        }
        return new KTableWrapper(output, k, v);
    }

    @Override
    public StreamWrapper apply(SessionWindowedKStreamWrapper input, TopologyBuildContext context) {
        /*    Kafka Streams method signature:
         *    KTable<Windowed<K>, V> reduce(
         *          final Reducer<V> reducer,
         *          final Named named,
         *          final Materialized<K, V, KeyValueStore<Bytes, byte[]>> materialized)
         */

        checkNotNull(reducer, REDUCER_NAME.toLowerCase());
        final var k = input.keyType();
        final var v = input.valueType();
        final var red = userFunctionOf(context, REDUCER_NAME, reducer, v, equalTo(v), equalTo(v));
        final var userRed = new UserReducer(red, tags);
        final var sessionStore = validateSessionStore(store(), k, v);
        final var mat = materializedOf(context, sessionStore);
        final var named = namedOf();
        final KTable<Windowed<Object>, Object> output;
        if (named != null) {
            output = mat != null
                    ? input.sessionWindowedKStream.reduce(userRed, named, mat)
                    : input.sessionWindowedKStream.reduce(userRed, named);
        } else {
            output = mat != null
                    ? input.sessionWindowedKStream.reduce(userRed, mat)
                    : input.sessionWindowedKStream.reduce(userRed);
        }
        return new KTableWrapper((KTable) output, windowed(k), v);
    }

    @Override
    public StreamWrapper apply(TimeWindowedKStreamWrapper input, TopologyBuildContext context) {
        /*    Kafka Streams method signature:
         *    KTable<Windowed<K>, V> reduce(
         *          final Reducer<V> reducer,
         *          final Named named,
         *          final Materialized<K, V, KeyValueStore<Bytes, byte[]>> materialized)
         */

        checkNotNull(reducer, REDUCER_NAME.toLowerCase());
        final var k = input.keyType();
        final var v = input.valueType();
        final var red = userFunctionOf(context, REDUCER_NAME, reducer, v, equalTo(v), equalTo(v));
        final var userRed = new UserReducer(red, tags);
        final var windowStore = validateWindowStore(store(), k, v);
        final var mat = materializedOf(context, windowStore);
        final var named = namedOf();
        final KTable<Windowed<Object>, Object> output;
        if (named != null) {
            output = mat != null
                    ? input.timeWindowedKStream.reduce(userRed, named, mat)
                    : input.timeWindowedKStream.reduce(userRed, named);
        } else {
            output = mat != null
                    ? input.timeWindowedKStream.reduce(userRed, mat)
                    : input.timeWindowedKStream.reduce(userRed);
        }
        return new KTableWrapper((KTable) output, windowed(k), v);
    }
}
