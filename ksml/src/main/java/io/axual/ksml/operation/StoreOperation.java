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


import io.axual.ksml.definition.KeyValueStateStoreDefinition;
import io.axual.ksml.definition.SessionStateStoreDefinition;
import io.axual.ksml.definition.StateStoreDefinition;
import io.axual.ksml.definition.WindowStateStoreDefinition;
import io.axual.ksml.generator.StreamDataType;
import io.axual.ksml.generator.TopologyBuildContext;
import lombok.Getter;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.state.SessionStore;
import org.apache.kafka.streams.state.WindowStore;

import java.time.Duration;

@Getter
public class StoreOperation extends BaseOperation {
    private final StateStoreDefinition store;
    private boolean nextStepReadsTable;

    public StoreOperation(StoreOperationConfig config) {
        super(config);
        this.store = config.store;
    }

    // The declared store with the operation's types, or a generated one when the step declares none.
    // For operations that always have a store in Kafka Streams, so that Kafka Streams doesn't generate its name.
    protected KeyValueStateStoreDefinition keyValueStoreOrGenerated(TopologyBuildContext context, StreamDataType keyType, StreamDataType valueType) {
        final var result = validateKeyValueStore(store, keyType, valueType);
        return result != null ? result : context.generatedKeyValueStore(name, keyType.userType(), valueType.userType());
    }

    // Whether the next step of the pipeline reads the result table, see OperationChain
    public void nextStepReadsTable(boolean reads) {
        this.nextStepReadsTable = reads;
    }

    // For toTable and foreign-key joins: Kafka Streams builds their store only when a later step reads the table, and a
    // store changes the output of a filter on the table. So without a declared store they get a generated one only when
    // the next step reads the table: Kafka Streams would then build one anyway, with a name that moves when a pipeline
    // is added. Null otherwise, and a store that Kafka Streams still builds fails in TopologyGenerator.
    protected KeyValueStateStoreDefinition keyValueStoreOrGeneratedWhenRead(TopologyBuildContext context, StreamDataType keyType, StreamDataType valueType) {
        final var result = validateKeyValueStore(store, keyType, valueType);
        if (result != null || !nextStepReadsTable) return result;
        return context.generatedKeyValueStore(name, keyType.userType(), valueType.userType());
    }

    protected WindowStateStoreDefinition windowStoreOrGenerated(TopologyBuildContext context, StreamDataType keyType, StreamDataType valueType, Duration windowSize, Duration retention) {
        final var result = validateWindowStore(store, keyType, valueType);
        return result != null ? result : context.generatedWindowStore(name, keyType.userType(), valueType.userType(), windowSize, retention);
    }

    protected SessionStateStoreDefinition sessionStoreOrGenerated(TopologyBuildContext context, StreamDataType keyType, StreamDataType valueType, Duration retention) {
        final var result = validateSessionStore(store, keyType, valueType);
        return result != null ? result : context.generatedSessionStore(name, keyType.userType(), valueType.userType(), retention);
    }

    // A store without retention or window size gets those of the windows, so it can be declared with only a name.
    // It stays registered as declared, because each operation that uses a shared store registers it again.
    protected <V> Materialized<Object, V, WindowStore<Bytes, byte[]>> materializedOf(TopologyBuildContext context, WindowStateStoreDefinition store, Duration windowSize, Duration retention) {
        return store != null ? context.materialize(store, store.withDefaults(retention, windowSize)) : null;
    }

    protected <V> Materialized<Object, V, SessionStore<Bytes, byte[]>> materializedOf(TopologyBuildContext context, SessionStateStoreDefinition store, Duration retention) {
        return store != null ? context.materialize(store, store.withDefaults(retention)) : null;
    }

    @Override
    public String toString() {
        return super.toString() + (store != null && store.name() != null ? " [storeName=\"" + store.name() + "\"]" : "");
    }
}
