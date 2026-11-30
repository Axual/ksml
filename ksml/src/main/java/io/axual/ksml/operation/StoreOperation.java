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

    public StoreOperation(StoreOperationConfig config) {
        super(config);
        this.store = config.store;
    }

    // The declared store with the operation's types, or a generated one when the step declares none (design D1).
    // For operations that always have a store in Kafka Streams, so that Kafka Streams doesn't generate its name.
    protected KeyValueStateStoreDefinition keyValueStoreOrGenerated(TopologyBuildContext context, StreamDataType keyType, StreamDataType valueType) {
        final var result = validateKeyValueStore(store, keyType, valueType);
        return result != null ? result : context.generatedKeyValueStore(name, keyType.userType(), valueType.userType());
    }

    // Like keyValueStoreOrGenerated, but a generated store has no cache. For toTable and foreign-key joins: without a
    // store Kafka Streams sent every update at once, and a cache would hold the updates back until the next commit
    protected KeyValueStateStoreDefinition uncachedKeyValueStoreOrGenerated(TopologyBuildContext context, StreamDataType keyType, StreamDataType valueType) {
        final var result = validateKeyValueStore(store, keyType, valueType);
        return result != null ? result : context.generatedKeyValueStore(name, keyType.userType(), valueType.userType(), false);
    }

    protected WindowStateStoreDefinition windowStoreOrGenerated(TopologyBuildContext context, StreamDataType keyType, StreamDataType valueType, Duration windowSize, Duration retention) {
        final var result = validateWindowStore(store, keyType, valueType);
        return result != null ? result : context.generatedWindowStore(name, keyType.userType(), valueType.userType(), windowSize, retention);
    }

    protected SessionStateStoreDefinition sessionStoreOrGenerated(TopologyBuildContext context, StreamDataType keyType, StreamDataType valueType, Duration retention) {
        final var result = validateSessionStore(store, keyType, valueType);
        return result != null ? result : context.generatedSessionStore(name, keyType.userType(), valueType.userType(), retention);
    }

    // A window or session store without retention or window size is built with those of the windows, as a generated
    // store is, so that a store can be declared with only a name (task 5.3). It stays registered as declared, because
    // a store under stores: may be registered again by each operation that uses it.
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
