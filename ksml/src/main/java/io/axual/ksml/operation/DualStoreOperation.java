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


import io.axual.ksml.definition.StateStoreDefinition;
import io.axual.ksml.definition.WindowStateStoreDefinition;
import io.axual.ksml.generator.TopologyBuildContext;
import io.axual.ksml.store.StoreUtil;
import io.axual.ksml.stream.KStreamWrapper;
import lombok.Getter;
import org.apache.kafka.streams.kstream.JoinWindows;
import org.apache.kafka.streams.kstream.StreamJoined;

import java.util.HashMap;

public class DualStoreOperation extends BaseOperation {
    private static final String STORE_SUFFIX = "-store";

    /**
     * The kind of a stream-stream join. Kafka Streams names the join stores that it builds itself after it.
     */
    protected enum StreamJoinType {
        INNER("-this-join", "-other-join"),
        LEFT("-this-join", "-outer-other-join"),
        OUTER("-outer-this-join", "-outer-other-join");

        private final String thisStoreSuffix;
        private final String otherStoreSuffix;

        StreamJoinType(String thisStoreSuffix, String otherStoreSuffix) {
            this.thisStoreSuffix = thisStoreSuffix;
            this.otherStoreSuffix = otherStoreSuffix;
        }

        // A left or outer join has a shared store for records without a match
        boolean hasSharedStore() {
            return this != INNER;
        }
    }

    @Getter
    private final StateStoreDefinition thisStore;
    @Getter
    private final StateStoreDefinition otherStore;
    // The stores that Kafka Streams builds for a join without declared stores, known after apply
    private StateStoreDefinition generatedThisStore;
    private StateStoreDefinition generatedOtherStore;

    public DualStoreOperation(DualStoreOperationConfig config) {
        super(config);
        this.thisStore = config.thisStore;
        this.otherStore = config.otherStore;
    }

    /**
     * The this store of the join: the declared one, or the one that Kafka Streams builds when none is declared.
     */
    public StateStoreDefinition thisJoinStore() {
        return thisStore != null ? thisStore : generatedThisStore;
    }

    /**
     * The other store of the join: the declared one, or the one that Kafka Streams builds when none is declared.
     */
    public StateStoreDefinition otherJoinStore() {
        return otherStore != null ? otherStore : generatedOtherStore;
    }

    /**
     * Kafka Streams builds a join store that is not declared, with its own defaults, and names it after the declared
     * this store, or else after the operation, so that the name does not depend on the order of the operations. KSML
     * registers it with the key type and the value type of its side.
     */
    protected StreamJoined<Object, Object, Object> streamJoinedOf(TopologyBuildContext context, WindowStateStoreDefinition thisStore, WindowStateStoreDefinition otherStore, KStreamWrapper thisStream, KStreamWrapper otherStream, JoinWindows joinWindows, StreamJoinType joinType) {
        var result = StreamJoined.with(thisStream.keyType().serde(), thisStream.valueType().serde(), otherStream.valueType().serde());
        if (name != null) result = result.withName(name);
        result = streamJoinedLogging(thisStore, otherStore, joinType.hasSharedStore()) ? result.withLoggingEnabled(new HashMap<>()) : result.withLoggingDisabled();
        final var storeName = thisStore != null && thisStore.name() != null ? thisStore.name() : context.generatedStoreName(name);
        result = result.withStoreName(storeName);
        if (thisStore != null) {
            result = result.withThisStoreSupplier(StoreUtil.validatedWindowStore(thisStore, joinWindows, context.headersStoreFormat()));
        } else {
            generatedThisStore = context.generatedWindowStore(storeName + joinType.thisStoreSuffix + STORE_SUFFIX, thisStream.keyType().userType(), thisStream.valueType().userType());
        }
        if (otherStore != null) {
            result = result.withOtherStoreSupplier(StoreUtil.validatedWindowStore(otherStore, joinWindows, context.headersStoreFormat()));
        } else {
            generatedOtherStore = context.generatedWindowStore(storeName + joinType.otherStoreSuffix + STORE_SUFFIX, thisStream.keyType().userType(), otherStream.valueType().userType());
        }
        return result;
    }

    @Override
    public String toString() {
        return super.toString()
                + (thisStore != null && thisStore.name() != null ? " [thisStore=\"" + thisStore.name() + "\"]" : "")
                + (otherStore != null && otherStore.name() != null ? " [otherStore=\"" + otherStore.name() + "\"]" : "");
    }
}
