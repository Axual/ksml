package io.axual.ksml.generator;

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

import com.google.common.collect.ImmutableMap;
import io.axual.ksml.definition.FunctionDefinition;
import io.axual.ksml.definition.StateStoreDefinition;
import io.axual.ksml.exception.TopologyException;
import io.axual.ksml.util.KafkaNames;
import lombok.Getter;

import java.util.HashMap;
import java.util.Map;

public class TopologyBaseResources {
    @Getter
    private final String namespace;
    // All registered user functions
    private final Map<String, FunctionDefinition> functions = new HashMap<>();
    // All registered state stores
    private final Map<String, StateStoreDefinition> stateStores = new HashMap<>();
    // Names of the stores KSML generated for operations, by their collision key (KafkaNames.collisionKey)
    private final Map<String, String> generatedStoreNames = new HashMap<>();

    public TopologyBaseResources(String namespace) {
        this.namespace = namespace;
    }

    public void register(String name, FunctionDefinition functionDefinition) {
        if (functions.containsKey(name)) {
            throw new TopologyException("Function definition must be unique: " + name);
        }
        if (functionDefinition.name() != null && !name.equals(functionDefinition.name())) {
            throw new TopologyException("Function name inconsistently defined: " + name + " and " + functionDefinition.name());
        }
        functions.put(name, functionDefinition);
    }

    public FunctionDefinition function(String name) {
        return functions.get(name);
    }

    public Map<String, FunctionDefinition> functions() {
        return ImmutableMap.copyOf(functions);
    }

    public void register(String name, StateStoreDefinition store) {
        register(name, store, true);
    }

    public void register(String name, StateStoreDefinition store, boolean canBeDuplicate) {
        // Check if the store is properly named
        if (store.name() == null || store.name().isEmpty()) {
            throw new TopologyException("StateStore does not have a name: " + store);
        }
        // Check if the name is equal to the store name (otherwise a parsing error occurred)
        if (!store.name().equals(name)) {
            throw new TopologyException("StateStore name mistmatch: this is a parsing error: " + store);
        }
        // A generated store may only be registered again as itself, for example when it is materialized
        final var generated = generatedStoreNames.get(KafkaNames.collisionKey(name));
        if (generated != null && !(generated.equals(name) && store.equals(stateStores.get(name)))) {
            throw generatedStoreCollision(generated, name);
        }
        // State stores can only be registered once. Duplicate names are a sign of faulty KSML definitions
        if (stateStores.containsKey(store.name())) {
            if (!canBeDuplicate) {
                throw new TopologyException("StateStore is not unique: " + store.name());
            }
            if (!stateStores.get(store.name()).equals(store)) {
                throw new TopologyException("StateStore definition conflicts earlier registration: " + store);
            }
        } else {
            stateStores.put(store.name(), store);
        }
    }

    // Registers a store that KSML generated for an operation. Its name may not collide with any other store, also not
    // when they differ only in '.' and '_': a suffix would depend on the order of the pipelines, and the store would
    // lose its state when that order changes.
    public void registerGenerated(StateStoreDefinition store) {
        final var name = store.name();
        final var key = KafkaNames.collisionKey(name);
        // The same operation may ask for its store again
        if (name.equals(generatedStoreNames.get(key)) && store.equals(stateStores.get(name))) return;
        for (final var other : stateStores.keySet()) {
            if (KafkaNames.collisionKey(other).equals(key)) throw generatedStoreCollision(name, other);
        }
        stateStores.put(name, store);
        generatedStoreNames.put(key, name);
    }

    private static TopologyException generatedStoreCollision(String generated, String other) {
        final var sameName = generated.equals(other);
        return new TopologyException("State store name \"" + generated + "\" is generated for an operation, but "
                + (sameName ? "another store has the same name." : "collides with store \"" + other + "\", because Kafka treats '.' and '_' in topic names as the same.")
                + " Set a different store name, or a name: on the step.");
    }

    public StateStoreDefinition stateStore(String name) {
        return stateStores.get(name);
    }

    public Map<String, StateStoreDefinition> stateStores() {
        return ImmutableMap.copyOf(stateStores);
    }
}
