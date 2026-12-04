package io.axual.ksml.generator;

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

import io.axual.ksml.metric.MetricTags;

import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The operations with a store or an internal topic, in the order of the definition, and the names that Kafka Streams
 * names stores and topics after. The startup log of generated names and the name length check use it to find the
 * operation of a store or topic in the built topology.
 */
public final class StoreOperationIndex {
    /**
     * An operation with a store or an internal topic. Kafka Streams names its stores and internal topics after it.
     *
     * @param stepName  the {@code name:} on the step that gives the operation this name: the name without the namespace
     * @param generated whether KSML generated the name, because the step has no {@code name:}
     */
    public record Operation(String name, String stepName, String type, MetricTags tags, boolean generated) {
        // The tag key of the steps of a pipeline (PipelineDefinitionParser)
        private static final String STEP_TAG = "step";

        // For example: pipeline "orders", or pipeline "orders" (branch2)
        public String pipeline() {
            return TopologyResources.pipelineOf(tags);
        }

        // For example: step2, or null when the operation is not a step
        public String step() {
            String step = null;
            for (final var tag : tags) {
                if (tag.key().equals(STEP_TAG)) step = tag.value();
            }
            return step;
        }

        // Whether the operation is in a branch, which is named by its position (branch1, branch2)
        public boolean inBranch() {
            for (final var tag : tags) {
                if (TopologyResources.isBranchTag(tag.key())) return true;
            }
            return false;
        }

        // For example: pipeline "orders", step2 (join)
        public String origin() {
            return pipeline() + (step() != null ? ", " + step() : "") + " (" + type + ")";
        }
    }

    /**
     * The operation that a store or topic is named after.
     *
     * @param generated whether KSML generated the name it is named after: the operation name for an operation without
     *                  {@code name:}, or a store name made from it, like {@code myapp_joins_join_this}. A store of an
     *                  operation with {@code name:}, or with a declared name, is not generated.
     */
    public record Owner(Operation operation, boolean generated) {
    }

    // The operations by name, in the order of the definition
    private final Map<String, Operation> operations = new LinkedHashMap<>();
    // Each name that stores and topics can be named after (operation names, and store names that are not the operation
    // name), mapped to its owner
    private final Map<String, Owner> owners = new HashMap<>();

    public void addOperation(String name, String stepName, String type, MetricTags tags, boolean generated) {
        final var operation = new Operation(name, stepName, type, tags, generated);
        operations.put(name, operation);
        owners.put(name, new Owner(operation, generated));
    }

    // A store of an operation added before. A store with the name of an operation keeps that operation as owner.
    public void addStore(String storeName, String operationName, boolean generated) {
        final var operation = operations.get(operationName);
        if (operation != null) owners.putIfAbsent(storeName, new Owner(operation, generated));
    }

    public void addAll(StoreOperationIndex other) {
        operations.putAll(other.operations);
        owners.putAll(other.owners);
    }

    // The operations of all definitions in one index
    public static StoreOperationIndex of(Collection<? extends TopologyResources> definitions) {
        final var result = new StoreOperationIndex();
        definitions.forEach(definition -> result.addAll(definition.storeOperationIndex()));
        return result;
    }

    public List<Operation> operations() {
        return List.copyOf(operations.values());
    }

    // Names have a "-" suffix after an operation or store (e.g. "-repartition"). The longest match wins, so
    // "x_this-..." belongs to the store "x_this", not to the operation "x". Null when nothing matches.
    public Owner ownerOf(String name) {
        for (var end = name.length(); end >= 0; end = name.lastIndexOf('-', end - 1)) {
            final var owner = owners.get(name.substring(0, end));
            if (owner != null) return owner;
        }
        return null;
    }
}
