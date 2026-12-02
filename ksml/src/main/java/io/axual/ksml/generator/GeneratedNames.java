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

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.streams.TopologyDescription;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.SortedSet;
import java.util.TreeSet;
import java.util.function.Consumer;
import java.util.regex.Pattern;

/**
 * The store and internal topic names that KSML generated for operations without {@code name:}. They
 * survive most changes to the definition, but not all, so KSML logs them at startup for users to see and pin.
 */
@Slf4j
public final class GeneratedNames {
    // The suffixes that Kafka Streams gives internal topics in a topology: repartition topics (also of stream-stream
    // joins, -left-repartition and -right-repartition) and the topics of foreign-key joins. Changelog topics are not
    // in the topology
    private static final List<String> INTERNAL_TOPIC_SUFFIXES = List.of("-repartition", "-subscription-registration-topic", "-subscription-response-topic");

    /**
     * The stores and internal topics of one operation, with the pipeline and step it is in.
     *
     * @param name     the generated operation name, for example {@code myapp_count_clicks_count_2}
     * @param stepName the {@code name:} on the step that keeps this name, for example {@code count_clicks_count_2}
     * @param pipeline for example {@code pipeline "orders"}, or {@code pipeline "orders" (branch2)}
     * @param step     for example {@code step2}, or null when the operation is not a step
     * @param type     the operation type, for example {@code count}
     * @param stores   the names of the stores
     * @param topics   the full names of the internal topics, with the application id
     */
    public record Operation(String name, String stepName, String pipeline, String step, String type, SortedSet<String> stores, SortedSet<String> topics) {
        // An earlier operation of the same type in the pipeline gave the name a number (_2, _3), so the name follows
        // the order of these operations, not the step
        boolean numbered() {
            return Pattern.matches(".*_" + Pattern.quote(type) + "_\\d+", name);
        }

        // For example: pipeline "orders", step2 (count): store myapp_orders_count -> name: orders_count
        private String line() {
            final var parts = new ArrayList<String>();
            if (!stores.isEmpty()) parts.add(listOf("store", stores));
            if (!topics.isEmpty()) parts.add(listOf("topic", topics));
            return pipeline + (step != null ? ", " + step : "") + " (" + type + "): " + String.join("; ", parts) + " -> name: " + stepName;
        }

        private static String listOf(String kind, SortedSet<String> names) {
            return kind + (names.size() == 1 ? " " : "s ") + String.join(", ", names);
        }
    }

    // A store (isStore true) or an internal topic (false) of the topology
    @FunctionalInterface
    interface StoreOrTopicAction {
        void accept(String name, boolean isStore);
    }

    private GeneratedNames() {
    }

    /**
     * Finds the stores and internal topics of the built topology that Kafka Streams named after a generated operation
     * name. Operations without any are left out, for example a count whose store has a name.
     */
    public static List<Operation> of(TopologyDescription description, String applicationId, StoreOperationIndex index) {
        final var operations = new LinkedHashMap<String, Operation>();
        for (final var operation : index.operations()) {
            if (operation.generated()) {
                operations.put(operation.name(), new Operation(operation.name(), operation.stepName(), operation.pipeline(), operation.step(), operation.type(), new TreeSet<>(), new TreeSet<>()));
            }
        }
        if (operations.isEmpty()) return List.of();

        forEachStoreAndInternalTopic(description, (name, isStore) -> {
            // Only names that KSML generated, not those of a store with a declared name or of a step with name:
            final var owner = index.ownerOf(name);
            if (owner == null || !owner.generated()) return;
            final var operation = operations.get(owner.operation().name());
            if (operation == null) return;
            if (isStore) operation.stores().add(name);
            else operation.topics().add(applicationId + "-" + name);
        });
        return operations.values().stream().filter(op -> !op.stores().isEmpty() || !op.topics().isEmpty()).toList();
    }

    /**
     * Logs the generated names at INFO, one line per operation, and the numbered ones again at WARN, because adding
     * or removing an operation of the same type before them moves their state. Logs nothing when there are none.
     */
    public static void log(List<Operation> operations, String applicationId) {
        if (operations.isEmpty()) return;
        // Another name: renames the stores and topics, so they start empty: the log names the one that keeps them
        final var message = new StringBuilder("Generated store and topic names. To keep them when you change the definition, set the name: after the arrow on the step (changelog topic: ")
                .append(applicationId).append("-<store>-changelog):");
        operations.forEach(operation -> message.append("\n  ").append(operation.line()));
        log.info("{}", message);

        final var numbered = operations.stream().filter(Operation::numbered).toList();
        if (numbered.isEmpty()) return;
        final var warning = new StringBuilder("These steps have a generated name with a number, because an earlier step of the same type in the pipeline has no name:."
                + " Adding or removing a step of that type before them moves their stores and topics, and the data with them."
                + " Set the name: after the arrow on these steps, and on the earlier steps of the same type in the list above:");
        numbered.forEach(operation -> warning.append("\n  ").append(operation.line()));
        log.warn("{}", warning);
    }

    // Calls the action with each store (true) and each internal topic (false) of the topology. The description lists
    // internal topics like user topics, without the application id, so they are told apart by their suffix
    static void forEachStoreAndInternalTopic(TopologyDescription description, StoreOrTopicAction action) {
        final Consumer<String> topicAction = topic -> {
            if (isInternalTopic(topic)) action.accept(topic, false);
        };
        for (final var subtopology : description.subtopologies()) {
            for (final var node : subtopology.nodes()) {
                if (node instanceof TopologyDescription.Processor processor) processor.stores().forEach(store -> action.accept(store, true));
                if (node instanceof TopologyDescription.Source source && source.topicSet() != null) source.topicSet().forEach(topicAction);
                if (node instanceof TopologyDescription.Sink sink && sink.topic() != null) topicAction.accept(sink.topic());
            }
        }
        for (final var globalStore : description.globalStores()) {
            globalStore.processor().stores().forEach(store -> action.accept(store, true));
        }
    }

    private static boolean isInternalTopic(String topic) {
        return INTERNAL_TOPIC_SUFFIXES.stream().anyMatch(topic::endsWith);
    }
}
