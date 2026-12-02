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

import io.axual.ksml.exception.TopologyException;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.streams.TopologyDescription;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Set;
import java.util.SortedSet;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Consumer;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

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
    // The stores that Kafka Streams adds to a toTable or a foreign-key join without a store, when a later step reads the
    // table. KSML leaves them to Kafka Streams, because a store changes the output of a filter on the table
    private static final Pattern UNNAMED_TABLE_STORE = Pattern.compile("(KSTREAM-TOTABLE|KTABLE-FK-JOIN-OUTPUT)-STATE-STORE-\\d{10}");

    /**
     * The stores and internal topics of one operation, with the pipeline and step it is in.
     *
     * @param name     the generated operation name, for example {@code myapp_count_clicks_count_2}
     * @param stepName the {@code name:} on the step that keeps this name, for example {@code count_clicks_count_2}
     * @param pipeline for example {@code pipeline "orders"}, or {@code pipeline "orders" (branch2)}
     * @param step     for example {@code step2}, or null when the operation is not a step
     * @param type     the operation type, for example {@code count}
     * @param inBranch whether the operation is in a branch, so the name has the position of the branch
     * @param stores   the names of the stores
     * @param topics   the full names of the internal topics, with the application id
     */
    public record Operation(String name, String stepName, String pipeline, String step, String type, boolean inBranch, SortedSet<String> stores, SortedSet<String> topics) {
        // An earlier operation of the same type in the pipeline gave the name a number (_2, _3), so the name follows
        // the order of these operations, not the step
        boolean numbered() {
            return Pattern.matches(".*_" + Pattern.quote(type) + "_\\d+", name);
        }

        // The name without the number, the same for all operations of this type in the pipeline
        private String basename() {
            return numbered() ? name.substring(0, name.lastIndexOf('_')) : name;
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
                operations.put(operation.name(), new Operation(operation.name(), operation.stepName(), operation.pipeline(), operation.step(), operation.type(), operation.inBranch(), new TreeSet<>(), new TreeSet<>()));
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
     * Logs the generated names at INFO, one line per operation. Logs nothing when there are none.
     */
    public static void log(List<Operation> operations, String applicationId) {
        if (operations.isEmpty()) return;
        // Another name: renames the stores and topics, so they start empty: the log names the one that keeps them
        final var message = new StringBuilder("Generated store and topic names. To keep them when you change the definition, set the name: after the arrow on the step (changelog topic: ")
                .append(applicationId).append("-<store>-changelog):");
        operations.forEach(operation -> message.append("\n  ").append(operation.line()));
        log.info("{}", message);
    }

    /**
     * Fails when an operation has a generated name that follows an order instead of the step: a name with a number
     * (_2, _3), which follows the order of the operations of the same type without name:, or a name in a branch, which
     * follows the position of the branch. Adding or removing an operation or a branch before it would move its state
     * to another step without an error.
     */
    public static void checkOrderDependent(List<Operation> operations) {
        final var numbered = operations.stream().filter(Operation::numbered).toList();
        // The earlier operations of the same type too, so the user sees which step had which name
        final var basenames = numbered.stream().map(Operation::basename).collect(Collectors.toSet());
        final var sameType = operations.stream().filter(operation -> basenames.contains(operation.basename())).toList();
        // An operation in a branch that is also numbered is listed once, with the others of its type
        final var inBranch = operations.stream().filter(operation -> operation.inBranch() && !sameType.contains(operation)).toList();
        if (sameType.isEmpty() && inBranch.isEmpty()) return;

        final var message = new StringBuilder();
        if (!sameType.isEmpty()) {
            message.append("These steps of the same type in a pipeline have no name:, so their stores and topics are named by their order."
                    + " Adding or removing one of them would move the data of the others without an error, so set name: on them."
                    + " The name: after the arrow keeps the current names. If you added or removed such a step since the last start, the names moved:"
                    + " give the other steps the name: they had at the last start instead (see the startup log of that start), and a new step a new name:");
            sameType.forEach(operation -> message.append("\n  ").append(operation.line()));
        }
        if (!inBranch.isEmpty()) {
            if (!message.isEmpty()) message.append("\n");
            message.append("These steps in a branch have no name:, so their stores and topics are named by the position of the branch."
                    + " Adding or removing a branch before them would move their data to another branch without an error, so set name: on them."
                    + " The name: after the arrow keeps the current names. If you added or removed a branch since the last start, the names moved:"
                    + " give the steps the name: they had at the last start instead (see the startup log of that start), and the steps of a new branch a new name:");
            inBranch.forEach(operation -> message.append("\n  ").append(operation.line()));
        }
        throw new TopologyException(message.toString());
    }

    /**
     * Fails when Kafka Streams added a store to a {@code toTable} or a foreign-key join without {@code store}, because a
     * later step, such as a join or a {@code groupBy}, reads its table. The store has a name with a counter over the
     * whole topology, so it would move to another step, and lose its state, when a pipeline is added.
     *
     * @param ksmlStores the stores that KSML built, which may have such a name to keep the state of KSML 1.x
     */
    public static void checkUnnamedTableStores(TopologyDescription description, StoreOperationIndex index, Set<String> ksmlStores) {
        // A store is on each processor that reads it, but each line names the step that made it
        final var lines = new TreeMap<String, String>();
        for (final var subtopology : description.subtopologies()) {
            for (final var node : subtopology.nodes()) {
                if (!(node instanceof TopologyDescription.Processor processor)) continue;
                for (final var store : processor.stores()) {
                    if (ksmlStores.contains(store) || !UNNAMED_TABLE_STORE.matcher(store).matches()) continue;
                    // KSML names the processor of the step after the operation. Kafka Streams names the processor of
                    // a foreign-key join that makes its result table "<operation>-result"
                    final var owner = index.ownerOf(processor.name());
                    final var maker = store.startsWith("KSTREAM-TOTABLE")
                            ? owner != null && owner.operation().type().equals("toTable")
                            : processor.name().endsWith("-result");
                    if (maker || !lines.containsKey(store)) {
                        lines.put(store, (owner != null ? owner.operation().origin() : "processor " + processor.name()) + ": store " + store);
                    }
                }
            }
        }
        if (lines.isEmpty()) return;
        throw new TopologyException("These steps have no store:, but a later step reads their table, so Kafka Streams gives them"
                + " a store with a generated name that moves when a pipeline is added. Add store: {type: keyValue} to each of them."
                + " To keep the state of KSML 1.x, see the guide 'Upgrading to 2.0.0':\n  " + String.join("\n  ", lines.values()));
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
