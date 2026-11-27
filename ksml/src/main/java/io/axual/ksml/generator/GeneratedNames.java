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

import io.axual.ksml.metric.MetricTag;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.TopologyDescription;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Stream;
import java.util.SortedSet;
import java.util.TreeSet;

/**
 * The store and internal topic names that KSML generated for operations without {@code name:} (design D4). They
 * survive most changes to the definition, but not all, so KSML logs them at startup for users to see and pin.
 */
@Slf4j
public final class GeneratedNames {
    // The tag key of the steps of a pipeline (PipelineDefinitionParser)
    private static final String STEP_TAG = "step";

    /**
     * The stores and internal topics of one operation, with the pipeline and step it is in.
     *
     * @param pipeline for example {@code pipeline "orders"}, or {@code pipeline "orders" (branch2)}
     * @param step     for example {@code step2}, or null when the operation is not a step
     * @param type     the operation type, for example {@code count}
     * @param stores   the names of the stores
     * @param topics   the full names of the internal topics, with the application id
     */
    public record Operation(String pipeline, String step, String type, SortedSet<String> stores, SortedSet<String> topics) {
        /**
         * The longest internal topic of the operation, without the prefix of an Axual topic pattern: one of its topics,
         * or the changelog topic of one of its stores.
         */
        public String longestTopic(String applicationId) {
            // Counts every store as logged, so a store without a changelog is checked as if it had one
            return Stream.concat(topics.stream(), stores.stream().map(store -> applicationId + "-" + store + "-changelog"))
                    .max(Comparator.comparingInt(String::length).thenComparing(Comparator.naturalOrder()))
                    .orElse(null);
        }
    }

    private GeneratedNames() {
    }

    /**
     * Finds the stores and internal topics of the built topology that Kafka Streams named after a generated operation
     * name. Operations without any are left out, for example a count whose store has a name.
     */
    public static List<Operation> of(Topology topology, String applicationId, Collection<? extends TopologyResources> definitions) {
        final var operations = new LinkedHashMap<String, Operation>();
        // Each name that stores and topics can be named after, mapped to its operation
        final var owners = new HashMap<String, String>();
        for (final var definition : definitions) {
            for (final var operation : definition.generatedOperations()) {
                operations.put(operation.name(), new Operation(TopologyResources.pipelineOf(operation.tags()), stepOf(operation),
                        operation.type(), new TreeSet<>(), new TreeSet<>()));
                owners.put(operation.name(), operation.name());
            }
            owners.putAll(definition.derivedStoreNames());
        }
        if (operations.isEmpty()) return List.of();

        final var description = topology.describe();
        for (final var subtopology : description.subtopologies()) {
            for (final var node : subtopology.nodes()) {
                if (node instanceof TopologyDescription.Processor processor) {
                    processor.stores().forEach(store -> add(operations, owners, store, Operation::stores, store));
                }
                if (node instanceof TopologyDescription.Source source && source.topicSet() != null) {
                    source.topicSet().forEach(topic -> add(operations, owners, topic, Operation::topics, applicationId + "-" + topic));
                }
                if (node instanceof TopologyDescription.Sink sink && sink.topic() != null) {
                    add(operations, owners, sink.topic(), Operation::topics, applicationId + "-" + sink.topic());
                }
            }
        }
        for (final var globalStore : description.globalStores()) {
            globalStore.processor().stores().forEach(store -> add(operations, owners, store, Operation::stores, store));
        }
        return operations.values().stream().filter(op -> !op.stores().isEmpty() || !op.topics().isEmpty()).toList();
    }

    /** Logs the generated names at INFO, one line per operation. Logs nothing when there are none. */
    public static void log(List<Operation> operations, String applicationId) {
        if (operations.isEmpty()) return;
        final var message = new StringBuilder("Generated store and topic names (set name: on the step, or store.name, to keep them when the definition changes;")
                .append(" the changelog topic of a store is ").append(applicationId).append("-<store>-changelog):");
        for (final var operation : operations) {
            message.append("\n  ").append(operation.pipeline());
            if (operation.step() != null) message.append(", ").append(operation.step());
            message.append(" (").append(operation.type()).append("): ");
            final var parts = new ArrayList<String>();
            if (!operation.stores().isEmpty()) parts.add(listOf("store", operation.stores()));
            if (!operation.topics().isEmpty()) parts.add(listOf("topic", operation.topics()));
            message.append(String.join("; ", parts));
        }
        log.info("{}", message);
    }

    // Kafka Streams names stores and topics after the operation, or after a store, with a suffix that starts with "-"
    // (for example "-repartition" or "-subscription-store"). The longest matching name wins, so "x_this-..." belongs
    // to the store "x_this" and not to the operation "x".
    private static void add(Map<String, Operation> operations, Map<String, String> owners, String name,
                            Function<Operation, SortedSet<String>> kind, String shownName) {
        String match = null;
        for (final var candidate : owners.keySet()) {
            if ((name.equals(candidate) || name.startsWith(candidate + "-")) && (match == null || candidate.length() > match.length())) {
                match = candidate;
            }
        }
        if (match != null) kind.apply(operations.get(owners.get(match))).add(shownName);
    }

    private static String stepOf(TopologyResources.GeneratedOperation operation) {
        String step = null;
        for (final MetricTag tag : operation.tags()) {
            if (tag.key().equals(STEP_TAG)) step = tag.value();
        }
        return step;
    }

    private static String listOf(String kind, SortedSet<String> names) {
        return kind + (names.size() == 1 ? " " : "s ") + String.join(", ", names);
    }
}
