package io.axual.ksml.metric;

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

import org.apache.kafka.streams.TopologyDescription;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * The namespace, pipeline and branches of each processor node of a topology, for the labels of the per-node metrics of
 * Kafka Streams. A node gets them from the operation it belongs to:
 * <ul>
 *     <li>A node named after an operation, like {@code orders_pipelines_audit_forEach} or the node of a step with
 *     {@code name:}.</li>
 *     <li>A node that Kafka Streams adds to an operation, named after it: the nodes of a join or a repartition
 *     ({@code <operation>-this-join}, {@code <operation>-repartition-source}) and the branches of a split
 *     ({@code <operation>0}).</li>
 * </ul>
 * Other nodes, like the source of a topic, get the labels of the nodes they send records to: both when these are in
 * one pipeline, only the namespace when they are in several pipelines of one namespace, and none otherwise. They get
 * the branches only when all these nodes are in the same branch. The nodes of a table count the operations that read
 * its store, like a join, as nodes they send records to.
 */
public final class ProcessorNodeLabels {
    public static final ProcessorNodeLabels EMPTY = new ProcessorNodeLabels(Map.of(), Map.of());

    /**
     * The labels of a node.
     *
     * @param namespace the namespace of the definition
     * @param pipeline  the pipeline, or null when the node serves several pipelines
     * @param branches  the branches the node is in, outermost first, with the same keys as on the
     *                  {@code ksml_execution_time} metric: {@code branch}, then {@code branch_2} and so on
     */
    public record Labels(String namespace, String pipeline, List<MetricTag> branches) {
        public Labels {
            branches = List.copyOf(branches);
        }

        public Labels(String namespace, String pipeline) {
            this(namespace, pipeline, List.of());
        }
    }

    private final Map<String, Labels> labelsByNode;
    private final Map<String, String> operationNameByNode;

    private ProcessorNodeLabels(Map<String, Labels> labelsByNode, Map<String, String> operationNameByNode) {
        this.labelsByNode = Map.copyOf(labelsByNode);
        this.operationNameByNode = Map.copyOf(operationNameByNode);
    }

    /**
     * Finds the labels of the nodes of a topology.
     *
     * @param description the built topology
     * @param operations  the labels of each operation, by operation name
     */
    public static ProcessorNodeLabels of(TopologyDescription description, Map<String, Labels> operations) {
        return of(description, operations, Map.of());
    }

    /**
     * Finds the labels of the nodes of a topology.
     *
     * @param description    the built topology
     * @param operations     the labels of each operation, by operation name
     * @param operationTypes the type of each operation whose generated name has the pipeline in it, like {@code join}
     *                       for {@code ns_orders_join}, by operation name
     */
    public static ProcessorNodeLabels of(TopologyDescription description, Map<String, Labels> operations, Map<String, String> operationTypes) {
        final var nodes = new HashMap<String, TopologyDescription.Node>();
        description.subtopologies().forEach(subtopology -> subtopology.nodes().forEach(node -> nodes.put(node.name(), node)));

        final var result = new HashMap<String, Labels>();
        final var operationNames = new HashMap<String, String>();
        nodes.keySet().forEach(name -> {
            final var operation = operationOf(name, operations);
            if (operation == null) return;
            result.put(name, operations.get(operation));
            // The type, and the suffix that Kafka Streams adds, like join-repartition-sink for ns_orders_join-repartition-sink
            final var type = operationTypes.get(operation);
            if (type != null) operationNames.put(name, type + name.substring(operation.length()));
        });
        // Only after all operation nodes are known, since these look at the nodes downstream
        final var ofOperations = Map.copyOf(result);
        final var ofStores = storeLabels(nodes, ofOperations);
        nodes.forEach((name, node) -> {
            if (ofOperations.containsKey(name)) return;
            final var labels = common(downstreamLabels(node, ofOperations, ofStores, new HashSet<>()));
            if (labels != null) result.put(name, labels);
        });
        return new ProcessorNodeLabels(result, operationNames);
    }

    /** The labels of a node, or null when the node has none. */
    public Labels get(String node) {
        return node != null ? labelsByNode.get(node) : null;
    }

    /**
     * The operation name for the metrics of a node of an operation whose generated name has the pipeline in it, like
     * {@code join-repartition-sink} for {@code ns_orders_join-repartition-sink}, or null for other nodes.
     */
    public String operationName(String node) {
        return node != null ? operationNameByNode.get(node) : null;
    }

    // The name of the operation that a node belongs to, or null when it belongs to none
    private static String operationOf(String node, Map<String, Labels> operations) {
        if (operations.containsKey(node)) return node;
        // A branch of a split: the operation name and the index of the branch
        var end = node.length();
        while (end > 0 && Character.isDigit(node.charAt(end - 1))) end--;
        if (end < node.length() && operations.containsKey(node.substring(0, end))) return node.substring(0, end);
        // Another node of an operation: the operation name, "-" and a suffix. The longest operation name wins.
        for (end = node.lastIndexOf('-'); end > 0; end = node.lastIndexOf('-', end - 1)) {
            if (operations.containsKey(node.substring(0, end))) return node.substring(0, end);
        }
        return null;
    }

    // The labels of the operations that use each store, by store name
    private static Map<String, Set<Labels>> storeLabels(Map<String, TopologyDescription.Node> nodes, Map<String, Labels> ofOperations) {
        final var result = new HashMap<String, Set<Labels>>();
        ofOperations.forEach((name, labels) -> {
            if (nodes.get(name) instanceof TopologyDescription.Processor processor) {
                processor.stores().forEach(store -> result.computeIfAbsent(store, _ -> new HashSet<>()).add(labels));
            }
        });
        return result;
    }

    // The labels of the first nodes downstream that belong to an operation, and of the operations that use the store
    // of a node on the way, like the join that reads the store of a table, whose source has no successors
    private static Set<Labels> downstreamLabels(TopologyDescription.Node node, Map<String, Labels> ofOperations, Map<String, Set<Labels>> ofStores, Set<String> visited) {
        final var result = new HashSet<Labels>();
        if (node instanceof TopologyDescription.Processor processor) {
            processor.stores().forEach(store -> result.addAll(ofStores.getOrDefault(store, Set.of())));
        }
        for (final var successor : node.successors()) {
            if (!visited.add(successor.name())) continue;
            final var labels = ofOperations.get(successor.name());
            if (labels != null) {
                result.add(labels);
            } else {
                result.addAll(downstreamLabels(successor, ofOperations, ofStores, visited));
            }
        }
        return result;
    }

    private static Labels common(Set<Labels> labels) {
        if (labels.size() == 1) return labels.iterator().next();
        final var namespaces = labels.stream().map(Labels::namespace).collect(Collectors.toSet());
        if (namespaces.size() != 1) return null;
        // Several branches of one pipeline
        final var pipelines = labels.stream().map(Labels::pipeline).collect(Collectors.toSet());
        return new Labels(namespaces.iterator().next(), pipelines.size() == 1 ? pipelines.iterator().next() : null);
    }
}
