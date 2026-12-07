package io.axual.ksml.metric;

/*-
 * ========================LICENSE_START=================================
 * KSML
 * %%
 * Copyright (C) 2021 - 2025 Axual B.V.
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
import org.apache.kafka.common.metrics.KafkaMetric;
import org.apache.kafka.streams.TopologyDescription;
import org.jetbrains.annotations.NotNull;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Translates Kafka Streams metrics into enriched KSML metrics by appending contextual tags
 * such as namespace, pipeline, and operation name. This allows latency metrics to be mapped back to
 * specific KSML processing elements.
 */
@Slf4j
public final class KsmlTagEnricher {
    public static final String STREAM_PROCESSOR_GROUP = "stream-processor-node-metrics";
    private static final Set<String> INTERESTING_GROUPS = Set.of(STREAM_PROCESSOR_GROUP);
    private static final String NODE_LATENCY_PREFIX = "record-e2e-latency-";

    // Pattern to parse task-id format: "subtopology_partition"
    private static final Pattern TASK_ID_PATTERN = Pattern.compile("^(\\d+)_(\\d+)$");

    // Regex Explanation:
    // Matches node names formatted as: <namespace>_pipelines_<pipeline>[_via_step<step>]_operation
    //
    // Examples:
    //   - "my_ns_pipelines_flow1_via_step2_transform"
    //     → namespace=my_ns, pipeline=flow1, step=2, operation=transform
    //
    //   - "my_ns_pipelines_flow2_sink"
    //     → namespace=my_ns, pipeline=flow2, step=null, operation=sink
    static final Pattern NODE_PATTERN = Pattern.compile(
            "^(?<ns>(?:(?!_pipelines_).)+)_pipelines_"                     // namespace (possessive with negative lookahead)
                    + "(?<pipeline>(?:(?!(?:_via_step\\d|(?:_[^_]+$))).)+)"  // pipeline (possessive, stops before *via*step or final _op)
                    + "(?:_via_step(?<step>\\d+))?"                        // optional step
                    + "_(?<op>[^_]+)$"                                     // operation (no underscores)
    );

    private final Map<String, OperationMeta> nodeToOperation;

    KsmlTagEnricher(Map<String, OperationMeta> node2OperationMap) {
        this.nodeToOperation = Map.copyOf(node2OperationMap);
    }

    record OperationMeta(String namespace, String pipeline, String operation, String step, List<MetricTag> branches) {
    }

    // The operation and the step that a generated node name contains
    private record NodeName(String operation, String step) {
    }

    /**
     * Creates the enricher for a topology. Namespace, pipeline and branches come from {@code labels}, like on the
     * per-node metrics of Kafka Streams. Operation and step come from the node name.
     */
    public static KsmlTagEnricher from(TopologyDescription desc, ProcessorNodeLabels labels) {
        if (desc == null) {
            throw new IllegalArgumentException("TopologyDescription cannot be null");
        }

        Map<String, OperationMeta> node2Operation = new HashMap<>();

        for (TopologyDescription.Subtopology st : desc.subtopologies()) {
            processSubtopology(st, labels, node2Operation);
        }

        return new KsmlTagEnricher(node2Operation);
    }

    private static void processSubtopology(TopologyDescription.Subtopology subtopology,
                                           ProcessorNodeLabels labels,
                                           Map<String, OperationMeta> node2Operation) {
        for (TopologyDescription.Node node : subtopology.nodes()) {
            processNode(node, labels, node2Operation);
        }
    }

    private static void processNode(TopologyDescription.Node node,
                                    ProcessorNodeLabels labels,
                                    Map<String, OperationMeta> node2Operation) {
        String nodeName = node.name();

        if (!isValidNodeName(nodeName)) {
            log.warn("Skipping invalid node name: {}", nodeName);
            return;
        }

        extractAndStoreOperationMeta(nodeName, labels.get(nodeName), labels.operationName(nodeName), node2Operation);
    }

    private static boolean isValidNodeName(String nodeName) {
        return nodeName != null && nodeName.length() <= 500;
    }

    private static void extractAndStoreOperationMeta(String nodeName,
                                                     ProcessorNodeLabels.Labels labels,
                                                     String operationName,
                                                     Map<String, OperationMeta> node2Operation) {
        // Like the per-node metrics of Kafka Streams, a node without labels, like a source that several namespaces
        // read, gets no metrics. The namespace and pipeline never come from the node name.
        if (labels == null) {
            return;
        }
        try {
            final var parsed = parseNodeName(nodeName);
            // A node of an operation with a store and a generated name, like ns_orders_join-repartition-sink, gets the
            // type of the operation (join-repartition-sink). Another node that the regex does not match, like a step with
            // name: or a topic source, is named after itself, without the namespace.
            final var operation = parsed.map(NodeName::operation)
                    .orElseGet(() -> operationName != null ? operationName : withoutNamespace(nodeName, labels.namespace()));
            final var step = parsed.map(NodeName::step).orElse(null);
            node2Operation.put(nodeName, new OperationMeta(labels.namespace(), labels.pipeline(), operation, step, labels.branches()));
        } catch (Exception e) {
            log.warn("Failed to process node name: {}", nodeName, e);
        }
    }

    private static String withoutNamespace(String nodeName, String namespace) {
        return nodeName.startsWith(namespace + "_") ? nodeName.substring(namespace.length() + 1) : nodeName;
    }

    private static Optional<NodeName> parseNodeName(String nodeName) {
        Matcher m = NODE_PATTERN.matcher(nodeName);

        if (!m.matches()) {
            return Optional.empty();
        }

        String namespace = m.group("ns");
        String pipeline = m.group("pipeline");
        String operation = m.group("op");
        String step = m.group("step");

        if (namespace == null || pipeline == null || operation == null) {
            log.debug("Incomplete pattern match for node: {}", nodeName);
            return Optional.empty();
        }

        return Optional.of(new NodeName(operation, step));
    }

    /**
     * Checks whether the given Kafka metric should be processed by this enricher.
     * Only latency metrics for stream processor nodes are considered interesting.
     */
    public boolean isInteresting(@NotNull KafkaMetric km) {
        var metricName = km.metricName();
        var group = metricName.group();
        if (group == null || !INTERESTING_GROUPS.contains(group)) return false;
        return isNodeLatency(metricName.name());
    }

    // 10-20 × faster than allocating a Matcher for every metric change with a regex like:
    // Pattern.compile("record-e2e-latency-(avg|max|min)")
    private static boolean isNodeLatency(String name) {
        return LatencyStat.of(name).isPresent();
    }

    private enum LatencyStat { AVG, MIN, MAX;
        static Optional<LatencyStat> of(String metricName) {
            if (!metricName.startsWith(NODE_LATENCY_PREFIX)) return Optional.empty();
            return switch (metricName.substring(NODE_LATENCY_PREFIX.length())) {
                case "avg" -> Optional.of(AVG);
                case "min" -> Optional.of(MIN);
                case "max" -> Optional.of(MAX);
                default    -> Optional.empty();
            };
        }
    }

    /**
     * Parses task-id tag and extracts subtopology and partition information.
     * Task-id format is "subtopology_partition" (e.g., "3_17")
     *
     * @param taskId the task-id string
     * @return an Optional containing parsed values, or empty if parsing fails
     */
    static Optional<TaskIdComponents> parseTaskId(String taskId) {
        if (taskId == null) {
            return Optional.empty();
        }

        Matcher matcher = TASK_ID_PATTERN.matcher(taskId);
        if (!matcher.matches()) {
            log.debug("Task-id does not match expected format: {}", taskId);
            return Optional.empty();
        }

        try {
            String subtopology = matcher.group(1);
            String partition = matcher.group(2);
            return Optional.of(new TaskIdComponents(subtopology, partition));
        } catch (Exception e) {
            log.debug("Failed to parse task-id: {}", taskId, e);
            return Optional.empty();
        }
    }

    private record TaskIdComponents(String subtopology, String partition) {}

    /**
     * Converts a Kafka metric name into a KSML-enriched metric name,
     * adding tags for namespace, pipeline, operation, task-id, subtopology, and partition.
     * Only applies to e2e latency metrics for stream processor nodes.
     *
     * @param kafkaName the original Kafka metric name
     * @return enriched KSML metric name, or null if enrichment is not applicable
     */
    public MetricName toKsmlMetricName(
            @NotNull org.apache.kafka.common.MetricName kafkaName) {

        if (!STREAM_PROCESSOR_GROUP.equals(kafkaName.group())) return null;

        String nodeId = kafkaName.tags().get("processor-node-id");
        if (nodeId == null) {
            log.warn("Missing processor-node-id tag in metric: {}", kafkaName);
            return null;
        }

        OperationMeta op = nodeToOperation.get(nodeId);
        if (op == null) {
            log.trace("No operation mapping found for node: {}", nodeId);
            return null;
        }

        MetricTags tags = new MetricTags()
                .append("namespace", op.namespace)
                // Missing for a source node that several pipelines read
                .appendIfPresent("pipeline", op.pipeline)
                .append("operation_name", op.operation)
                .append("processor_node_id", nodeId)
                .append("unit", "ms")
                .appendIfPresent("step", op.step);
        // branch, and branch_2 and so on for nested branches
        for (final var branch : op.branches) {
            tags = tags.append(branch);
        }

        // Add task-id and its components
        String taskId = kafkaName.tags().get("task-id");
        if (taskId != null) {
            tags = tags.append("task_id", taskId);

            Optional<TaskIdComponents> comp = parseTaskId(taskId);
            if (comp.isPresent()) {
                tags = tags.append("subtopology", comp.get().subtopology());
                tags = tags.append("partition",   comp.get().partition());
            }
        }

        if (isNodeLatency(kafkaName.name())) {
            String which = kafkaName.name()
                    .substring(NODE_LATENCY_PREFIX.length());
            return new MetricName("record_e2e_latency_" + which + "_ms", tags);
        }
        return null; // not a metric we care to expose
    }
}