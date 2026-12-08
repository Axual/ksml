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

import io.axual.ksml.TopologyGenerator;
import io.axual.ksml.definition.parser.TopologyDefinitionParser;
import io.axual.ksml.generator.TopologyDefinition;
import io.axual.ksml.generator.YAMLObjectMapper;
import io.axual.ksml.metric.ProcessorNodeLabels.Labels;
import io.axual.ksml.parser.ParseNode;
import io.axual.ksml.testutil.TestStreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorSupplier;
import org.apache.kafka.streams.processor.api.Record;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static io.axual.ksml.testutil.TopologyTestUtil.APPLICATION_ID;
import static io.axual.ksml.testutil.TopologyTestUtil.NAMESPACE;
import static io.axual.ksml.testutil.TopologyTestUtil.parse;
import static io.axual.ksml.testutil.TopologyTestUtil.registerBinaryNotation;
import static org.assertj.core.api.Assertions.assertThat;

class ProcessorNodeLabelsTest {
    private static final String STREAMS = """
            streams:
              orders:
                topic: orders
                keyType: string
                valueType: string
              invoices:
                topic: invoices
                keyType: string
                valueType: string
              stock_updates:
                topic: stock_updates
                keyType: string
                valueType: string
              stock_counts:
                topic: stock_counts
                keyType: string
                valueType: long
              returns:
                topic: returns
                keyType: string
                valueType: string
            pipelines:
            """;

    // Steps with and without name:, a topic that two pipelines read, a repartition and a branch
    private static final String PIPELINES = """
              audit:
                from: orders
                via:
                  - type: filter
                    if:
                      expression: value is not None
                  - name: log-order
                    type: peek
                    forEach:
                      code: log.info("order {}", key)
                forEach:
                  code: log.info("audited {}", key)
              billing:
                from: orders
                to: invoices
              stock:
                from: stock_updates
                via:
                  - type: groupBy
                    mapper:
                      expression: value
                      resultType: string
                  - type: count
                  - type: toStream
                to: stock_counts
              returns:
                from: returns
                branch:
                  - if:
                      expression: key == 'a'
                    via:
                      - type: peek
                        forEach:
                          code: log.info("a {}", key)
                    to: invoices
                  - forEach:
                      code: log.info("other {}", key)
            """;

    @BeforeAll
    static void registerNotations() {
        registerBinaryNotation();
    }

    @Test
    @DisplayName("every node of a KSML topology gets the namespace and pipeline of its operation")
    void labelsOfAllNodes() {
        final var labels = labelsOf(STREAMS + PIPELINES);

        final var audit = new Labels(NAMESPACE, "audit");
        final var stock = new Labels(NAMESPACE, "stock");
        final var returns = new Labels(NAMESPACE, "returns");
        final var returnsBranch1 = new Labels(NAMESPACE, "returns", List.of(new MetricTag("branch", "branch1")));
        assertThat(labels).containsExactlyInAnyOrderEntriesOf(Map.ofEntries(
                // A step without name:, and a step with name:
                Map.entry("stable_pipelines_audit_via_step1_filter", audit),
                Map.entry("stable_log-order", audit),
                Map.entry("stable_pipelines_audit_forEach", audit),
                Map.entry("stable_pipelines_billing_to-remove-schema-id-headers", new Labels(NAMESPACE, "billing")),
                Map.entry("stable_pipelines_billing_to", new Labels(NAMESPACE, "billing")),
                // Read by audit and billing, so only the namespace
                Map.entry("orders", new Labels(NAMESPACE, null)),
                // Read by one pipeline
                Map.entry("stock_updates", stock),
                // The repartition of groupBy, named after it
                Map.entry("stable_stock_groupBy-remove-schema-id-headers", stock),
                Map.entry("stable_stock_groupBy", stock),
                Map.entry("stable_stock_groupBy-repartition-filter", stock),
                Map.entry("stable_stock_groupBy-repartition-sink", stock),
                Map.entry("stable_stock_groupBy-repartition-source", stock),
                Map.entry("stable_stock_count", stock),
                Map.entry("stable_pipelines_stock_via_step3_toStream", stock),
                Map.entry("stable_pipelines_stock_to-remove-schema-id-headers", stock),
                Map.entry("stable_pipelines_stock_to", stock),
                // The nodes of a branch are in the pipeline of the branch, and the nodes of the pipelines in it also
                // get their branch
                Map.entry("returns", returns),
                Map.entry("stable_pipelines_returns_branch", returns),
                Map.entry("stable_pipelines_returns_branch0", returns),
                Map.entry("stable_pipelines_returns_branch1", returns),
                Map.entry("stable_pipelines_returns_branch_branch1_via_step1_peek", returnsBranch1),
                Map.entry("stable_pipelines_returns_branch_branch1_to-remove-schema-id-headers", returnsBranch1),
                Map.entry("stable_pipelines_returns_branch_branch1_to", returnsBranch1),
                Map.entry("stable_pipelines_returns_branch_branch2_forEach", new Labels(NAMESPACE, "returns", List.of(new MetricTag("branch", "branch2"))))));
    }

    @Test
    @DisplayName("the nodes that Kafka Streams adds to a stream-stream join get the pipeline of the join")
    void streamStreamJoin() {
        final var labels = labelsOf(STREAMS + """
                  match:
                    from: orders
                    via:
                      - type: join
                        stream: returns
                        valueJoiner:
                          expression: value1 + value2
                          resultType: string
                        timeDifference: 30m
                        grace: 5m
                        thisStore:
                          type: window
                          windowSize: 60m
                          retention: 65m
                          retainDuplicates: true
                        otherStore:
                          type: window
                          windowSize: 60m
                          retention: 65m
                          retainDuplicates: true
                    to: invoices
                """);

        final var match = new Labels(NAMESPACE, "match");
        assertThat(labels).allSatisfy((node, nodeLabels) ->
                assertThat(nodeLabels).as("labels of node %s", node).isEqualTo(match));
        assertThat(labels.keySet()).anyMatch(node -> node.endsWith("-this-join"))
                .anyMatch(node -> node.endsWith("-other-join"))
                .anyMatch(node -> node.endsWith("-merge"))
                .anyMatch(node -> node.endsWith("-this-windowed"))
                .anyMatch(node -> node.endsWith("-other-windowed"));
    }

    // A table that the joins read through its store, after a transformKey, so the join has a repartition
    private static final String TABLE_JOIN = STREAMS.replace("pipelines:\n", """
            tables:
              customers:
                topic: customers
                keyType: string
                valueType: string
            pipelines:
            """) + """
              joined:
                from: orders
                via:
                  - type: transformKey
                    mapper:
                      expression: value
                      resultType: string
                  - type: join
                    table: customers
                    valueJoiner:
                      expression: value1 + value2
                      resultType: string
                to: invoices
            """;

    @Test
    @DisplayName("the nodes of a table get the labels of the join that reads its store")
    void tableReadByJoin() {
        final var labels = labelsOf(TABLE_JOIN);

        final var joined = new Labels(NAMESPACE, "joined");
        assertThat(labels).containsEntry("customers", joined)
                .containsEntry("customers-source", joined)
                .containsEntry("stable_joined_join-repartition-source", joined);
    }

    @Test
    @DisplayName("the nodes of a table that two pipelines of one namespace read get only the namespace")
    void tableReadBySeveralPipelines() {
        final var labels = labelsOf(TABLE_JOIN + """
                  returned:
                    from: returns
                    via:
                      - type: join
                        table: customers
                        valueJoiner:
                          expression: value1 + value2
                          resultType: string
                    to: invoices
                """);

        assertThat(labels).containsEntry("customers", new Labels(NAMESPACE, null))
                .containsEntry("customers-source", new Labels(NAMESPACE, null));
    }

    @Test
    @DisplayName("the labels of all definitions are kept, and a topic that two namespaces read gets none")
    void severalDefinitions() {
        final var pipeline = """
                streams:
                  orders:
                    topic: orders
                    keyType: string
                    valueType: string
                pipelines:
                  audit:
                    from: orders
                    forEach:
                      code: log.info("order {}", key)
                """;
        try (final var generator = new TopologyGenerator(APPLICATION_ID)) {
            final var topology = generator.create(TestStreamsBuilder.create(), Map.of(
                    "first", parseIn(pipeline, "first"),
                    "second", parseIn(pipeline, "second")));
            final var labels = generator.processorNodeLabels();

            assertThat(labels.get("first_pipelines_audit_forEach")).isEqualTo(new Labels("first", "audit"));
            assertThat(labels.get("second_pipelines_audit_forEach")).isEqualTo(new Labels("second", "audit"));
            assertThat(labels.get("orders")).as("labels of the source in%n%s", topology.describe()).isNull();
        }
    }

    @Test
    @DisplayName("a node that serves several namespaces gets no labels")
    void nodeOfSeveralNamespaces() {
        final ProcessorSupplier<Object, Object, Object, Object> supplier = NoOpProcessor::new;
        final var topology = new Topology()
                .addSource("orders", "orders")
                .addProcessor("first_pipelines_audit_forEach", supplier, "orders")
                .addProcessor("second_pipelines_audit_forEach", supplier, "orders")
                .addSource("unused", "unused");
        final var operations = Map.of(
                "first_pipelines_audit_forEach", new Labels("first", "audit"),
                "second_pipelines_audit_forEach", new Labels("second", "audit"));

        final var labels = ProcessorNodeLabels.of(topology.describe(), operations);

        assertThat(labels.get("orders")).isNull();
        assertThat(labels.get("unused")).isNull();
        assertThat(labels.get("first_pipelines_audit_forEach")).isEqualTo(new Labels("first", "audit"));
        assertThat(labels.get(null)).isNull();
    }

    @Test
    @DisplayName("the longest operation name wins for a node that Kafka Streams named after an operation")
    void longestOperationName() {
        final ProcessorSupplier<Object, Object, Object, Object> supplier = NoOpProcessor::new;
        final var topology = new Topology()
                .addSource("input", "input")
                .addProcessor("ns_join-this-join", supplier, "input")
                .addProcessor("ns_join-this-join-merge", supplier, "ns_join-this-join");
        final var operations = Map.of(
                "ns_join", new Labels("ns", "a"),
                "ns_join-this-join", new Labels("ns", "b"));

        final var labels = ProcessorNodeLabels.of(topology.describe(), operations);

        assertThat(labels.get("ns_join-this-join-merge")).isEqualTo(new Labels("ns", "b"));
    }

    @Test
    @DisplayName("the nodes of a nested branch get all its branches, outermost first")
    void nestedBranch() {
        final var labels = labelsOf(STREAMS + """
                  returns:
                    from: returns
                    branch:
                      - if:
                          expression: key == 'a'
                        branch:
                          - if:
                              expression: value == 'b'
                            to: invoices
                          - forEach:
                              code: log.info("other {}", key)
                      - forEach:
                          code: log.info("other {}", key)
                """);

        assertThat(labels).containsEntry("stable_pipelines_returns_branch_branch1_branch_branch1_to",
                        new Labels(NAMESPACE, "returns", List.of(new MetricTag("branch", "branch1"), new MetricTag("branch_2", "branch1"))))
                .containsEntry("stable_pipelines_returns_branch_branch2_forEach",
                        new Labels(NAMESPACE, "returns", List.of(new MetricTag("branch", "branch2"))));
    }

    @Test
    @DisplayName("a node that serves several branches of one pipeline gets the pipeline, without a branch")
    void nodeOfSeveralBranches() {
        final ProcessorSupplier<Object, Object, Object, Object> supplier = NoOpProcessor::new;
        final var topology = new Topology()
                .addSource("returns", "returns")
                .addProcessor("ns_pipelines_returns_branch_branch1_forEach", supplier, "returns")
                .addProcessor("ns_pipelines_returns_branch_branch2_forEach", supplier, "returns");
        final var operations = Map.of(
                "ns_pipelines_returns_branch_branch1_forEach", new Labels("ns", "returns", List.of(new MetricTag("branch", "branch1"))),
                "ns_pipelines_returns_branch_branch2_forEach", new Labels("ns", "returns", List.of(new MetricTag("branch", "branch2"))));

        final var labels = ProcessorNodeLabels.of(topology.describe(), operations);

        assertThat(labels.get("returns")).isEqualTo(new Labels("ns", "returns"));
    }

    @Test
    @DisplayName("the e2e latency metrics of a node get the same namespace and pipeline as its per-node metrics")
    void e2eLatencyLabels() {
        try (final var generator = new TopologyGenerator(APPLICATION_ID)) {
            final var description = generator.create(TestStreamsBuilder.create(), Map.of("definition", parse(STREAMS + PIPELINES))).describe();
            final var labels = generator.processorNodeLabels();
            final var enricher = KsmlTagEnricher.from(description, labels);

            description.subtopologies().forEach(subtopology -> subtopology.nodes().forEach(node -> {
                final var tags = e2eLatencyTags(enricher, node.name());
                assertThat(tags).as("tags of node %s", node.name())
                        .containsEntry("namespace", labels.get(node.name()).namespace());
                final var pipeline = labels.get(node.name()).pipeline();
                if (pipeline == null) {
                    assertThat(tags).as("pipeline of node %s", node.name()).doesNotContainKey("pipeline");
                } else {
                    assertThat(tags).as("pipeline of node %s", node.name()).containsEntry("pipeline", pipeline);
                }
            }));
            // The operation and the step come from the generated node name. Other nodes, like a step with name:, have their
            // name without the namespace as operation, and no step
            assertThat(e2eLatencyTags(enricher, "stable_pipelines_audit_via_step1_filter"))
                    .containsEntry("pipeline", "audit").containsEntry("operation_name", "filter").containsEntry("step", "1");
            assertThat(e2eLatencyTags(enricher, "stable_log-order"))
                    .containsEntry("pipeline", "audit").containsEntry("operation_name", "log-order").doesNotContainKey("step");
            assertThat(e2eLatencyTags(enricher, "stable_pipelines_returns_branch_branch1_via_step1_peek"))
                    .containsEntry("pipeline", "returns").containsEntry("branch", "branch1")
                    .containsEntry("operation_name", "peek").containsEntry("step", "1");
            assertThat(e2eLatencyTags(enricher, "stable_pipelines_returns_branch_branch2_forEach"))
                    .containsEntry("pipeline", "returns").containsEntry("branch", "branch2");
            assertThat(e2eLatencyTags(enricher, "stable_pipelines_audit_forEach")).doesNotContainKey("branch");
            assertThat(e2eLatencyTags(enricher, "orders"))
                    .containsEntry("namespace", NAMESPACE).doesNotContainKey("pipeline").containsEntry("operation_name", "orders");
            // The generated name of an operation with a store has the pipeline in it, so the operation is its type
            assertThat(e2eLatencyTags(enricher, "stable_stock_count"))
                    .containsEntry("pipeline", "stock").containsEntry("operation_name", "count");
            assertThat(e2eLatencyTags(enricher, "stable_stock_groupBy-repartition-sink"))
                    .containsEntry("pipeline", "stock").containsEntry("operation_name", "groupBy-repartition-sink");
        }
    }

    @Test
    @DisplayName("the e2e latency metrics of the nodes of a join with a store get the type of the join as operation name")
    void e2eLatencyOperationOfJoin() {
        final var named = TABLE_JOIN + """
                  named:
                    from: returns
                    via:
                      - type: transformKey
                        mapper:
                          expression: value
                          resultType: string
                      - name: lookup
                        type: join
                        table: customers
                        valueJoiner:
                          expression: value1 + value2
                          resultType: string
                    to: invoices
                """;
        try (final var generator = new TopologyGenerator(APPLICATION_ID)) {
            final var description = generator.create(TestStreamsBuilder.create(), Map.of("definition", parse(named))).describe();
            final var enricher = KsmlTagEnricher.from(description, generator.processorNodeLabels());

            assertThat(e2eLatencyTags(enricher, "stable_joined_join"))
                    .containsEntry("pipeline", "joined").containsEntry("operation_name", "join");
            assertThat(e2eLatencyTags(enricher, "stable_joined_join-repartition-sink"))
                    .containsEntry("pipeline", "joined").containsEntry("operation_name", "join-repartition-sink");
            // Both joins read the table, so its source has only the namespace
            assertThat(e2eLatencyTags(enricher, "customers-source"))
                    .doesNotContainKey("pipeline").containsEntry("operation_name", "customers-source");
            // A join with name: has that name as operation
            assertThat(e2eLatencyTags(enricher, "stable_lookup-repartition-source"))
                    .containsEntry("pipeline", "named").containsEntry("operation_name", "lookup-repartition-source");
        }
    }

    // The tags of the e2e latency metric of a node
    private static Map<String, String> e2eLatencyTags(KsmlTagEnricher enricher, String node) {
        final var kafkaName = new org.apache.kafka.common.MetricName("record-e2e-latency-avg", KsmlTagEnricher.STREAM_PROCESSOR_GROUP, "",
                Map.of("processor-node-id", node, "task-id", "0_0"));
        final var name = enricher.toKsmlMetricName(kafkaName);
        assertThat(name).as("e2e latency metric of node %s", node).isNotNull();
        final var result = new TreeMap<String, String>();
        name.tags().forEach(tag -> result.put(tag.key(), tag.value()));
        return result;
    }

    private static final class NoOpProcessor implements Processor<Object, Object, Object, Object> {
        @Override
        public void process(Record<Object, Object> rec) {
            // Only the topology is tested
        }
    }

    // The labels of all nodes of the topology of a definition, by node name
    private static Map<String, Labels> labelsOf(String yaml) {
        try (final var generator = new TopologyGenerator(APPLICATION_ID)) {
            final var topology = generator.create(TestStreamsBuilder.create(), Map.of("definition", parse(yaml)));
            final var labels = generator.processorNodeLabels();
            final var result = new TreeMap<String, Labels>();
            topology.describe().subtopologies().forEach(subtopology -> subtopology.nodes().forEach(node -> {
                if (labels.get(node.name()) != null) result.put(node.name(), labels.get(node.name()));
            }));
            // Every node has labels, so none are missing from the map
            topology.describe().subtopologies().forEach(subtopology -> subtopology.nodes().forEach(node ->
                    assertThat(result).as("labels of node %s in%n%s", node.name(), topology.describe()).containsKey(node.name())));
            return result;
        }
    }

    // Like parse, in another namespace
    private static TopologyDefinition parseIn(String yaml, String namespace) {
        return new TopologyDefinitionParser(namespace)
                .parse(ParseNode.fromRoot(YAMLObjectMapper.INSTANCE.readValue(yaml, JsonNode.class), namespace));
    }
}
