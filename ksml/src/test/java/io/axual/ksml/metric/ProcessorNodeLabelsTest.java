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
import io.axual.ksml.metric.ProcessorNodeLabels.Labels;
import io.axual.ksml.testutil.TestStreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorSupplier;
import org.apache.kafka.streams.processor.api.Record;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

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

    @BeforeAll
    static void registerNotations() {
        registerBinaryNotation();
    }

    @Test
    @DisplayName("every node of a KSML topology gets the namespace and pipeline of its operation")
    void labelsOfAllNodes() {
        final var labels = labelsOf(STREAMS + """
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
                """);

        final var audit = new Labels(NAMESPACE, "audit");
        final var stock = new Labels(NAMESPACE, "stock");
        final var returns = new Labels(NAMESPACE, "returns");
        assertThat(labels).containsExactlyInAnyOrderEntriesOf(Map.ofEntries(
                // A step without name:, and a step with name:
                Map.entry("stable_pipelines_audit_via_step1_filter", audit),
                Map.entry("stable_log-order", audit),
                Map.entry("stable_pipelines_audit_forEach", audit),
                Map.entry("stable_pipelines_billing_to", new Labels(NAMESPACE, "billing")),
                // Read by audit and billing, so only the namespace
                Map.entry("orders", new Labels(NAMESPACE, null)),
                // Read by one pipeline
                Map.entry("stock_updates", stock),
                // The repartition of groupBy, named after it
                Map.entry("stable_stock_groupBy", stock),
                Map.entry("stable_stock_groupBy-repartition-filter", stock),
                Map.entry("stable_stock_groupBy-repartition-sink", stock),
                Map.entry("stable_stock_groupBy-repartition-source", stock),
                Map.entry("stable_stock_count", stock),
                Map.entry("stable_pipelines_stock_via_step3_toStream", stock),
                Map.entry("stable_pipelines_stock_to", stock),
                // The nodes of a branch, and of the pipelines in it, are in the pipeline of the branch
                Map.entry("returns", returns),
                Map.entry("stable_pipelines_returns_branch", returns),
                Map.entry("stable_pipelines_returns_branch0", returns),
                Map.entry("stable_pipelines_returns_branch1", returns),
                Map.entry("stable_pipelines_returns_branch_branch1_via_step1_peek", returns),
                Map.entry("stable_pipelines_returns_branch_branch1_to", returns),
                Map.entry("stable_pipelines_returns_branch_branch2_forEach", returns)));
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
}
