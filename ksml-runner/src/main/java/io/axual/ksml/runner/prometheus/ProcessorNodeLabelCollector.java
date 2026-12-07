package io.axual.ksml.runner.prometheus;

/*-
 * ========================LICENSE_START=================================
 * KSML Runner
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

import io.axual.ksml.metric.ProcessorNodeLabels;
import io.prometheus.metrics.model.registry.MultiCollector;
import io.prometheus.metrics.model.snapshots.Labels;

/**
 * Wraps another collector and adds {@code namespace}, {@code pipeline} and {@code branch} labels to the per-node
 * metrics of Kafka Streams ({@code kafka_streams_stream_processor_node_metrics_*}), from the
 * {@code processor_node_id} label. A node that serves several pipelines gets only {@code namespace},
 * or no labels when it serves several namespaces. See {@link ProcessorNodeLabels}.
 */
public final class ProcessorNodeLabelCollector extends LabelEnrichingCollector {
    static final String METRIC_NAME_PREFIX = "kafka_streams_stream_processor_node_metrics_";
    static final String NAMESPACE_LABEL = "namespace";
    static final String PIPELINE_LABEL = "pipeline";
    private static final String NODE_LABEL = "processor_node_id";

    private final ProcessorNodeLabels processorNodeLabels;

    public ProcessorNodeLabelCollector(MultiCollector delegate, ProcessorNodeLabels processorNodeLabels) {
        super(delegate);
        this.processorNodeLabels = processorNodeLabels;
    }

    @Override
    protected boolean enriches(String metricName) {
        return metricName.startsWith(METRIC_NAME_PREFIX);
    }

    @Override
    protected Labels enrich(Labels labels) {
        // A label name may occur only once
        if (labels.contains(NAMESPACE_LABEL) || labels.contains(PIPELINE_LABEL)) {
            return labels;
        }
        final var nodeLabels = processorNodeLabels.get(labels.get(NODE_LABEL));
        if (nodeLabels == null) {
            return labels;
        }
        var result = labels.add(NAMESPACE_LABEL, nodeLabels.namespace());
        if (nodeLabels.pipeline() != null) result = result.add(PIPELINE_LABEL, nodeLabels.pipeline());
        // branch, and branch_2 and so on for nested branches
        for (final var branch : nodeLabels.branches()) {
            if (!result.contains(branch.key())) result = result.add(branch.key(), branch.value());
        }
        return result;
    }
}
