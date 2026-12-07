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

import io.prometheus.metrics.model.registry.MultiCollector;
import io.prometheus.metrics.model.snapshots.Labels;

import java.util.List;

/**
 * Wraps another collector and adds an {@code application_id} label to the metrics of Kafka Streams
 * and its Kafka clients. Kafka Streams names its clients and threads after its client id, which is
 * {@code client.id} when it is set, and {@code <application.id>-<process UUID>} otherwise, for example
 * {@code io.ksml.example.processor-2b74d04b-002f-4e10-9f5c-2f225e6e3ac2-StreamThread-1-consumer}. A metric
 * whose client or thread name starts with this prefix gets the {@code application.id} that the runner
 * passes in.
 */
public final class ApplicationIdLabelCollector extends LabelEnrichingCollector {
    static final String APPLICATION_ID_LABEL = "application_id";

    // client_id on client metrics, thread_id on thread, task, node and store metrics
    private static final List<String> SOURCE_LABELS = List.of("client_id", "thread_id");

    private final String applicationId;
    private final String clientIdPrefix;

    /**
     * @param delegate       the collector to wrap
     * @param applicationId  the {@code application.id} of Kafka Streams, or null to add no label
     * @param clientIdPrefix the start of the names of the clients and threads of Kafka Streams:
     *                       {@code client.id} when it is set, {@code <application.id>-} otherwise
     */
    public ApplicationIdLabelCollector(MultiCollector delegate, String applicationId, String clientIdPrefix) {
        super(delegate);
        this.applicationId = applicationId;
        this.clientIdPrefix = clientIdPrefix;
    }

    @Override
    protected boolean enriches(String metricName) {
        return applicationId != null && HelpEnrichingCollector.KAFKA_NAME_PREFIXES.stream().anyMatch(metricName::startsWith);
    }

    @Override
    protected Labels enrich(Labels labels) {
        // Kafka Streams sets application_id itself on some metrics (client_state); a label name may
        // occur only once.
        if (labels.contains(APPLICATION_ID_LABEL)) {
            return labels;
        }
        for (final var sourceLabel : SOURCE_LABELS) {
            final var value = labels.get(sourceLabel);
            if (value != null) {
                // Another client, like the producer of producers: without client.id, gets no label
                return value.startsWith(clientIdPrefix) ? labels.add(APPLICATION_ID_LABEL, applicationId) : labels;
            }
        }
        return labels;
    }
}
