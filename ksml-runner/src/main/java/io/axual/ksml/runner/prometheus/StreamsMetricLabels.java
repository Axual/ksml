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

/**
 * What the Prometheus export needs from the Kafka Streams runner to label the metrics of Kafka Streams.
 *
 * @param applicationId       the {@code application.id}, for the {@code application_id} label, or null to add none
 * @param clientIdPrefix      the start of the names of the clients and threads of Kafka Streams: {@code client.id}
 *                            when it is set, {@code <application.id>-} otherwise
 * @param processorNodeLabels the namespace, pipeline and branches of the processor nodes of the topology
 */
public record StreamsMetricLabels(String applicationId, String clientIdPrefix, ProcessorNodeLabels processorNodeLabels) {
    public static final StreamsMetricLabels EMPTY = new StreamsMetricLabels(null, null, ProcessorNodeLabels.EMPTY);
}
