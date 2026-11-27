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

import org.apache.kafka.streams.Topology;

import java.util.Collection;
import java.util.List;

/**
 * The internal topics of a topology, changelog, repartition and foreign-key join topics, each with the step or store
 * it belongs to, so the runner can check their length with the Axual topic prefix (design D7).
 */
public final class InternalTopics {
    /**
     * An internal topic.
     *
     * @param name   the full name, with the application id, without the prefix of an Axual topic pattern
     * @param origin where it comes from, for example {@code pipeline "orders", step2 (join)} or {@code store "lookup"}
     */
    public record Topic(String name, String origin) {
    }

    private InternalTopics() {
    }

    public static List<Topic> of(Topology topology, String applicationId, Collection<? extends TopologyResources> definitions) {
        return List.of();
    }
}
