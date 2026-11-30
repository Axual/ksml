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
import java.util.Set;
import java.util.TreeMap;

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

    /**
     * Finds the internal topics of the built topology: the changelog topic of every store that has one, and the topics
     * that Kafka Streams named after an operation, like repartition and foreign-key join topics.
     *
     * @param storesWithoutChangelog the stores that Kafka Streams builds without a changelog topic, like the store of
     *                               a global table, so no topic is checked for them
     */
    public static List<Topic> of(Topology topology, String applicationId, Collection<? extends TopologyResources> definitions, Set<String> storesWithoutChangelog) {
        final var index = StoreOperationIndex.of(definitions);
        final var result = new TreeMap<String, String>();
        GeneratedNames.forEachStoreAndTopic(topology, (name, isStore) -> {
            final var owner = index.ownerOf(name);
            if (isStore) {
                if (storesWithoutChangelog.contains(name)) return;
                result.put(applicationId + "-" + name + "-changelog", owner != null ? owner.operation().origin() : "store \"" + name + "\"");
            } else if (owner != null) {
                result.put(applicationId + "-" + name, owner.operation().origin());
            }
        });
        return result.entrySet().stream().map(entry -> new Topic(entry.getKey(), entry.getValue())).toList();
    }
}
