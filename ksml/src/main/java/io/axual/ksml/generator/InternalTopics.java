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

import org.apache.kafka.streams.TopologyDescription;

import java.util.List;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * The internal topics of a topology, changelog, repartition and foreign-key join topics, each with the step or store
 * it belongs to, so the runner can check their length with the Axual topic prefix.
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

    private static final String FK_REGISTRATION_SUFFIX = "-subscription-registration-topic";
    private static final List<String> FK_PSEUDO_SUFFIXES = List.of("-pk", "-fk", "-vh");

    private InternalTopics() {
    }

    /**
     * Finds the internal topics of the built topology: the changelog topic of every store that has one, and the topics
     * that Kafka Streams named after an operation, like repartition and foreign-key join topics.
     *
     * @param storesWithoutChangelog the stores that Kafka Streams builds without a changelog topic, like the store of
     *                               a global table, so no topic is checked for them
     */
    public static List<Topic> of(TopologyDescription description, String applicationId, StoreOperationIndex index, Set<String> storesWithoutChangelog) {
        final var result = new TreeMap<String, String>();
        GeneratedNames.forEachStoreAndInternalTopic(description, (name, isStore) -> {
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

    /**
     * The names of every internal topic that Kafka Streams may create for the built topology: the changelog topic of
     * every store, also of stores that have none, and every topic with the suffix of an internal topic. A topic of the
     * application that is not among them belongs to no step.
     */
    public static Set<String> namesOf(TopologyDescription description, String applicationId) {
        final var result = new TreeSet<String>();
        GeneratedNames.forEachStoreAndInternalTopic(description, (name, isStore) -> result.add(applicationId + "-" + name + (isStore ? "-changelog" : "")));
        return result;
    }

    /**
     * The topic names that Kafka Streams passes to the serdes of internal topics and state stores: the names of
     * {@link #namesOf}, plus the {@code -pk}, {@code -fk} and {@code -vh} names that a foreign key join uses to
     * serialize parts of its records. These three topics never exist.
     */
    public static Set<String> serdeNamesOf(TopologyDescription description, String applicationId) {
        final var result = new TreeSet<String>();
        for (final var name : namesOf(description, applicationId)) {
            result.add(name);
            if (name.endsWith(FK_REGISTRATION_SUFFIX)) {
                FK_PSEUDO_SUFFIXES.forEach(suffix -> result.add(name + suffix));
            }
        }
        return result;
    }
}
