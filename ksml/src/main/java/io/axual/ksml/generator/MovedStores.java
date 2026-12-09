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

import io.axual.ksml.store.StoreUpgrade.MovedStore;
import org.apache.kafka.streams.TopologyDescription;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Finds the stores of Python functions that topology optimization moved behind a repartition topic. With optimization
 * 'all', Kafka Streams puts the repartition topic of a groupByKey or join directly after the step that changed the key,
 * and moves the steps in between behind it, unless it knows that they change the value. KSML 1.x used process() for
 * its key operations, which Kafka Streams does not see as a key change, so these steps ran before the repartition
 * topic, on records partitioned by the old key. Their KSML 1.x state is therefore in other partitions than the records
 * that now reach them.
 * <p>
 * In an optimized topology, such a step is between the source of a repartition topic and the aggregation or join that
 * reads it. The aggregation or join is the first step with a store that no Python function uses. The topics of
 * repartition steps are left out: steps after them run there on purpose. So are the topics after a key change that
 * Kafka Streams saw in KSML 1.x too, such as {@code convertKey}: KSML 1.x already ran the steps behind them. The topics
 * that the definitions read are left out too: their names can end with -repartition, but nothing moved behind them.
 */
public final class MovedStores {
    private static final String REPARTITION_SUFFIX = "-repartition";

    private MovedStores() {
    }

    /**
     * @param description          the description of the optimized topology
     * @param functionStores       the names of the stores that Python functions use
     * @param repartitionStepNames the names of the repartition steps, which name their topics
     * @param keyChangeSteps       the steps that change the key, with whether Kafka Streams saw the key change in
     *                             KSML 1.x too
     * @param sourceTopics         the topics that the definitions read
     * @return the moved stores, sorted by store name
     */
    public static List<MovedStore> of(TopologyDescription description, Collection<String> functionStores, Collection<String> repartitionStepNames,
                                      Map<String, Boolean> keyChangeSteps, Collection<String> sourceTopics) {
        final var stepTopics = new HashSet<String>();
        repartitionStepNames.forEach(name -> stepTopics.add(name + REPARTITION_SUFFIX));
        final var sinks = new HashMap<String, List<TopologyDescription.Node>>();
        description.subtopologies().forEach(subtopology -> subtopology.nodes().forEach(node -> {
            if (node instanceof TopologyDescription.Sink sink && sink.topic() != null) {
                sinks.computeIfAbsent(sink.topic(), topic -> new ArrayList<>()).add(sink);
            }
        }));
        final var result = new TreeMap<String, MovedStore>();
        for (final var subtopology : description.subtopologies()) {
            for (final var node : subtopology.nodes()) {
                if (!(node instanceof TopologyDescription.Source source)) continue;
                for (final var topic : source.topicSet()) {
                    if (topic.endsWith(REPARTITION_SUFFIX) && !stepTopics.contains(topic) && !sourceTopics.contains(topic)
                            && !keyChangeSeenInKsml1(sinks.getOrDefault(topic, List.of()), keyChangeSteps)) {
                        collectMoved(source, topic, functionStores, result);
                    }
                }
            }
        }
        return List.copyOf(result.values());
    }

    // Whether the nearest key change before each sink of the topic is one that Kafka Streams saw in KSML 1.x too. A
    // path without a known key change counts as moved, so that the check stops rather than misses 1.x state.
    private static boolean keyChangeSeenInKsml1(List<TopologyDescription.Node> sinks, Map<String, Boolean> keyChangeSteps) {
        if (sinks.isEmpty()) return false;
        final var seen = new HashSet<TopologyDescription.Node>();
        final var previous = new ArrayDeque<>(sinks);
        while (!previous.isEmpty()) {
            final var node = previous.poll();
            if (!seen.add(node)) continue;
            final var seenInKsml1 = keyChangeSteps.get(node.name());
            if (seenInKsml1 != null) {
                if (!seenInKsml1) return false;
            } else if (node.predecessors().isEmpty()) {
                return false;
            } else {
                previous.addAll(node.predecessors());
            }
        }
        return true;
    }

    // Follows the steps after the source up to the first step with a store that no Python function uses
    private static void collectMoved(TopologyDescription.Source source, String topic, Collection<String> functionStores, TreeMap<String, MovedStore> result) {
        final var seen = new HashSet<TopologyDescription.Node>();
        final var next = new ArrayDeque<>(source.successors());
        while (!next.isEmpty()) {
            final var node = next.poll();
            if (!seen.add(node) || !(node instanceof TopologyDescription.Processor processor)) continue;
            final var stores = processor.stores();
            if (!functionStores.containsAll(stores)) continue;
            stores.forEach(store -> result.putIfAbsent(store, new MovedStore(store, processor.name(), topic)));
            next.addAll(processor.successors());
        }
    }
}
