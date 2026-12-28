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

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

/**
 * The stores and repartition topics of the steps that run on the other side of a repartition topic in KSML 2.0 than
 * in KSML 1.x, for the migration checks C1 and C2 of the runner (AXPD-13074). It finds them in the built topology:
 * the processors of a step have its name, or its name with a suffix.
 *
 * @param movedStores   the stores of the steps that moved
 * @param movedTopics   the repartition topics with steps that moved: the topics that a moved step reads in 2.0, or
 *                      writes to in 2.0 while it read them in 1.x, with the application id
 * @param unplaced      the steps for which KSML can't tell whether they moved, because of a merge, for a warning
 * @param unplacedState the stores and repartition topics of those steps, with the application id for topics
 */
public record MigrationPlacement(List<MovedStore> movedStores, Set<String> movedTopics, List<RepartitionPlacement.Step> unplaced, Set<String> unplacedState) {
    /** Nothing moved, as without {@code merge.repartition.topics}. */
    public static final MigrationPlacement NONE = new MigrationPlacement(List.of(), Set.of(), List.of(), Set.of());

    private static final String REPARTITION_SUFFIX = "-repartition";

    /**
     * A store of a step that moved.
     *
     * @param store  the name of the store
     * @param step   the step, as written in the definition
     * @param behind whether the step now runs behind the repartition topic; else it now runs in front of it
     * @param topic  the repartition topic in 2.0 that the step now runs behind or in front of, with the application id,
     *               or null when KSML can't find it in the topology
     */
    public record MovedStore(String store, String step, boolean behind, String topic) {
    }

    /**
     * Finds the stores and topics of the steps in the topology.
     *
     * @param result        what moved, from {@link RepartitionPlacement}
     * @param description   the built topology
     * @param applicationId the application id, for the topic names
     * @param operations    the names of all operations of the definitions, so a processor goes to the step with the
     *                      longest name that it starts with
     */
    public static MigrationPlacement of(RepartitionPlacement.Result result, TopologyDescription description, String applicationId,
                                        Set<String> operations) {
        final var movedStores = new ArrayList<MovedStore>();
        final var movedTopics = new TreeSet<String>();
        for (final var name : result.moved()) {
            final var behind = result.isBehind(name, RepartitionPlacement.Version.V2);
            final var nodes = nodesOf(description, name, operations);
            final var topics = new TreeSet<String>();
            for (final var node : nodes) {
                if (behind) {
                    sourceTopics(node, new HashSet<>(), topics);
                } else {
                    sinkTopics(node, new HashSet<>(), topics);
                }
            }
            topics.forEach(topic -> movedTopics.add(applicationId + "-" + topic));
            final var topic = topics.isEmpty() ? null : applicationId + "-" + topics.first();
            final var step = result.steps().get(name);
            for (final var store : storesOf(nodes)) {
                movedStores.add(new MovedStore(store, step != null ? step.stepName() : name, behind, topic));
            }
        }
        final var unplaced = new ArrayList<RepartitionPlacement.Step>();
        final var unplacedState = new TreeSet<String>();
        result.unplaced().keySet().forEach(name -> {
            final var step = result.steps().get(name);
            if (step != null) unplaced.add(step);
            final var nodes = nodesOf(description, name, operations);
            unplacedState.addAll(storesOf(nodes));
            final var topics = new TreeSet<String>();
            for (final var node : nodes) sinkTopics(node, new HashSet<>(), topics);
            topics.forEach(topic -> unplacedState.add(applicationId + "-" + topic));
        });
        return new MigrationPlacement(List.copyOf(movedStores), Set.copyOf(movedTopics), List.copyOf(unplaced), Set.copyOf(unplacedState));
    }

    // The processors of a step: its name, or its name with a suffix such as -key. A step whose name starts with the
    // name of another step and "-", like enrich-orders after enrich, keeps its own processors: the longest name wins,
    // as in ProcessorNodeLabels
    private static List<TopologyDescription.Node> nodesOf(TopologyDescription description, String step, Set<String> operations) {
        final var names = new HashSet<>(operations);
        names.add(step);
        final var result = new ArrayList<TopologyDescription.Node>();
        for (final var subtopology : description.subtopologies()) {
            for (final var node : subtopology.nodes()) {
                if (step.equals(stepOf(node.name(), names))) result.add(node);
            }
        }
        return result;
    }

    // The step that a processor belongs to: its own name, or the longest step name before a "-" in it
    private static String stepOf(String node, Set<String> steps) {
        if (steps.contains(node)) return node;
        for (var end = node.lastIndexOf('-'); end > 0; end = node.lastIndexOf('-', end - 1)) {
            if (steps.contains(node.substring(0, end))) return node.substring(0, end);
        }
        return null;
    }

    private static Set<String> storesOf(Collection<TopologyDescription.Node> nodes) {
        final var result = new TreeSet<String>();
        for (final var node : nodes) {
            if (node instanceof TopologyDescription.Processor processor) result.addAll(processor.stores());
        }
        return result;
    }

    // The repartition topics that the sub-topology reads in front of the node
    private static void sourceTopics(TopologyDescription.Node node, Set<String> seen, Set<String> topics) {
        if (!seen.add(node.name())) return;
        if (node instanceof TopologyDescription.Source source && source.topicSet() != null) {
            source.topicSet().stream().filter(topic -> topic.endsWith(REPARTITION_SUFFIX)).forEach(topics::add);
        }
        for (final var predecessor : node.predecessors()) sourceTopics(predecessor, seen, topics);
    }

    // The repartition topics that the sub-topology writes to behind the node
    private static void sinkTopics(TopologyDescription.Node node, Set<String> seen, Set<String> topics) {
        if (!seen.add(node.name())) return;
        if (node instanceof TopologyDescription.Sink sink && sink.topic() != null && sink.topic().endsWith(REPARTITION_SUFFIX)) {
            topics.add(sink.topic());
        }
        for (final var successor : node.successors()) sinkTopics(successor, seen, topics);
    }
}
