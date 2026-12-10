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
import org.apache.kafka.streams.TopologyDescription.Node;
import org.apache.kafka.streams.TopologyDescription.Processor;
import org.apache.kafka.streams.TopologyDescription.Source;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * Finds the stores of Python functions whose step topology optimization put on another side of a repartition topic
 * than in KSML 1.x, so that their 1.x state is partitioned by another key than the records that reach them now.
 * <p>
 * With optimization 'all', Kafka Streams looks back from a groupByKey or join for the nearest step that it sees change
 * the key or the value. It puts the repartition topic after that step when it changes the key, and directly before the
 * groupByKey or join otherwise. KSML 1.x built its steps with other Kafka Streams methods, so the check applies this
 * rule to the steps as KSML 1.x built them, and compares the key that partitions each store then and now.
 */
public final class MovedStores {
    private static final String REPARTITION_SUFFIX = "-repartition";
    // Kafka Streams drops the records with a null key in this step before a repartition topic
    private static final String FILTER_SUFFIX = REPARTITION_SUFFIX + "-filter";

    /**
     * A step that Kafka Streams sees change the key or the value.
     *
     * @param key         whether the step changes the key, else the value
     * @param seenInKsml1 whether Kafka Streams saw the change in KSML 1.x too
     */
    public record Change(boolean key, boolean seenInKsml1) {
    }

    // Steps in the order of the records, with whether the check can not tell where Kafka Streams put the topic
    private record Path(List<Node> nodes, boolean unsure) {
    }

    // Where a step runs on one path to a repartition topic, compared with KSML 1.x. No move when it runs as in 1.x
    private record Verdict(MovedStore.Move move, String topic, boolean sure) {
    }

    private final Map<String, Change> changes;
    private final Collection<String> functionStores;
    private final Map<String, List<Node>> sinks = new HashMap<>();
    // The repartition topics that the topology writes and reads. Kafka Streams looks for key changes across them
    private final Set<String> internalTopics = new HashSet<>();
    private final Map<String, Processor> steps = new LinkedHashMap<>();
    private final Map<String, List<Verdict>> verdicts = new HashMap<>();

    private MovedStores(TopologyDescription description, Collection<String> functionStores, Map<String, Change> changes, Collection<String> sourceTopics) {
        this.changes = changes;
        this.functionStores = functionStores;
        description.subtopologies().forEach(subtopology -> subtopology.nodes().forEach(node -> {
            if (node instanceof TopologyDescription.Sink sink && sink.topic() != null) {
                sinks.computeIfAbsent(sink.topic(), topic -> new ArrayList<>()).add(sink);
            }
        }));
        // The topics that the definitions read can end with -repartition too, but no step moved across them
        sinks.keySet().stream()
                .filter(topic -> topic.endsWith(REPARTITION_SUFFIX) && !sourceTopics.contains(topic))
                .forEach(internalTopics::add);
    }

    /**
     * @param description          the description of the optimized topology
     * @param functionStores       the names of the stores that Python functions use
     * @param repartitionStepNames the names of the repartition steps, which name their topics. Steps after them run
     *                             there on purpose, so their topics are left out
     * @param changes              the steps that Kafka Streams sees change the key or the value
     * @param sourceTopics         the topics that the definitions read
     * @return the moved stores, sorted by store name
     */
    public static List<MovedStore> of(TopologyDescription description, Collection<String> functionStores, Collection<String> repartitionStepNames,
                                      Map<String, Change> changes, Collection<String> sourceTopics) {
        final var stepTopics = new HashSet<String>();
        repartitionStepNames.forEach(name -> stepTopics.add(name + REPARTITION_SUFFIX));
        final var movedStores = new MovedStores(description, functionStores, changes, sourceTopics);
        description.subtopologies().forEach(subtopology -> subtopology.nodes().forEach(node -> {
            if (!(node instanceof Source source) || source.topicSet() == null) return;
            for (final var topic : source.topicSet()) {
                if (!movedStores.internalTopics.contains(topic) || stepTopics.contains(topic)) continue;
                for (final var sink : movedStores.sinks.get(topic)) {
                    final var front = movedStores.front(sink);
                    movedStores.backPaths(source).forEach(back -> movedStores.judge(topic, front, back));
                }
            }
        }));
        return movedStores.result();
    }

    // The steps before the sink of a repartition topic, from the source of the pipeline or of an earlier topic
    private Path front(Node sink) {
        final var nodes = new ArrayDeque<Node>();
        var node = sink;
        while (!(node instanceof Source)) {
            final var predecessors = node.predecessors();
            if (predecessors.isEmpty()) break;
            // A merge: Kafka Streams follows one of the paths, and the check can not tell which
            if (predecessors.size() > 1) return new Path(List.copyOf(nodes), true);
            node = predecessors.iterator().next();
            if (!node.name().endsWith(FILTER_SUFFIX)) nodes.addFirst(node);
        }
        return new Path(List.copyOf(nodes), false);
    }

    // The steps after the source of a repartition topic up to each groupByKey or join that reads it: the first step
    // with a store that no Python function uses
    private List<Path> backPaths(Source source) {
        final var result = new ArrayList<Path>();
        back(source, new ArrayList<>(), false, result);
        if (result.isEmpty()) result.add(new Path(List.of(), true));
        return result;
    }

    // Lists every path, so each branch and merge pair after the key change doubles the paths. Pipelines have few of
    // them, and the verdict needs the whole path. A topology has no cycles, so the contains check is only a guard
    private void back(Node node, List<Node> path, boolean unsure, List<Path> result) {
        for (final var next : node.successors()) {
            if (!(next instanceof Processor processor) || path.contains(next)) continue;
            if (!functionStores.containsAll(processor.stores())) {
                result.add(new Path(List.copyOf(path), unsure));
                continue;
            }
            path.add(next);
            back(next, path, unsure || next.predecessors().size() > 1, result);
            path.removeLast();
        }
    }

    // Compares where each step of the path runs, and the steps that branch off from it, with KSML 1.x
    private void judge(String topic, Path front, Path back) {
        final var nodes = new ArrayList<>(front.nodes());
        nodes.addAll(back.nodes());
        final var topicIndex = front.nodes().size();
        final var ksml1Index = ksml1TopicIndex(topic, nodes);
        final var unsure = front.unsure() || back.unsure() || ksml1Index < 0;
        final var ksml1TopicIndex = ksml1Index < 0 ? nodes.size() : ksml1Index;
        final var onPath = new HashSet<>(nodes);
        for (var index = 0; index < nodes.size(); index++) {
            final var move = move(topic, nodes, index, topicIndex, ksml1TopicIndex);
            if (nodes.get(index) instanceof Processor processor) add(processor, new Verdict(move, topic, !unsure));
            // A branch moves with the step it branches off from. Before the topic it can lead to another topic,
            // whose path the check does not compare here
            if (move != null) branches(nodes.get(index), onPath, new HashSet<>(), new Verdict(move, topic, !unsure && index >= topicIndex));
        }
    }

    private void branches(Node node, Set<Node> onPath, Set<Node> seen, Verdict verdict) {
        for (final var next : node.successors()) {
            if (onPath.contains(next) || !seen.add(next) || !(next instanceof Processor processor) || !functionStores.containsAll(processor.stores())) continue;
            add(processor, verdict);
            branches(next, onPath, seen, verdict);
        }
    }

    private void add(Processor processor, Verdict verdict) {
        // The path can pass an earlier aggregation, whose store is not one of a Python function
        if (processor.stores().isEmpty() || !functionStores.containsAll(processor.stores())) return;
        steps.putIfAbsent(processor.name(), processor);
        verdicts.computeIfAbsent(processor.name(), name -> new ArrayList<>()).add(verdict);
    }

    // Compares the key change that the records of the step are partitioned by, now and in KSML 1.x
    private MovedStore.Move move(String topic, List<Node> nodes, int index, int topicIndex, int ksml1TopicIndex) {
        // The number of key changes before the topic when the step runs behind it, else -1
        final var ksml1Key = index < ksml1TopicIndex ? -1 : keyChanges(topic, nodes, ksml1TopicIndex);
        final var key = index < topicIndex ? -1 : keyChanges(topic, nodes, topicIndex);
        if (ksml1Key == key) return null;
        if (ksml1Key < 0) return MovedStore.Move.BEHIND;
        if (key < 0) return MovedStore.Move.BEFORE;
        return MovedStore.Move.LATER_KEY;
    }

    private int keyChanges(String topic, List<Node> nodes, int end) {
        var result = 0;
        for (var index = 0; index < end; index++) {
            final var node = nodes.get(index);
            final var change = changes.get(node.name());
            if ((change != null && change.key()) || changesKeyFor(node, topic)) result++;
        }
        return result;
    }

    // Where KSML 1.x had the repartition topic: after the nearest step that Kafka Streams saw change the key then, or
    // at the end when it saw a value change first, or no change. -1 when the check can not tell
    private int ksml1TopicIndex(String topic, List<Node> nodes) {
        for (var index = nodes.size() - 1; index >= 0; index--) {
            final var node = nodes.get(index);
            final var change = changes.get(node.name());
            if (change != null) {
                if (change.seenInKsml1()) return change.key() ? index + 1 : nodes.size();
            } else if (changesKeyFor(node, topic)) {
                return index + 1;
            }
        }
        // Kafka Streams looked further, across the repartition topic that the path starts at
        if (!nodes.isEmpty() && nodes.getFirst() instanceof Source source && source.topicSet() != null
                && source.topicSet().stream().anyMatch(internalTopics::contains) && ksml1KeyChangeBefore(source)) {
            return -1;
        }
        return nodes.size();
    }

    // Whether Kafka Streams saw a key change in KSML 1.x before the source, across repartition topics. It then put the
    // repartition topic of a later groupByKey or join after that key change, in a way that the check does not follow
    private boolean ksml1KeyChangeBefore(Source start) {
        final var seen = new HashSet<Node>();
        final var next = new ArrayDeque<Node>();
        next.add(start);
        while (!next.isEmpty()) {
            final var node = next.poll();
            if (!seen.add(node)) continue;
            if (node instanceof Source source) {
                if (source.topicSet() != null) source.topicSet().stream().filter(internalTopics::contains).forEach(topic -> next.addAll(sinks.get(topic)));
                continue;
            }
            final var change = changes.get(node.name());
            if (change != null && change.seenInKsml1()) {
                if (change.key()) return true;
                continue;
            }
            if (sinks.keySet().stream().anyMatch(topic -> changesKeyFor(node, topic))) return true;
            next.addAll(node.predecessors());
        }
        return false;
    }

    // A groupBy, also of a table, changes the key in a step named like its repartition topic, in KSML 1.x too
    private static boolean changesKeyFor(Node node, String topic) {
        return topic.equals(node.name() + REPARTITION_SUFFIX);
    }

    // A step on more than one path is sure to have moved when all paths agree
    private List<MovedStore> result() {
        final var result = new TreeMap<String, MovedStore>();
        steps.forEach((name, step) -> {
            final var stepVerdicts = verdicts.get(name);
            final var moved = stepVerdicts.stream().filter(verdict -> verdict.move() != null).toList();
            if (moved.isEmpty()) return;
            final var first = moved.getFirst();
            final var sure = stepVerdicts.stream().allMatch(verdict -> verdict.move() == first.move() && verdict.sure());
            for (final var store : step.stores()) {
                result.merge(store, new MovedStore(store, name, first.topic(), first.move(), sure), (found, other) -> (found.sure() || !other.sure()) ? found : other);
            }
        });
        return List.copyOf(result.values());
    }
}
