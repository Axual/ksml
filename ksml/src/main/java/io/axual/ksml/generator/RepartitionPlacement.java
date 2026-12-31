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

import io.axual.ksml.definition.PipelineDefinition;
import io.axual.ksml.definition.GlobalTableDefinition;
import io.axual.ksml.definition.TableDefinition;
import io.axual.ksml.operation.AsOperation;
import io.axual.ksml.operation.BaseOperation;
import io.axual.ksml.operation.BranchOperation;
import io.axual.ksml.operation.ConvertKeyOperation;
import io.axual.ksml.operation.ConvertKeyValueOperation;
import io.axual.ksml.operation.ConvertValueOperation;
import io.axual.ksml.operation.GroupByKeyOperation;
import io.axual.ksml.operation.GroupByOperation;
import io.axual.ksml.operation.JoinWithStreamOperation;
import io.axual.ksml.operation.JoinWithTableOperation;
import io.axual.ksml.operation.LeftJoinWithStreamOperation;
import io.axual.ksml.operation.LeftJoinWithTableOperation;
import io.axual.ksml.operation.MergeOperation;
import io.axual.ksml.operation.OuterJoinWithStreamOperation;
import io.axual.ksml.operation.PunctuateOperation;
import io.axual.ksml.operation.RepartitionOperation;
import io.axual.ksml.operation.StreamOperation;
import io.axual.ksml.operation.ToStreamOperation;
import io.axual.ksml.operation.ToTableOperation;
import io.axual.ksml.operation.TransformKeyOperation;
import io.axual.ksml.operation.TransformKeyValueOperation;
import io.axual.ksml.operation.TransformKeyValueToKeyValueListOperation;
import io.axual.ksml.operation.TransformKeyValueToValueListOperation;
import io.axual.ksml.operation.TransformValueOperation;

import java.util.ArrayList;
import java.util.Collection;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Which steps run on the other side of a repartition topic in KSML 2.0 than in KSML 1.x (AXPD-13074).
 * <p>
 * With {@code merge.repartition.topics}, Kafka Streams looks back from a step that repartitions ({@code groupByKey},
 * {@code toTable}, a join of a stream) to the nearest step that it sees as a key change or a value change. When that
 * step is a key change, the topic goes right after it; otherwise the topic goes right before the step that
 * repartitions ({@code InternalStreamsBuilder.getKeyChangingParentNode}, the same in Kafka Streams 4.0 to 4.4). Only
 * the steps that Kafka Streams sees as key or value changes differ between the versions:
 * <ul>
 *     <li>1.x: key changes {@code convertKey}, {@code convertKeyValue} and {@code toStream} with a mapper; value change
 *     {@code convertValue}. KSML 1.x built the key operations with {@code process()} and the value steps with
 *     {@code processValues()}, which Kafka Streams doesn't see.</li>
 *     <li>2.0: the same, and the key operations ({@code transformKey}, {@code transformKeyValue},
 *     {@code transformKeyValueToKeyValueList}) as key changes, and {@code transformValue} and
 *     {@code transformKeyValueToValueList} without stores as value changes.</li>
 * </ul>
 * A step moved when it runs in front of the topic in one version and behind it in the other. The analysis follows
 * {@code as:} into the pipelines and joins that read the stream. {@code groupBy} has its own key change and
 * {@code repartition} can't be moved, so nothing moves for them. A {@code merge} (or a {@code punctuate}, which merges
 * a side path) between the start of the stream and the step that repartitions makes the rule of Kafka Streams complex:
 * the analysis doesn't place that topic and names the steps instead. Pipelines on tables don't move.
 */
public final class RepartitionPlacement {
    /** The version of KSML that builds the steps. */
    public enum Version {V1, V2}

    // What Kafka Streams sees of a step that runs on a stream
    private enum Shape {
        // A key change that Kafka Streams sees
        KEY,
        // A key change that Kafka Streams doesn't see: it still makes the next step that repartitions repartition
        HIDDEN_KEY,
        // A value change that Kafka Streams sees
        VALUE,
        // A step that repartitions, and that the optimization can move the topic of
        REPARTITIONS,
        // A step that repartitions with its own key change, or with a topic that can't be moved
        OWN_TOPIC,
        // A step that merges another stream into this one
        MERGE,
        // Any other step
        OTHER
    }

    /**
     * The result of the analysis.
     *
     * @param behind    for each version, the names of the steps that run behind a repartition topic that the
     *                  optimization moved
     * @param placed    the names of the steps between the start of a stream and a step that repartitions, for which
     *                  the analysis placed the topic
     * @param unplaced  the names of the steps for which the analysis didn't place the topic, because of a merge, with
     *                  the pipeline they are in
     * @param steps     the steps of {@code placed} and {@code unplaced}, by name
     */
    public record Result(Map<Version, Set<String>> behind, Set<String> placed, Map<String, String> unplaced, Map<String, Step> steps) {
        /** The names of the steps that run on the other side of a repartition topic in 2.0 than in 1.x. */
        public Set<String> moved() {
            final var result = new LinkedHashSet<String>();
            for (final var step : placed) {
                if (behind.get(Version.V1).contains(step) != behind.get(Version.V2).contains(step)) result.add(step);
            }
            return result;
        }

        /** Whether the step runs behind the repartition topic in the version. */
        public boolean isBehind(String step, Version version) {
            return behind.get(version).contains(step);
        }
    }

    /**
     * A step for the messages.
     *
     * @param name     the name of the operation, which is also the name of its processor
     * @param stepName the name as written in the definition, or else the generated name
     * @param pipeline the pipeline of the step
     */
    public record Step(String name, String stepName, String pipeline) {
    }

    // The steps since the start of the stream or since the last repartition, and whether the next step that
    // repartitions needs a topic
    private record State(boolean stream, List<StreamOperation> steps, boolean repartitionNeeded, String pipeline) {
        State copy(String pipeline) {
            return new State(stream, new ArrayList<>(steps), repartitionNeeded, pipeline);
        }
    }

    private final Map<Version, Set<String>> behind = new EnumMap<>(Version.class);
    private final Set<String> placed = new LinkedHashSet<>();
    private final Map<String, String> unplaced = new LinkedHashMap<>();
    private final Map<String, Step> steps = new LinkedHashMap<>();
    private final Map<String, PipelineDefinition> pipelines;
    // The joins of a stream that read a stream saved with as:, by the name of that stream
    private final Map<String, List<BaseOperation>> joinsByStream = new HashMap<>();

    private RepartitionPlacement(Map<String, PipelineDefinition> pipelines) {
        this.pipelines = pipelines;
        for (final var version : Version.values()) behind.put(version, new LinkedHashSet<>());
        pipelines.values().forEach(this::collectJoins);
    }

    /**
     * Analyses the pipelines of the definitions. Each definition has its own streams saved with {@code as:}.
     */
    public static Result of(Collection<TopologyDefinition> definitions) {
        final var behind = new EnumMap<Version, Set<String>>(Version.class);
        for (final var version : Version.values()) behind.put(version, new LinkedHashSet<>());
        final var placed = new LinkedHashSet<String>();
        final var unplaced = new LinkedHashMap<String, String>();
        final var steps = new LinkedHashMap<String, Step>();
        for (final var definition : definitions) {
            final var placement = new RepartitionPlacement(definition.pipelines());
            placement.analyse();
            placement.behind.forEach((version, names) -> behind.get(version).addAll(names));
            placed.addAll(placement.placed);
            unplaced.putAll(placement.unplaced);
            steps.putAll(placement.steps);
        }
        return new Result(behind, placed, unplaced, steps);
    }

    private void analyse() {
        pipelines.forEach((name, pipeline) -> {
            final var source = pipeline.source();
            // A pipeline that reads a stream saved with as: is analysed from the pipeline that saved it
            if (source.definition() == null) return;
            final var stream = !(source.definition() instanceof TableDefinition) && !(source.definition() instanceof GlobalTableDefinition);
            walk(pipeline, new State(stream, new ArrayList<>(), false, name));
        });
    }

    private void walk(PipelineDefinition pipeline, State state) {
        var current = state;
        for (final var step : pipeline.chain()) {
            if (step instanceof BranchOperation) {
                walkSink(step, current);
                return;
            }
            current = step(step, current);
        }
        walkSink(pipeline.sink(), current);
    }

    private void walkSink(StreamOperation sink, State state) {
        if (sink instanceof BranchOperation branch) {
            final var current = step(branch, state);
            for (final var definition : branch.branches()) {
                walk(definition.pipeline(), current.copy(state.pipeline()));
            }
        } else if (sink instanceof AsOperation as) {
            pipelines.forEach((name, pipeline) -> {
                if (pipeline.source().definition() == null && as.targetName.equals(pipeline.source().name())) {
                    walk(pipeline, state.copy(name));
                }
            });
            for (final var join : joinsByStream.getOrDefault(as.targetName, List.of())) {
                step(join, state.copy(state.pipeline()));
            }
        }
    }

    // Applies the step to the state, and places the topic when the step repartitions
    private State step(StreamOperation operation, State state) {
        if (!(operation instanceof BaseOperation step)) return state;
        if (!state.stream()) {
            // A table becomes a stream again with toStream; with a mapper, toStream changes the key
            if (step instanceof ToStreamOperation toStream) {
                final var keySteps = new ArrayList<StreamOperation>();
                if (toStream.changesKey()) keySteps.add(step);
                return new State(true, keySteps, toStream.changesKey(), state.pipeline());
            }
            return state;
        }
        final var shape = shapeOf(step, Version.V2);
        switch (shape) {
            case OWN_TOPIC -> {
                return new State(!(step instanceof GroupByOperation), new ArrayList<>(), false, state.pipeline());
            }
            case REPARTITIONS -> {
                if (state.repartitionNeeded()) place(state.steps(), state.pipeline());
                final var stillStream = !(step instanceof GroupByKeyOperation) && !(step instanceof ToTableOperation);
                return new State(stillStream, new ArrayList<>(), false, state.pipeline());
            }
            default -> {
                final var stateSteps = new ArrayList<>(state.steps());
                stateSteps.add(step);
                final var keyChange = shape == Shape.KEY || shapeOf(step, Version.V1) == Shape.HIDDEN_KEY || shapeOf(step, Version.V1) == Shape.KEY;
                return new State(true, stateSteps, state.repartitionNeeded() || keyChange, state.pipeline());
            }
        }
    }

    // Places the topic in front of the step that repartitions, after the given steps
    private void place(List<StreamOperation> steps, String pipeline) {
        final var named = steps.stream().map(BaseOperation.class::cast).toList();
        named.forEach(step -> this.steps.putIfAbsent(step.name(), new Step(step.name(), step.stepName(), pipeline)));
        if (named.stream().anyMatch(step -> shapeOf(step, Version.V2) == Shape.MERGE)) {
            named.forEach(step -> unplaced.putIfAbsent(step.name(), pipeline));
            return;
        }
        for (final var step : named) placed.add(step.name());
        for (final var version : Version.values()) {
            var nearest = -1;
            for (var index = named.size() - 1; index >= 0; index--) {
                final var shape = shapeOf(named.get(index), version);
                if (shape == Shape.KEY || shape == Shape.VALUE) {
                    nearest = index;
                    break;
                }
            }
            // After a key change, the topic goes right after it, so the steps after it run behind the topic
            if (nearest >= 0 && shapeOf(named.get(nearest), version) == Shape.KEY) {
                for (var index = nearest + 1; index < named.size(); index++) behind.get(version).add(named.get(index).name());
            }
        }
    }

    private static Shape shapeOf(BaseOperation step, Version version) {
        if (step instanceof ConvertKeyOperation || step instanceof ConvertKeyValueOperation) return Shape.KEY;
        if (step instanceof ToStreamOperation toStream) return toStream.changesKey() ? Shape.KEY : Shape.OTHER;
        if (step instanceof ConvertValueOperation) return Shape.VALUE;
        if (step instanceof TransformKeyOperation || step instanceof TransformKeyValueOperation || step instanceof TransformKeyValueToKeyValueListOperation) {
            return version == Version.V1 ? Shape.HIDDEN_KEY : Shape.KEY;
        }
        if (step instanceof TransformValueOperation transformValue) {
            return version == Version.V2 && !transformValue.usesStores() ? Shape.VALUE : Shape.OTHER;
        }
        if (step instanceof TransformKeyValueToValueListOperation flatMapValues) {
            return version == Version.V2 && !flatMapValues.usesStores() ? Shape.VALUE : Shape.OTHER;
        }
        if (step instanceof GroupByKeyOperation || step instanceof ToTableOperation
                || step instanceof JoinWithStreamOperation || step instanceof LeftJoinWithStreamOperation || step instanceof OuterJoinWithStreamOperation
                || step instanceof JoinWithTableOperation || step instanceof LeftJoinWithTableOperation) {
            return Shape.REPARTITIONS;
        }
        if (step instanceof GroupByOperation || step instanceof RepartitionOperation) return Shape.OWN_TOPIC;
        if (step instanceof MergeOperation || step instanceof PunctuateOperation) return Shape.MERGE;
        return Shape.OTHER;
    }

    // Finds the joins of a stream with a stream that a pipeline saved with as:
    private void collectJoins(PipelineDefinition pipeline) {
        final var operations = new ArrayList<>(pipeline.chain());
        if (pipeline.sink() != null) operations.add(pipeline.sink());
        for (final var step : operations) {
            if (step instanceof BranchOperation branch) {
                branch.branches().forEach(definition -> collectJoins(definition.pipeline()));
            }
            final String other = switch (step) {
                case JoinWithStreamOperation join -> join.joinInput().name();
                case LeftJoinWithStreamOperation join -> join.joinInput().name();
                case OuterJoinWithStreamOperation join -> join.joinInput().name();
                default -> null;
            };
            if (other != null) {
                joinsByStream.computeIfAbsent(other, _ -> new ArrayList<>()).add((BaseOperation) step);
            }
        }
    }
}
