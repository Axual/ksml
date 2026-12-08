package io.axual.ksml.generator;

/*-
 * ========================LICENSE_START=================================
 * KSML
 * %%
 * Copyright (C) 2021 - 2023 Axual B.V.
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

import com.google.common.collect.ImmutableMap;
import io.axual.ksml.definition.GlobalTableDefinition;
import io.axual.ksml.definition.TableDefinition;
import io.axual.ksml.definition.TopicDefinition;
import io.axual.ksml.dsl.KSMLDSL;
import io.axual.ksml.exception.TopologyException;
import io.axual.ksml.metric.MetricTag;
import io.axual.ksml.metric.MetricTags;
import io.axual.ksml.metric.ProcessorNodeLabels;
import lombok.Getter;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class TopologyResources extends TopologyBaseResources {
    // Where an "as" name must be saved to be found, used in error messages
    public static final String SAVED_EARLIER = "in a pipeline defined before this one, in the same definition file";

    // All registered KStreams, KTables and KGlobalTables
    private final Map<String, TopicDefinition> topics = new HashMap<>();
    // All registered operation names
    private final Set<String> operationNames = new HashSet<>();
    // The namespace, pipeline and branches of each operation, for the labels of the metrics of its processor nodes
    private final Map<String, ProcessorNodeLabels.Labels> operationLabels = new HashMap<>();
    // Number of operations with a store per pipeline, branches and type, for their names
    private final Map<List<String>, Integer> storeOperationCounts = new HashMap<>();
    // Names of operations with a store, generated or from name:, which may not get a suffix to make them unique
    private final Set<String> storeOperationNames = new HashSet<>();
    // The operations with a store or an internal topic, for the names logged at startup and the name length check
    @Getter
    private final StoreOperationIndex storeOperationIndex = new StoreOperationIndex();
    // Saved result names ("as" or the name of a pipeline without a sink), mapped to where they are saved
    private final Map<String, String> savedNames = new HashMap<>();

    public TopologyResources(String namespace) {
        super(namespace);
    }

    public void register(String name, TopicDefinition def) {
        if (topics.containsKey(name)) {
            throw new TopologyException("Topic definition must be unique: " + name);
        }
        topics.put(name, def);
    }

    public TopicDefinition topic(String name) {
        return topics.get(name);
    }

    public Map<String, TopicDefinition> topics() {
        return ImmutableMap.copyOf(topics);
    }

    // The section that defines the name, or null if it is not defined
    public String sectionOf(String name) {
        final var topic = topic(name);
        return switch (topic) {
            case null -> null;
            case TableDefinition _ -> KSMLDSL.TABLES;
            case GlobalTableDefinition _ -> KSMLDSL.GLOBAL_TABLES;
            default -> KSMLDSL.STREAMS;
        };
    }

    public void registerSavedName(String name, MetricTags tags) {
        savedNames.put(name, pipelineOf(tags));
    }

    // The names of all operations, which Kafka Streams uses for processors, stores and internal topics
    public Set<String> operationNames() {
        return Collections.unmodifiableSet(operationNames);
    }

    public void addOperationNames(Set<String> names) {
        operationNames.addAll(names);
    }

    // The namespace, pipeline and branches of each operation, by operation name
    public Map<String, ProcessorNodeLabels.Labels> operationLabels() {
        return Collections.unmodifiableMap(operationLabels);
    }

    public void addOperationLabels(Map<String, ProcessorNodeLabels.Labels> labels) {
        operationLabels.putAll(labels);
    }

    private String addOperationLabels(String name, MetricTags tags) {
        String pipeline = null;
        final var branches = new ArrayList<MetricTag>();
        for (final var tag : tags) {
            if (tag.key().equals(KSMLDSL.PIPELINE)) pipeline = tag.value();
            if (isBranchTag(tag.key())) branches.add(tag);
        }
        operationLabels.put(name, new ProcessorNodeLabels.Labels(namespace(), pipeline, branches));
        return name;
    }

    public boolean isSavedName(String name) {
        return savedNames.containsKey(name);
    }

    // Where the result under the name is saved, for example: pipeline "orders" (branch2), or null
    public String pipelineSaving(String name) {
        return savedNames.get(name);
    }

    // For example: pipeline "orders", or pipeline "orders" (branch2, branch1) for branch 1 inside branch 2
    public static String pipelineOf(MetricTags tags) {
        String pipeline = null;
        final var branches = new ArrayList<String>();
        for (final var tag : tags) {
            // The pipelines map and branches tag their nodes with these keys
            if (tag.key().equals(KSMLDSL.PIPELINE)) pipeline = tag.value();
            if (isBranchTag(tag.key())) branches.add(tag.value());
        }
        if (pipeline == null) return "an earlier pipeline";
        return "pipeline \"" + pipeline + "\"" + (branches.isEmpty() ? "" : " (" + String.join(", ", branches) + ")");
    }

    // A nested branch has the key "branch_2", "branch_3" and so on
    static boolean isBranchTag(String key) {
        return key.equals(KSMLDSL.Operations.BRANCH) || key.startsWith(KSMLDSL.Operations.BRANCH + "_");
    }

    public String getUniqueOperationName(MetricTags tags) {
        final var basename = String.join("_", tags.stream().map(MetricTag::value).toArray(String[]::new));
        return addOperationLabels(getUniqueOperationNameInternal(basename), tags);
    }

    public String getUniqueOperationName(String name, MetricTags tags) {
        return addOperationLabels(getUniqueOperationNameInternal(namespace() + "_" + name), tags);
    }

    // For example myapp_count_clicks_count, or myapp_count_clicks_count_2 for the second count, and
    // myapp_count_clicks_branch1_branch2_count in branch 2 inside branch 1. Stores and internal
    // topics are named after it, so it leaves out the step and stays the same when a step or pipeline is added.
    public String getStoreOperationName(MetricTags tags, String type) {
        final var parts = new ArrayList<String>();
        parts.add(namespace());
        for (final var tag : tags) {
            if (tag.key().equals(KSMLDSL.PIPELINE) || isBranchTag(tag.key())) parts.add(tag.value());
        }
        parts.add(type);
        // Count by the parts, so pipeline "a_branch1" and branch1 of pipeline "a" collide instead of counting on
        final int count = storeOperationCounts.merge(List.copyOf(parts), 1, Integer::sum);
        final var basename = String.join("_", parts);
        final var name = count == 1 ? basename : basename + "_" + count;
        // A suffix would make the name depend on the order of the pipelines again
        if (operationNames.contains(name)) throw storeOperationNameCollision(name);
        operationNames.add(name);
        storeOperationNames.add(name);
        storeOperationIndex.addOperation(name, name.substring(namespace().length() + 1), type, tags, true);
        return addOperationLabels(name, tags);
    }

    // The name: of an operation with a store. A suffix would make its stores and topics depend on the order of the
    // pipelines, so a name that is already used fails.
    public String getExactStoreOperationName(String name, MetricTags tags) {
        final var result = namespace() + "_" + name;
        if (operationNames.contains(result)) throw storeOperationNameCollision(result);
        operationNames.add(result);
        storeOperationNames.add(result);
        return addOperationLabels(result, tags);
    }

    private static TopologyException storeOperationNameCollision(String name) {
        return new TopologyException("Operation name \"" + name + "\" is already used, and it is the name of an operation with a store."
                + " Kafka Streams names stores and internal topics after it, so it can't get a suffix. Set a different name: on one of the operations.");
    }

    private String getUniqueOperationNameInternal(final String basename) {
        if (storeOperationNames.contains(basename)) throw storeOperationNameCollision(basename);
        if (!operationNames.contains(basename)) {
            operationNames.add(basename);
            return basename;
        }
        int index = 1;
        while (true) {
            var postfix = "" + index;
            // Pad with leading zeros unless the number gets bigger than 1000
            if (postfix.length() < 3) postfix = ("000" + postfix).substring(postfix.length());
            final var name = basename + "_" + postfix;
            if (!operationNames.contains(name)) {
                operationNames.add(name);
                return name;
            }
            index++;
        }
    }
}
