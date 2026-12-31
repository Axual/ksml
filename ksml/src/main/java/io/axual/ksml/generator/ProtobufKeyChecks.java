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

import io.axual.ksml.data.notation.protobuf.ProtobufStructSchema;
import io.axual.ksml.data.type.StructType;
import io.axual.ksml.definition.FunctionDefinition;
import io.axual.ksml.definition.GlobalTableDefinition;
import io.axual.ksml.definition.TableDefinition;
import io.axual.ksml.definition.TopicDefinition;
import io.axual.ksml.exception.TopologyException;
import io.axual.ksml.operation.BaseOperation;
import io.axual.ksml.operation.ConvertKeyOperation;
import io.axual.ksml.operation.ConvertKeyValueOperation;
import io.axual.ksml.operation.GroupByOperation;
import io.axual.ksml.operation.JoinOperation;
import io.axual.ksml.operation.PunctuateOperation;
import io.axual.ksml.operation.RepartitionOperation;
import io.axual.ksml.operation.StreamOperation;
import io.axual.ksml.operation.ToStreamOperation;
import io.axual.ksml.operation.TransformKeyOperation;
import io.axual.ksml.operation.TransformKeyValueOperation;
import io.axual.ksml.operation.TransformKeyValueToKeyValueListOperation;
import io.axual.ksml.stream.KStreamWrapper;
import io.axual.ksml.stream.StreamWrapper;
import io.axual.ksml.type.UserType;

import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;

/**
 * Stops a topology that joins Protobuf key bytes of two writers. KSML writes Protobuf keys to its internal topics and
 * stores with its own header, so they never equal the bytes that another app wrote to a source topic. Records of such
 * a join land on other partitions, or a store lookup misses, and most records would not join, without an error.
 *
 * <p>Each stream, table and global table of the topology gets the origin of its keys: read from a source topic, or
 * written by KSML after a step that changes or repartitions the key. A merged stream gets the origins of both inputs.</p>
 *
 * <p>A step that changes the key does not write the keys itself: Kafka Streams repartitions the stream at the next
 * join or aggregation. A merge with such a stream is repartitioned as a whole there, so KSML writes all its keys.</p>
 */
public final class ProtobufKeyChecks {
    // After these steps, and after a toStream with a mapper, Kafka Streams repartitions the stream at the next join or aggregation
    private static final List<Class<? extends StreamOperation>> REPARTITION_LATER_OPERATIONS = List.of(
            TransformKeyOperation.class, TransformKeyValueOperation.class, TransformKeyValueToKeyValueListOperation.class,
            ConvertKeyOperation.class, ConvertKeyValueOperation.class, PunctuateOperation.class);
    private static final List<Class<? extends StreamOperation>> REPARTITION_NOW_OPERATIONS = List.of(
            GroupByOperation.class, RepartitionOperation.class);
    private static final String STORE_WAY_OUT = "Read '%s' as a stream, add a repartition step, then make it a table with toTable and logging: true.";
    private static final String GLOBAL_TABLE_WAY_OUT = "Copy the topic with a KSML pipeline that changes the key to a type that is not Protobuf, for example a string, and read the global table from the new topic.";

    private enum Kind {SOURCE_STREAM, SOURCE_TABLE, SOURCE_GLOBAL_TABLE, INTERNAL}

    // The input that the keys come from, and for keys that KSML writes, the step that changed or repartitioned them.
    // The repartition is pending when the next join or aggregation still has to do it.
    private record Origin(Kind kind, String input, String step, boolean pending) {
    }

    private final Map<StreamWrapper, List<Origin>> origins = new IdentityHashMap<>();
    private final TopologyResources resources;

    public ProtobufKeyChecks(TopologyResources resources) {
        this.resources = resources;
    }

    void source(TopicDefinition definition, StreamWrapper wrapper) {
        origins.putIfAbsent(wrapper, List.of(sourceOrigin(definition)));
    }

    /** Gives the result of a step the origin of its keys. */
    public void derive(StreamOperation operation, StreamWrapper input, StreamWrapper result) {
        if (result == null || origins.containsKey(result)) return;
        final var inputOrigins = origins.get(input);
        if (inputOrigins == null) return;
        final var repartitionLater = REPARTITION_LATER_OPERATIONS.stream().anyMatch(type -> type.isInstance(operation))
                || (operation instanceof ToStreamOperation toStream && toStream.changesKey());
        final var repartitionNow = REPARTITION_NOW_OPERATIONS.stream().anyMatch(type -> type.isInstance(operation));
        // A join repartitions its input, and a table or a grouped stream is repartitioned when it is built
        final var staysPending = result instanceof KStreamWrapper && !(operation instanceof JoinOperation<?>);
        origins.put(result, inputOrigins.stream().map(origin -> {
            if (repartitionLater || repartitionNow) return new Origin(Kind.INTERNAL, origin.input(), stepName(operation), repartitionLater);
            if (operation instanceof ToStreamOperation && origin.kind() == Kind.SOURCE_TABLE) return new Origin(Kind.SOURCE_STREAM, origin.input(), null, false);
            if (origin.pending() && !staysPending) return new Origin(origin.kind(), origin.input(), origin.step(), false);
            return origin;
        }).distinct().toList());
    }

    /** Adds the origins of the stream that a merge step merges in to the result of the merge. */
    public void merge(StreamWrapper mergedIn, StreamWrapper result) {
        final var mergedInOrigins = mergedIn != null ? origins.get(mergedIn) : null;
        if (result == null || mergedInOrigins == null) return;
        final var all = new ArrayList<>(origins.getOrDefault(result, List.of()));
        mergedInOrigins.stream().filter(origin -> !all.contains(origin)).forEach(all::add);
        // Kafka Streams repartitions the whole merged stream when one of its inputs waits for a repartition
        final var pending = all.stream().filter(Origin::pending).findFirst().orElse(null);
        if (pending == null) {
            origins.put(result, List.copyOf(all));
            return;
        }
        origins.put(result, all.stream()
                .map(origin -> origin.pending() ? origin : new Origin(Kind.INTERNAL, origin.input(), pending.step(), true))
                .distinct().toList());
    }

    /** Gives a stream the origin of the stream that it was split from. */
    public void copy(StreamWrapper from, StreamWrapper to) {
        final var fromOrigins = origins.get(from);
        if (fromOrigins != null) origins.putIfAbsent(to, fromOrigins);
    }

    /**
     * Throws when a join step joins Protobuf key bytes of two writers.
     *
     * @param operation the step
     * @param input     the input of the step
     * @param other     the input that the step joins with, or null when it is not built yet
     */
    public void checkJoin(StreamOperation operation, StreamWrapper input, StreamWrapper other) {
        if (!(operation instanceof JoinOperation<?> join)) return;
        final var joinInput = join.joinInput();
        final var left = new Side(origins.get(input), protobufMessage(input.keyType().userType()));
        final var otherOrigins = other != null ? origins.get(other) : null;
        final var right = new Side(otherOrigins != null || joinInput.definition() == null
                ? otherOrigins
                : List.of(sourceOrigin(joinInput.definition())),
                protobufMessage(other != null ? other.keyType().userType() : keyTypeOf(joinInput.definition())));
        final var joinName = stepName(operation);

        for (final var side : List.of(left, right)) {
            final var table = side.find(Kind.SOURCE_TABLE);
            if (table != null) {
                throw new TopologyException(("Join '%s' can not start: input '%s' is a table that reads Protobuf keys (%s) as another app wrote them, "
                        + "and KSML looks keys up in its store with its own key bytes. The key bytes differ as soon as one side changes the key schema, "
                        + "and then lookups miss without an error. " + STORE_WAY_OUT)
                        .formatted(joinName, table.input(), side.message, table.input()) + otherSideHint(side == left ? right : left));
            }
            final var globalTable = side.find(Kind.SOURCE_GLOBAL_TABLE);
            if (globalTable != null) {
                throw new TopologyException(("Join '%s' can not start: input '%s' is a global table that reads Protobuf keys (%s) as another app wrote them, "
                        + "and KSML looks keys up in its store with its own key bytes. The key bytes differ as soon as one side changes the key schema, "
                        + "and then lookups miss without an error. " + GLOBAL_TABLE_WAY_OUT)
                        .formatted(joinName, globalTable.input(), side.message));
            }
        }

        for (final var side : List.of(left, right)) checkMerge(joinName, side);

        if (join.foreignKeyJoin()) {
            for (final var side : List.of(left, right)) {
                final var source = side.find(Kind.SOURCE_STREAM);
                if (source != null) {
                    throw new TopologyException(("Join '%s' can not start: input '%s' reads Protobuf keys (%s) as another app wrote them, "
                            + "and the foreign key join sends these keys through its subscription topics, which KSML writes. "
                            + "The key bytes differ, so most records would not join. "
                            + "Read '%s' through a repartition step, then make it a table with toTable, or use a key that is not Protobuf.")
                            .formatted(joinName, source.input(), side.message, source.input()));
                }
            }
            return;
        }

        checkStreamJoin(joinName, left, right);
        checkStreamJoin(joinName, right, left);
    }

    // The way out of the table makes KSML write its keys, so a stream on the other side must be repartitioned as well
    private static String otherSideHint(Side otherSide) {
        final var source = otherSide.find(Kind.SOURCE_STREAM);
        return source != null ? " Read '%s' through a repartition step too.".formatted(source.input()) : "";
    }

    // A merged stream with keys of both writers can not join anything: one part of its records always misses
    private static void checkMerge(String joinName, Side side) {
        final var source = side.find(Kind.SOURCE_STREAM);
        final var internal = side.find(Kind.INTERNAL);
        if (source == null || internal == null) return;
        throw new TopologyException(("Join '%s' can not start: one of its inputs merges keys of two writers. "
                + "Input '%s' reads Protobuf keys (%s) as another app wrote them, "
                + "and input '%s' gets its keys through the repartition topic of step '%s', which KSML writes. "
                + "The merged stream has both kinds of key bytes, so most of its records would not join. "
                + "Add a repartition step after the merge, so that KSML writes all keys.")
                .formatted(joinName, source.input(), side.message, internal.input(), internal.step()));
    }

    private static void checkStreamJoin(String joinName, Side sourceSide, Side internalSide) {
        final var source = sourceSide.find(Kind.SOURCE_STREAM);
        final var internal = internalSide.find(Kind.INTERNAL);
        if (source == null || internal == null) return;
        throw new TopologyException(("Join '%s' can not start: input '%s' reads Protobuf keys (%s) as another app wrote them, "
                + "and input '%s' gets its keys through the repartition topic of step '%s', which KSML writes. "
                + "The key bytes of the two inputs differ, so most records would not join. "
                + "Read '%s' through a repartition step too, or use a key that is not Protobuf.")
                .formatted(joinName, source.input(), sourceSide.message, internal.input(), internal.step(), source.input()));
    }

    /** Throws when a function reads the store of a table or global table with Protobuf keys from a source topic. */
    public void checkStores(FunctionDefinition function) {
        if (function.storeNames().isEmpty()) return;
        resources.topics().forEach((name, topic) -> {
            final var message = protobufMessage(topic.keyType());
            if (message == null) return;
            if (topic instanceof TableDefinition table && readsStore(function, table.store() != null ? table.store().name() : null)) {
                throw new TopologyException(("Function '%s' can not start: it reads the store of table '%s', which reads Protobuf keys (%s) as another app wrote them. "
                        + "KSML looks keys up with its own key bytes, so get() can return None for a key that is in the table, without an error. " + STORE_WAY_OUT)
                        .formatted(function.name(), name, message, name));
            }
            if (topic instanceof GlobalTableDefinition globalTable && readsStore(function, globalTable.store() != null ? globalTable.store().name() : null)) {
                throw new TopologyException(("Function '%s' can not start: it reads the store of global table '%s', which reads Protobuf keys (%s) as another app wrote them. "
                        + "KSML looks keys up with its own key bytes, so get() can return None for a key that is in the table, without an error. " + GLOBAL_TABLE_WAY_OUT)
                        .formatted(function.name(), name, message));
            }
        });
    }

    private static boolean readsStore(FunctionDefinition function, String store) {
        return store != null && function.storeNames().contains(store);
    }

    private Origin sourceOrigin(TopicDefinition definition) {
        final var input = nameOf(definition);
        if (definition instanceof GlobalTableDefinition) return new Origin(Kind.SOURCE_GLOBAL_TABLE, input, null, false);
        if (definition instanceof TableDefinition) return new Origin(Kind.SOURCE_TABLE, input, null, false);
        return new Origin(Kind.SOURCE_STREAM, input, null, false);
    }

    // The name of the definition in streams:, tables: or globalTables:, or the topic of an inline definition
    private String nameOf(TopicDefinition definition) {
        for (final var entry : resources.topics().entrySet()) {
            if (entry.getValue() == definition) return entry.getKey();
        }
        return definition.topic();
    }

    private static UserType keyTypeOf(TopicDefinition definition) {
        return definition != null ? definition.keyType() : null;
    }

    private static String stepName(StreamOperation operation) {
        return operation instanceof BaseOperation base ? base.stepName() : operation.toString();
    }

    private static String protobufMessage(UserType type) {
        if (type != null && type.dataType() instanceof StructType struct && struct.schema() instanceof ProtobufStructSchema schema) {
            return schema.descriptor() != null ? schema.descriptor().getFullName() : schema.fullName();
        }
        return null;
    }

    // One input of a join, with the origins of its keys and the Protobuf message of its keys, or null when its keys are not Protobuf
    private record Side(List<Origin> origins, String message) {
        Origin find(Kind kind) {
            if (origins == null || message == null) return null;
            return origins.stream().filter(origin -> origin.kind() == kind).findFirst().orElse(null);
        }
    }
}
