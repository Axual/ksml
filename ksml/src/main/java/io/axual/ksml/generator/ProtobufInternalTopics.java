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

import com.google.protobuf.Descriptors.Descriptor;
import io.axual.ksml.data.notation.protobuf.ProtobufStructSchema;
import io.axual.ksml.data.type.StructType;
import io.axual.ksml.definition.StateStoreDefinition;
import io.axual.ksml.operation.DualStoreOperation;
import io.axual.ksml.operation.GroupByKeyOperation;
import io.axual.ksml.operation.GroupByOperation;
import io.axual.ksml.operation.JoinWithStreamOperation;
import io.axual.ksml.operation.JoinWithTableOperation;
import io.axual.ksml.operation.LeftJoinWithStreamOperation;
import io.axual.ksml.operation.LeftJoinWithTableOperation;
import io.axual.ksml.operation.OuterJoinWithStreamOperation;
import io.axual.ksml.operation.RepartitionOperation;
import io.axual.ksml.operation.StreamOperation;
import io.axual.ksml.operation.SuppressOperation;
import io.axual.ksml.operation.ToTableOperation;
import io.axual.ksml.stream.KStreamWrapper;
import io.axual.ksml.stream.StreamWrapper;
import io.axual.ksml.type.UserType;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * The internal topics with Protobuf data, and whether their keys or values start with Protobuf bytes. KSML 1.x wrote
 * Protobuf in these topics in the registry format, which this version can not read, so the runner checks them at
 * startup.
 */
public final class ProtobufInternalTopics {
    /**
     * An internal topic with Protobuf data.
     *
     * @param name          the full name, with the application id, without the prefix of an Axual topic pattern
     * @param protobufKey   whether the key of every record starts with the bytes of a Protobuf key
     * @param protobufValue whether the value of every record starts with the bytes of a Protobuf value
     */
    public record Topic(String name, boolean protobufKey, boolean protobufValue) {
    }

    /** Whether Protobuf state is kept in a store, in the buffer of a suppress or in a repartition topic. */
    public enum Kind {
        STORE, BUFFER, TOPIC
    }

    /**
     * Protobuf data that KSML keeps between starts: the data of a store, or the records of a repartition topic.
     *
     * @param kind  a store, a suppress buffer or a repartition topic
     * @param name  the store name, or the topic name without the application id. Both stay the same when a pipeline is added
     * @param topic the full name of its changelog or repartition topic, or null for a store without a changelog
     * @param key   the message of the keys, or null when the keys are not Protobuf
     * @param value the message of the values, or null when the values are not Protobuf
     */
    public record State(Kind kind, String name, String topic, Descriptor key, Descriptor value) {
    }

    // The Protobuf messages of the repartition topics of one operation. The right side is the other stream of a join
    private record Repartition(Descriptor key, Descriptor value, Descriptor rightKey) {
    }

    private record Sides(Descriptor key, Descriptor value) {
    }

    private static final String CHANGELOG_SUFFIX = "-changelog";
    private static final String REPARTITION_SUFFIX = "-repartition";
    private static final String RIGHT_REPARTITION_SUFFIX = "-right-repartition";

    // By operation name
    private final Map<String, Repartition> repartitions = new HashMap<>();
    // By store name. A stream join store must have the value type of the join result, but keeps the values of its side
    private final Map<String, Sides> streamJoinStores = new HashMap<>();
    // By store name. Kafka Streams names the buffer of a suppress "<operation>-store"
    private final Map<String, Sides> suppressBuffers = new HashMap<>();

    /**
     * Keeps the Protobuf sides of the repartition topics that the operation may make. With topology optimization,
     * Kafka Streams moves the repartition topic of groupByKey, toTable and joins up to the step that changed the key,
     * so their values can have another type. Only the key is known there.
     *
     * @param otherInput the other stream of a join, or null
     */
    public void addOperation(String operationName, StreamOperation operation, StreamWrapper input, StreamWrapper result, StreamWrapper otherInput) {
        final var streamInput = input instanceof KStreamWrapper;
        final Repartition repartition = switch (operation) {
            // A table groupBy writes old and new values together, so its values do not start with Protobuf bytes
            case GroupByOperation _ -> new Repartition(descriptorOf(result.keyType().userType()), streamInput ? descriptorOf(result.valueType().userType()) : null, null);
            case RepartitionOperation _ -> new Repartition(descriptorOf(result.keyType().userType()), descriptorOf(result.valueType().userType()), null);
            case GroupByKeyOperation _, ToTableOperation _, JoinWithTableOperation _, LeftJoinWithTableOperation _ ->
                    streamInput ? new Repartition(descriptorOf(input.keyType().userType()), null, null) : null;
            case JoinWithStreamOperation _, LeftJoinWithStreamOperation _, OuterJoinWithStreamOperation _ ->
                    new Repartition(descriptorOf(input.keyType().userType()), null, otherInput != null ? descriptorOf(otherInput.keyType().userType()) : null);
            default -> null;
        };
        if (repartition != null) repartitions.put(operationName, repartition);
        if (operation instanceof SuppressOperation) suppressBuffers.put(operationName + "-store", sidesOf(input));
        if (operation instanceof DualStoreOperation join && otherInput != null) {
            if (join.thisJoinStore() != null) streamJoinStores.put(join.thisJoinStore().name(), sidesOf(input));
            if (join.otherJoinStore() != null) streamJoinStores.put(join.otherJoinStore().name(), sidesOf(otherInput));
        }
    }

    public void addAll(ProtobufInternalTopics other) {
        repartitions.putAll(other.repartitions);
        streamJoinStores.putAll(other.streamJoinStores);
        suppressBuffers.putAll(other.suppressBuffers);
    }

    /**
     * The internal topics with a Protobuf key or value: the changelog topics of declared and generated stores, and the
     * repartition topics of the operations added before. The stores that Kafka Streams adds itself, like the shared
     * stores of joins, keep more than the record in their changelog, so they are left out.
     *
     * @param internalTopics the internal topics of the built topology ({@link InternalTopics#of})
     * @param stores         the stores of all definitions, by name
     */
    public List<Topic> topics(List<InternalTopics.Topic> internalTopics, String applicationId, Map<String, StateStoreDefinition> stores, StoreOperationIndex index) {
        return topicsOf(state(internalTopics, applicationId, stores, index, Set.of()));
    }

    /**
     * The internal topics of the Protobuf state that have one.
     *
     * @param state the Protobuf state, see {@link #state}
     */
    public static List<Topic> topicsOf(List<State> state) {
        // A suppress buffer keeps more than the record in its changelog
        return state.stream().filter(entry -> entry.topic() != null && entry.kind() != Kind.BUFFER)
                .map(entry -> new Topic(entry.topic(), entry.key() != null, entry.value() != null))
                .toList();
    }

    /**
     * The Protobuf state of the topology: the stores and repartition topics of {@link #topics}, the buffers of
     * suppress operations, and the persistent stores without a changelog, which keep their data in local files only.
     *
     * @param internalTopics      the internal topics of the built topology ({@link InternalTopics#of})
     * @param stores              the stores of all definitions, by name
     * @param localOnlyStores     the names of the persistent stores without a changelog topic
     */
    public List<State> state(List<InternalTopics.Topic> internalTopics, String applicationId, Map<String, StateStoreDefinition> stores,
                             StoreOperationIndex index, Set<String> localOnlyStores) {
        final var prefix = applicationId + "-";
        final var result = new ArrayList<State>();
        for (final var internalTopic : internalTopics) {
            final var name = internalTopic.name();
            if (!name.startsWith(prefix)) continue;
            final var shortName = name.substring(prefix.length());
            if (shortName.endsWith(CHANGELOG_SUFFIX)) {
                final var storeName = shortName.substring(0, shortName.length() - CHANGELOG_SUFFIX.length());
                final var buffer = suppressBuffers.get(storeName);
                final var sides = buffer != null ? buffer : storeSides(storeName, stores);
                if (sides != null) add(result, buffer != null ? Kind.BUFFER : Kind.STORE, storeName, name, sides.key(), sides.value());
            } else if (shortName.endsWith(REPARTITION_SUFFIX)) {
                final var owner = index.ownerOf(shortName);
                final var repartition = owner != null ? repartitions.get(owner.operation().name()) : null;
                if (repartition != null) {
                    final var right = shortName.endsWith(RIGHT_REPARTITION_SUFFIX);
                    add(result, Kind.TOPIC, shortName, name, right ? repartition.rightKey() : repartition.key(), right ? null : repartition.value());
                }
            }
        }
        for (final var storeName : localOnlyStores) {
            final var sides = storeSides(storeName, stores);
            if (sides != null) add(result, Kind.STORE, storeName, null, sides.key(), sides.value());
        }
        return List.copyOf(result);
    }

    private Sides storeSides(String storeName, Map<String, StateStoreDefinition> stores) {
        final var joinStore = streamJoinStores.get(storeName);
        if (joinStore != null) return joinStore;
        final var store = stores.get(storeName);
        return store != null ? new Sides(descriptorOf(store.keyType()), descriptorOf(store.valueType())) : null;
    }

    private static void add(List<State> result, Kind kind, String name, String topic, Descriptor key, Descriptor value) {
        if (key != null || value != null) result.add(new State(kind, name, topic, key, value));
    }

    private static Sides sidesOf(StreamWrapper stream) {
        return new Sides(descriptorOf(stream.keyType().userType()), descriptorOf(stream.valueType().userType()));
    }

    private static Descriptor descriptorOf(UserType type) {
        return type != null && type.dataType() instanceof StructType struct && struct.schema() instanceof ProtobufStructSchema schema
                ? schema.descriptor() : null;
    }
}
