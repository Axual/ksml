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
import io.axual.ksml.operation.ToTableOperation;
import io.axual.ksml.stream.KStreamWrapper;
import io.axual.ksml.stream.StreamWrapper;
import io.axual.ksml.type.UserType;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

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

    // The Protobuf sides of the repartition topics of one operation. The right side is the other stream of a join
    private record Repartition(boolean key, boolean value, boolean rightKey) {
    }

    private record Sides(boolean key, boolean value) {
    }

    private static final String CHANGELOG_SUFFIX = "-changelog";
    private static final String REPARTITION_SUFFIX = "-repartition";
    private static final String RIGHT_REPARTITION_SUFFIX = "-right-repartition";

    // By operation name
    private final Map<String, Repartition> repartitions = new HashMap<>();
    // By store name. A stream join store must have the value type of the join result, but keeps the values of its side
    private final Map<String, Sides> streamJoinStores = new HashMap<>();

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
            case GroupByOperation _ -> new Repartition(isProtobuf(result.keyType().userType()), streamInput && isProtobuf(result.valueType().userType()), false);
            case RepartitionOperation _ -> new Repartition(isProtobuf(result.keyType().userType()), isProtobuf(result.valueType().userType()), false);
            case GroupByKeyOperation _, ToTableOperation _, JoinWithTableOperation _, LeftJoinWithTableOperation _ ->
                    streamInput ? new Repartition(isProtobuf(input.keyType().userType()), false, false) : null;
            case JoinWithStreamOperation _, LeftJoinWithStreamOperation _, OuterJoinWithStreamOperation _ ->
                    new Repartition(isProtobuf(input.keyType().userType()), false, otherInput != null && isProtobuf(otherInput.keyType().userType()));
            default -> null;
        };
        if (repartition != null) repartitions.put(operationName, repartition);
        if (operation instanceof DualStoreOperation join && otherInput != null) {
            if (join.thisJoinStore() != null) streamJoinStores.put(join.thisJoinStore().name(), sidesOf(input));
            if (join.otherJoinStore() != null) streamJoinStores.put(join.otherJoinStore().name(), sidesOf(otherInput));
        }
    }

    public void addAll(ProtobufInternalTopics other) {
        repartitions.putAll(other.repartitions);
        streamJoinStores.putAll(other.streamJoinStores);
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
        final var prefix = applicationId + "-";
        final var result = new ArrayList<Topic>();
        for (final var internalTopic : internalTopics) {
            final var name = internalTopic.name();
            if (!name.startsWith(prefix)) continue;
            final var shortName = name.substring(prefix.length());
            var key = false;
            var value = false;
            if (shortName.endsWith(CHANGELOG_SUFFIX)) {
                final var storeName = shortName.substring(0, shortName.length() - CHANGELOG_SUFFIX.length());
                final var joinStore = streamJoinStores.get(storeName);
                final var store = stores.get(storeName);
                if (joinStore != null) {
                    key = joinStore.key();
                    value = joinStore.value();
                } else if (store != null) {
                    key = isProtobuf(store.keyType());
                    value = isProtobuf(store.valueType());
                }
            } else if (shortName.endsWith(REPARTITION_SUFFIX)) {
                final var owner = index.ownerOf(shortName);
                final var repartition = owner != null ? repartitions.get(owner.operation().name()) : null;
                if (repartition != null) {
                    final var right = shortName.endsWith(RIGHT_REPARTITION_SUFFIX);
                    key = right ? repartition.rightKey() : repartition.key();
                    value = !right && repartition.value();
                }
            }
            if (key || value) result.add(new Topic(name, key, value));
        }
        return List.copyOf(result);
    }

    private static Sides sidesOf(StreamWrapper stream) {
        return new Sides(isProtobuf(stream.keyType().userType()), isProtobuf(stream.valueType().userType()));
    }

    private static boolean isProtobuf(UserType type) {
        return type != null && type.dataType() instanceof StructType struct && struct.schema() instanceof ProtobufStructSchema;
    }
}
