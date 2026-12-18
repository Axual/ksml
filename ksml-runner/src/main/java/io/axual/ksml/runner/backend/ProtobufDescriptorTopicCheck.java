package io.axual.ksml.runner.backend;

/*-
 * ========================LICENSE_START=================================
 * KSML Runner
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
import io.axual.ksml.data.notation.protobuf.ProtobufDescriptorBytes;
import io.axual.ksml.data.notation.protobuf.ProtobufDescriptorIds;
import io.axual.ksml.data.notation.protobuf.ProtobufWriterSchemaCompare;
import io.axual.ksml.exception.ExecutionException;
import io.axual.ksml.generator.ProtobufInternalTopics.Kind;
import io.axual.ksml.generator.ProtobufInternalTopics.State;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.regex.Pattern;

/**
 * Checks at startup, before Kafka Streams starts, that the local {@code .proto} files still read the Protobuf data
 * that KSML kept in its stores and repartition topics. KSML keeps each key and value descriptor that it used once,
 * in the compacted topic {@code <application id>-ksml-descriptors}. The record key names the store or topic, the
 * side and the descriptor id, so adding a pipeline keeps the entries valid.
 *
 * <p>Each stored descriptor of a store or topic is compared with the local one by the type rule of
 * {@link ProtobufWriterSchemaCompare}. An unsafe change stops the start. A field whose number got another name is
 * logged. A store without records in its changelog and without local data is empty, so its old entries are removed
 * and nothing is checked. A store without a changelog keeps its entries, because another instance can still have its
 * data. A new descriptor is written after the check.</p>
 */
@Slf4j
public final class ProtobufDescriptorTopicCheck {
    static final String TOPIC_SUFFIX = "-ksml-descriptors";
    private static final String KEY = "key";
    private static final String VALUE = "value";
    private static final Pattern ENTRY = Pattern.compile("(key|value)/([0-9a-f]{16})");

    /** The Kafka calls of the check. */
    public interface DescriptorTopic extends AutoCloseable {
        /** Creates the compacted descriptor topic when it does not exist. */
        void create(String topic);

        /** Reads the whole topic: the last value of each key, without the deleted keys. */
        Map<String, byte[]> read(String topic);

        /** Whether the topic exists and has records. */
        boolean hasRecords(String topic);

        /** Writes the records and waits until they are written. A null value deletes the key. */
        void write(String topic, Map<String, byte[]> records);

        @Override
        void close();
    }

    private record Side(String name, Descriptor local) {
    }

    private ProtobufDescriptorTopicCheck() {
    }

    /**
     * Runs the check.
     *
     * @param applicationId  the application id, which names the descriptor topic
     * @param state          the Protobuf state of the topology, see {@code TopologyGenerator#protobufState()}
     * @param topicFactory   creates the Kafka side, only when there is Protobuf state
     * @param hasLocalData  whether a store has data in its local files
     */
    public static void check(String applicationId, List<State> state, Supplier<DescriptorTopic> topicFactory, Predicate<String> hasLocalData) {
        if (state.isEmpty()) return;
        final var topic = applicationId + TOPIC_SUFFIX;
        try (var kafka = topicFactory.get()) {
            kafka.create(topic);
            final var stored = kafka.read(topic);
            final var writes = new LinkedHashMap<String, byte[]>();
            final var problems = new ArrayList<String>();
            final var localOnly = new ArrayList<String>();
            for (final var entry : state) {
                final var before = problems.size();
                check(entry, stored, kafka, topic, hasLocalData, writes, problems);
                if (problems.size() > before && entry.topic() == null) localOnly.add("'" + entry.name() + "'");
            }
            if (!problems.isEmpty()) {
                final var reset = localOnly.isEmpty() ? "" : " State store " + String.join(", ", localOnly)
                        + " has no changelog, so for a reset also delete the topic " + topic + ".";
                throw new ExecutionException("KSML can not start. " + String.join(" ", problems)
                        + " Deploy a .proto that reads this data, such as the last .proto that ran, or reset the application"
                        + " (the Kafka Streams application reset tool, and delete the local state) to start with empty state." + reset);
            }
            if (!writes.isEmpty()) kafka.write(topic, writes);
        }
    }

    private static void check(State state, Map<String, byte[]> stored, DescriptorTopic kafka, String topic, Predicate<String> hasLocalData,
                              Map<String, byte[]> writes, List<String> problems) {
        final var prefix = state.kind().name().toLowerCase(Locale.ROOT) + "/" + state.name() + "/";
        final var sides = new ArrayList<Side>();
        if (state.key() != null) sides.add(new Side(KEY, state.key()));
        if (state.value() != null) sides.add(new Side(VALUE, state.value()));
        final var localKeys = new HashMap<String, Descriptor>();
        sides.forEach(side -> localKeys.put(prefix + side.name() + "/" + ProtobufDescriptorIds.toHex(ProtobufDescriptorIds.keep(side.local())), side.local()));

        final var old = new TreeMap<String, byte[]>();
        stored.forEach((key, bytes) -> {
            if (key.startsWith(prefix) && !localKeys.containsKey(key)) old.put(key, bytes);
        });
        final var newSides = new HashSet<String>();
        localKeys.keySet().forEach(key -> {
            if (!stored.containsKey(key)) newSides.add(key.substring(prefix.length(), key.lastIndexOf('/')));
        });
        if (!old.isEmpty()) {
            if (state.kind() == Kind.STORE && state.topic() == null && !hasLocalData.test(state.name())) {
                // Another instance can have the data, so the entries stay and only a warning is given
                final var later = new ArrayList<String>();
                old.forEach((key, bytes) -> compare(state, key.substring(prefix.length()), bytes, newSides, later));
                if (later.isEmpty()) {
                    log.info("This instance has no local data of {}, so KSML does not check it", what(state));
                } else {
                    log.warn("This instance has no local data of {}, so it starts. An instance with local data of it will stop: {}"
                            + " After a reset, also delete the topic {}", what(state), String.join(" ", later), topic);
                }
            } else if (isEmpty(state, kafka, hasLocalData)) {
                log.info("{} is empty, so KSML removes its {} kept {}", capitalized(what(state)), old.size(), old.size() == 1 ? "descriptor" : "descriptors");
                old.keySet().forEach(key -> writes.put(key, null));
            } else {
                old.forEach((key, bytes) -> compare(state, key.substring(prefix.length()), bytes, newSides, problems));
            }
        }
        localKeys.forEach((key, descriptor) -> {
            if (!stored.containsKey(key)) writes.put(key, ProtobufDescriptorBytes.toBytes(descriptor));
        });
    }

    private static boolean isEmpty(State state, DescriptorTopic kafka, Predicate<String> hasLocalData) {
        if (state.topic() != null && kafka.hasRecords(state.topic())) return false;
        return state.kind() != Kind.STORE || !hasLocalData.test(state.name());
    }

    private static void compare(State state, String entry, byte[] bytes, Set<String> newSides, List<String> problems) {
        final var matcher = ENTRY.matcher(entry);
        if (!matcher.matches()) {
            problems.add("the descriptor topic has an entry '" + entry + "' for " + what(state) + " that KSML can not read.");
            return;
        }
        final var side = matcher.group(1);
        final var id = matcher.group(2);
        final var local = KEY.equals(side) ? state.key() : state.value();
        final var data = KEY.equals(side) ? "keys" : "values";
        final Descriptor old;
        try {
            old = ProtobufDescriptorBytes.fromBytes(bytes);
        } catch (IllegalArgumentException e) {
            problems.add("KSML can not read the descriptor " + id + " of the " + data + " of " + what(state) + ": " + e.getMessage() + ".");
            return;
        }
        if (local == null) {
            problems.add(capitalized(what(state)) + " holds " + data + " of " + old.getFullName() + " (descriptor " + id
                    + "), and the local definition does not read them as Protobuf.");
            return;
        }
        final var result = ProtobufWriterSchemaCompare.compareStored(old, local);
        if (result.difference() != null) {
            problems.add(capitalized(what(state)) + " holds " + data + " of " + old.getFullName() + " written with another .proto"
                    + " (descriptor " + id + "), and the local .proto reads them differently: [" + result.difference() + "].");
        } else if (!result.renamed().isEmpty() && newSides.contains(side)) {
            log.info("The local .proto gives fields of {} another name than the .proto that wrote its {} (descriptor {}): {}."
                    + " KSML reads them by number, so the data stays the same", what(state), data, id, result.renamed());
        }
    }

    private static String what(State state) {
        return switch (state.kind()) {
            case STORE -> "state store '" + state.name() + "'";
            case BUFFER -> "suppress buffer '" + state.name() + "'";
            case TOPIC -> "repartition topic '" + state.topic() + "'";
        };
    }

    private static String capitalized(String text) {
        return Character.toUpperCase(text.charAt(0)) + text.substring(1);
    }
}
