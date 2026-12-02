package io.axual.ksml.testutil;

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

import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.TopologyConfig;
import org.apache.kafka.streams.TopologyDescription;
import org.apache.kafka.streams.errors.TopologyException;

import java.util.HashSet;
import java.util.Properties;
import java.util.regex.Pattern;

/**
 * Creates the {@link StreamsBuilder} for topologies that KSML generates in tests. It sets
 * {@code ensure.explicit.internal.resource.naming}, so building fails when Kafka Streams has to make up the name of a
 * store, changelog or repartition topic: KSML must name them all, or they move when a pipeline is added.
 * <p>
 * Some generated names are allowed: the store that Kafka Streams adds to a table without a {@code store} when a join
 * or {@code groupBy} needs it ({@code <topic>-STATE-STORE-<n>}), and the store of a {@code toTable} or a foreign-key
 * join without {@code store} ({@code KSTREAM-TOTABLE-STATE-STORE-<n>}, {@code KTABLE-FK-JOIN-OUTPUT-STATE-STORE-<n>}),
 * with their changelogs. KSML can not name them without materializing the table, which changes the output of a
 * {@code filter} on it (parity finding F16). Kafka Streams reports the last two also when it does not build them, and
 * KSML fails when it does (see {@code GeneratedNames.checkUnnamedTableStores}). Kafka Streams can not allow exceptions
 * to its check, so this builder removes these names from its error.
 */
public final class TestStreamsBuilder extends StreamsBuilder {
    // The lines of the Kafka Streams error, see InternalTopologyBuilder.checkUnprovidedNames
    private static final Pattern UNNAMED_LINE = Pattern.compile("Following .+? has not been named: (.*)");
    private static final Pattern STEP_TABLE_STORE = Pattern.compile("(KSTREAM-TOTABLE|KTABLE-FK-JOIN-OUTPUT)-STATE-STORE-\\d{10}(-changelog)?");

    private TestStreamsBuilder(TopologyConfig config) {
        super(config);
    }

    public static StreamsBuilder create() {
        return create(new Properties());
    }

    /**
     * @param config extra Kafka Streams settings that are read when the topology is built
     */
    public static StreamsBuilder create(Properties config) {
        final var props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "ksml-test");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");
        props.putAll(config);
        props.put(StreamsConfig.ENSURE_EXPLICIT_INTERNAL_RESOURCE_NAMING_CONFIG, true);
        return new TestStreamsBuilder(new TopologyConfig(new StreamsConfig(props)));
    }

    @Override
    public synchronized Topology build() {
        return build(null);
    }

    @Override
    public synchronized Topology build(Properties props) {
        try {
            return super.build(props);
        } catch (TopologyException e) {
            // Kafka Streams checks the names last, so the topology is complete
            final var description = topology.describe();
            var namingError = false;
            for (final var line : e.getMessage().lines().toList()) {
                final var matcher = UNNAMED_LINE.matcher(line.trim());
                if (!matcher.find()) continue;
                namingError = true;
                for (final var name : matcher.group(1).split(",\\s*")) {
                    if (!STEP_TABLE_STORE.matcher(name).matches() && !isTableStoreName(name, description)) throw e;
                }
            }
            if (!namingError) throw e;
            return topology;
        }
    }

    // Kafka Streams names the store of a table without a store "<topic>-STATE-STORE-<n>" when it builds the table, and
    // reports it with its changelog also when no operation needs the store
    private static boolean isTableStoreName(String name, TopologyDescription description) {
        final var sourceTopics = new HashSet<String>();
        description.subtopologies().forEach(subtopology -> subtopology.nodes().forEach(node -> {
            if (node instanceof TopologyDescription.Source source && source.topicSet() != null) sourceTopics.addAll(source.topicSet());
        }));
        return sourceTopics.stream().anyMatch(topic -> name.matches(Pattern.quote(topic) + "-STATE-STORE-\\d{10}(-changelog)?"));
    }
}
