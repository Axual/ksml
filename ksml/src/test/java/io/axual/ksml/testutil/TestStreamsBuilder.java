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
import org.apache.kafka.streams.TopologyConfig;

import java.util.Properties;

/**
 * Creates the {@link StreamsBuilder} for topologies that KSML generates in tests. It sets
 * {@code ensure.explicit.internal.resource.naming}, so building fails when Kafka Streams has to make up the name of a
 * store, changelog or repartition topic: KSML must name them all, or they move when a pipeline is added.
 */
public final class TestStreamsBuilder {
    private TestStreamsBuilder() {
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
        return new StreamsBuilder(new TopologyConfig(new StreamsConfig(props)));
    }
}
