package io.axual.ksml.operation;

/*-
 * ========================LICENSE_START=================================
 * KSML
 * %%
 * Copyright (C) 2021 - 2024 Axual B.V.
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

import io.axual.ksml.testutil.KSMLDriver;
import io.axual.ksml.testutil.KSMLTest;
import io.axual.ksml.testutil.KSMLTestExtension;
import io.axual.ksml.testutil.KSMLTopic;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.extension.ExtendWith;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A source table without a declared store is not materialized by KSML, the same as Kafka Streams. So it has
 * no state store named after its topic; Kafka Streams materializes the table itself only where an operation
 * needs it (here a stream-table join). A globalTable without a declared store still gets a store, because
 * Kafka Streams always materializes a GlobalKTable. That store stays in memory and has no changelog topic,
 * so the Kafka Streams declared-store defaults (AXPD-12445) do not apply to it.
 */
@ExtendWith(KSMLTestExtension.class)
@SuppressWarnings("java:S2187")
public class KSMLImplicitTableStoreTest {

    @KSMLTopic(topic = "orderNotes")
    TestInputTopic<String, String> orderNotes;

    @KSMLTopic(topic = "customers")
    TestInputTopic<String, String> customers;

    @KSMLDriver
    TopologyTestDriver topologyTestDriver;

    @KSMLTest(topology = "pipelines/test-join-globaltable-keys.yaml")
    @DisplayName("a source table without a store is not materialized, a globalTable store stays in memory and unlogged")
    void tableWithoutStoreIsNotMaterializedGlobalTableStoreStaysInMemory() {
        orderNotes.pipeInput("o1", "note");
        customers.pipeInput("c1", "customer");

        // The source table is not materialized by KSML, so there is no store named after its topic. Kafka
        // Streams materializes it itself for the stream-table join, under its own internal name and, like any
        // Kafka Streams join table, with a changelog topic.
        assertThat(topologyTestDriver.getAllStateStores()).doesNotContainKey("orderNotes");
        // The globalTable still gets an in-memory store, with no changelog topic (global tables never log).
        assertThat(topologyTestDriver.getAllStateStores().get("customers").persistent()).isFalse();
        assertThat(topologyTestDriver.producedTopicNames())
                .noneMatch(topic -> topic.contains("customers") && topic.endsWith("-changelog"));
    }
}
