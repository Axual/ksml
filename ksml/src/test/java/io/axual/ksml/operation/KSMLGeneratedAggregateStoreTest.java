package io.axual.ksml.operation;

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

import io.axual.ksml.testutil.KSMLDriver;
import io.axual.ksml.testutil.KSMLTest;
import io.axual.ksml.testutil.KSMLTestExtension;
import io.axual.ksml.testutil.KSMLTopic;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.extension.ExtendWith;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

/** An aggregate without a store aggregates in the store that KSML generates for it. */
@ExtendWith(KSMLTestExtension.class)
@SuppressWarnings("java:S2187")
class KSMLGeneratedAggregateStoreTest {
    @KSMLDriver
    TopologyTestDriver driver;

    @KSMLTopic(topic = "input_topic", valueSerde = KSMLTopic.SerdeType.LONG)
    TestInputTopic<String, Long> input;

    @KSMLTopic(topic = "aggregate_output_topic", valueSerde = KSMLTopic.SerdeType.LONG)
    TestOutputTopic<String, Long> output;

    @KSMLTopic(topic = "tumbling_output_topic", valueSerde = KSMLTopic.SerdeType.LONG)
    TestOutputTopic<String, Long> tumblingOutput;

    @KSMLTopic(topic = "session_output_topic", valueSerde = KSMLTopic.SerdeType.LONG)
    TestOutputTopic<String, Long> sessionOutput;

    @KSMLTest(topology = "pipelines/test-generated-aggregate-stores.yaml")
    @DisplayName("aggregate without a store, also in time windows and sessions, uses stores named after the operation")
    void aggregateWithoutStore() {
        final var start = Instant.ofEpochMilli(60_000);
        input.pipeInput("key1", 1L, start);
        input.pipeInput("key1", 2L, start.plusSeconds(30));
        input.pipeInput("key1", 3L, start.plusSeconds(60));
        input.pipeInput("key1", 4L, start.plusSeconds(65));
        // Late for the first window, but within its grace period, so the store must still keep that window
        input.pipeInput("key1", 5L, start.plusSeconds(50));

        assertThat(output.readKeyValuesToMap()).containsEntry("key1", 15L);
        assertThat(tumblingOutput.readKeyValuesToMap())
                .containsEntry("key1@60000", 8L)
                .containsEntry("key1@120000", 7L);
        assertThat(sessionOutput.readKeyValuesToMap())
                .containsEntry("key1@60000", 15L);
        assertThat(driver.getAllStateStores()).containsKeys(
                "test_sum_all_aggregate", "test_sum_tumbling_aggregate", "test_sum_sessions_aggregate");
    }
}
