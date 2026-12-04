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

import io.axual.ksml.testutil.KSMLTest;
import io.axual.ksml.testutil.KSMLTestExtension;
import io.axual.ksml.testutil.KSMLTopic;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.extension.ExtendWith;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

/** Windowed operations without a store count in the window and session stores that KSML generates (AXPD-12452). */
@ExtendWith(KSMLTestExtension.class)
@SuppressWarnings("java:S2187")
class KSMLGeneratedWindowStoreTest {
    @KSMLTopic(topic = "input_topic", valueSerde = KSMLTopic.SerdeType.LONG)
    TestInputTopic<String, Long> input;

    @KSMLTopic(topic = "tumbling_output_topic", valueSerde = KSMLTopic.SerdeType.LONG)
    TestOutputTopic<String, Long> tumblingOutput;

    @KSMLTopic(topic = "session_output_topic", valueSerde = KSMLTopic.SerdeType.LONG)
    TestOutputTopic<String, Long> sessionOutput;

    @KSMLTest(topology = "pipelines/test-generated-window-stores.yaml")
    @DisplayName("count in tumbling windows and in sessions without a declared store")
    void countWithoutStore() {
        final var start = Instant.ofEpochMilli(60_000);
        input.pipeInput("key1", 1L, start);
        input.pipeInput("key1", 1L, start.plusSeconds(30));
        input.pipeInput("key1", 1L, start.plusSeconds(60));
        input.pipeInput("key1", 1L, start.plusSeconds(65));
        // Late for the first window, but within its grace period, so the store must still keep that window
        input.pipeInput("key1", 1L, start.plusSeconds(50));

        assertThat(tumblingOutput.readKeyValuesToMap())
                .containsEntry("key1@60000", 3L)
                .containsEntry("key1@120000", 2L);
        assertThat(sessionOutput.readKeyValuesToMap())
                .containsEntry("key1@60000", 5L);
    }
}
