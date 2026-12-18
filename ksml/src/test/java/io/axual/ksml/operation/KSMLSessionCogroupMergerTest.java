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
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.junit.jupiter.api.extension.ExtendWith;

import java.time.Duration;
import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

@ExtendWith(KSMLTestExtension.class)
@SuppressWarnings("java:S2187")
class KSMLSessionCogroupMergerTest {

    @KSMLTopic(topic = "input_topic", valueSerde = KSMLTopic.SerdeType.LONG)
    TestInputTopic<String, Long> input;

    @KSMLTopic(topic = "output_topic", valueSerde = KSMLTopic.SerdeType.LONG)
    TestOutputTopic<String, Long> output;

    @KSMLTest(topology = "pipelines/test-session-cogroup-merger.yaml")
    void mergerJoinsTwoSessionsIntoOne() {
        final var start = Instant.parse("2025-01-01T10:00:00Z");

        // Two records more than the 1 minute gap apart make two sessions, each with count 1
        input.pipeInput("k1", 1L, start);
        input.pipeInput("k1", 1L, start.plus(Duration.ofMinutes(2)));
        // This record is within the gap of both sessions, so Kafka Streams merges them with the merger
        input.pipeInput("k1", 1L, start.plus(Duration.ofMinutes(1)));

        final KeyValue<String, Long> last = output.readKeyValuesToList().getLast();
        assertThat(last.key)
                .contains("\"startTime\":\"2025-01-01T10:00:00Z\"")
                .contains("\"endTime\":\"2025-01-01T10:02:00Z\"");
        assertThat(last.value).isEqualTo(3L);
    }
}
