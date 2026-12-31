package io.axual.ksml.docs.examples.reference.operations;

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
import tools.jackson.databind.ObjectMapper;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

// The suppress and toStream example from the operation reference: one final click count per user and window
@ExtendWith(KSMLTestExtension.class)
class SuppressTest {

    private static final String TOPOLOGY = "docs-examples/reference/operations/suppress-processor.yaml";
    private static final Instant WINDOW_START = Instant.parse("2026-01-01T12:00:00Z");
    private static final String CLICK = "{\"page\": \"home\"}";

    private final ObjectMapper objectMapper = new ObjectMapper();

    @KSMLTopic(topic = "page_clicks")
    TestInputTopic<String, String> clicks;

    @KSMLTopic(topic = "final_click_counts", valueSerde = KSMLTopic.SerdeType.LONG)
    TestOutputTopic<String, Long> finalCounts;

    @KSMLTest(topology = TOPOLOGY)
    @DisplayName("the count of a window is sent once, after the window and its grace period are over")
    void testOneFinalCountPerWindow() {
        clicks.pipeInput("alice", CLICK, WINDOW_START);
        clicks.pipeInput("alice", CLICK, WINDOW_START.plusSeconds(20));
        clicks.pipeInput("alice", CLICK, WINDOW_START.plusSeconds(40));
        // The window is still open, so suppress holds back the counts
        assertThat(finalCounts.isEmpty()).isTrue();

        // The window is over, but its grace of 10 seconds is not, so the count is still held back
        clicks.pipeInput("bob", CLICK, WINDOW_START.plusSeconds(65));
        assertThat(finalCounts.isEmpty()).isTrue();

        // A record after the end of the window plus the grace closes the window
        clicks.pipeInput("bob", CLICK, WINDOW_START.plusSeconds(71));

        final var result = finalCounts.readKeyValue();
        final var key = objectMapper.readTree(result.key);
        assertThat(key.get("key").asString()).isEqualTo("alice");
        assertThat(key.get("start").asLong()).isEqualTo(WINDOW_START.toEpochMilli());
        assertThat(result.value).isEqualTo(3L);
        assertThat(finalCounts.isEmpty()).isTrue();
    }
}
