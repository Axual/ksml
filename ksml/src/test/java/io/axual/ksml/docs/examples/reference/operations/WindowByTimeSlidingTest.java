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

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

// The sliding windowByTime example from the operation reference: login failures that are at most 30 seconds apart
@ExtendWith(KSMLTestExtension.class)
class WindowByTimeSlidingTest {

    private static final String TOPOLOGY = "docs-examples/reference/operations/windowbytime-sliding-processor.yaml";
    private static final Instant START = Instant.parse("2026-01-01T12:00:00Z");
    private static final String FAILURE = "{\"reason\": \"wrong password\"}";

    @KSMLTopic(topic = "login_failures")
    TestInputTopic<String, String> failures;

    @KSMLTopic(topic = "login_failure_counts", valueSerde = KSMLTopic.SerdeType.LONG)
    TestOutputTopic<String, Long> counts;

    @KSMLTest(topology = TOPOLOGY)
    @DisplayName("failures 10 seconds apart are counted together, a failure 2 minutes later starts again")
    void testFailuresCloseTogether() {
        failures.pipeInput("alice", FAILURE, START);
        failures.pipeInput("alice", FAILURE, START.plusSeconds(10));
        assertThat(counts.readValuesToList()).contains(2L).doesNotContain(3L);

        failures.pipeInput("alice", FAILURE, START.plusSeconds(120));
        assertThat(counts.readValuesToList()).containsExactly(1L);
    }

    @KSMLTest(topology = TOPOLOGY)
    @DisplayName("failures 30 seconds apart are counted together, failures 31 seconds apart are not")
    void testTimeDifferenceLimit() {
        failures.pipeInput("alice", FAILURE, START);
        failures.pipeInput("alice", FAILURE, START.plusSeconds(30));
        assertThat(counts.readValuesToList()).contains(2L);

        failures.pipeInput("bob", FAILURE, START.plusSeconds(100));
        failures.pipeInput("bob", FAILURE, START.plusSeconds(131));
        assertThat(counts.readValuesToList()).isNotEmpty().containsOnly(1L);
    }

    @KSMLTest(topology = TOPOLOGY)
    @DisplayName("a late failure is still counted within the grace of 5 seconds")
    void testLateFailureWithinGrace() {
        failures.pipeInput("alice", FAILURE, START);
        // Moves the stream time 2 seconds past the late failure below
        failures.pipeInput("bob", FAILURE, START.plusSeconds(12));
        failures.pipeInput("alice", FAILURE, START.plusSeconds(10));
        assertThat(counts.readValuesToList()).contains(2L);
    }
}
