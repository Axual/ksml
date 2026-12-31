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
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.extension.ExtendWith;

import static org.assertj.core.api.Assertions.assertThat;

// The toStream example from the operation reference: clicks per user and minute, written with a plain string key
@ExtendWith(KSMLTestExtension.class)
class ToStreamTest {

    @KSMLTopic(topic = "user_clicks")
    TestInputTopic<String, String> clicks;

    @KSMLTopic(topic = "clicks_per_minute", valueSerde = KSMLTopic.SerdeType.LONG)
    TestOutputTopic<String, Long> counts;

    @KSMLTest(topology = "docs-examples/reference/operations/tostream-processor.yaml")
    @DisplayName("the mapper turns the window key into the user and the window start")
    void testWindowKeyIsMappedToString() {
        clicks.pipeInput("alice", "{\"page\": \"home\"}", 1_000L);
        clicks.pipeInput("bob", "{\"page\": \"home\"}", 2_000L);
        clicks.pipeInput("alice", "{\"page\": \"products\"}", 59_999L);
        clicks.pipeInput("alice", "{\"page\": \"home\"}", 60_000L);

        assertThat(counts.readKeyValuesToList()).containsExactly(
                KeyValue.pair("alice@0", 1L),
                KeyValue.pair("bob@0", 1L),
                KeyValue.pair("alice@0", 2L),
                KeyValue.pair("alice@60000", 1L));
    }
}
