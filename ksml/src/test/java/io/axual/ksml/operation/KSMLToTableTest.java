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

import static org.assertj.core.api.Assertions.assertThat;

@ExtendWith(KSMLTestExtension.class)
@SuppressWarnings("java:S2187")
class KSMLToTableTest {
    @KSMLTopic(topic = "input_topic")
    TestInputTopic<String, String> input;

    @KSMLTopic(topic = "output_topic")
    TestOutputTopic<String, String> output;

    @KSMLTest(topology = "pipelines/test-totable-after-selectkey.yaml")
    void toTableWithoutStoreAfterSelectKey() {
        input.pipeInput("old", "{\"id\":\"a\"}");

        assertThat(output.readKeyValuesToList())
                .containsExactly(KeyValue.pair("a", "{\"id\":\"a\"}"));
    }
}
