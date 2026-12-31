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

import static org.assertj.core.api.Assertions.assertThat;

// The convertKeyValue example from the operation reference: a JSON key and value converted to strings in one step
@ExtendWith(KSMLTestExtension.class)
class ConvertKeyValueTest {

    private static final String TOPOLOGY = "docs-examples/reference/operations/convertkeyvalue-processor.yaml";

    private final ObjectMapper objectMapper = new ObjectMapper();

    @KSMLTopic(topic = "sensor_readings_json")
    TestInputTopic<String, String> readings;

    @KSMLTopic(topic = "sensor_readings_text")
    TestOutputTopic<String, String> textReadings;

    @KSMLTest(topology = TOPOLOGY)
    @DisplayName("the JSON key and value are written as strings that hold the same JSON")
    void testKeyAndValueConvertedToStrings() {
        readings.pipeInput("{\"building\": \"hq\", \"sensor\": \"s1\"}", "{\"temperature\": 21.5}");

        final var result = textReadings.readKeyValue();
        final var key = objectMapper.readTree(result.key);
        assertThat(key.get("building").asString()).isEqualTo("hq");
        assertThat(key.get("sensor").asString()).isEqualTo("s1");
        assertThat(objectMapper.readTree(result.value).get("temperature").asDouble()).isEqualTo(21.5);
    }
}
