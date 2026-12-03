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
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.extension.ExtendWith;

import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Python dicts made from structs hold only the fields of the struct, without {@code @type} or {@code @schema}
 * keys. This covers the record metadata, a record value with a schema and a windowed key read from a window store.
 */
@ExtendWith(KSMLTestExtension.class)
@SuppressWarnings("java:S2187")
class KSMLPythonDictKeysTest {

    @KSMLTopic(topic = "ksml_sensordata_avro", valueSerde = KSMLTopic.SerdeType.AVRO)
    TestInputTopic<String, GenericRecord> input;

    @KSMLTopic(topic = "dict_keys_output")
    TestOutputTopic<String, String> output;

    @KSMLTest(topology = "pipelines/test-python-dict-keys.yaml", schemaDirectory = "schemas")
    @DisplayName("Python dicts of metadata, an Avro value and a window store key have no @type or @schema")
    void dictsHoldOnlyFields() {
        final var sensorData = SensorData.builder()
                .name("sensor1")
                .owner("Alice")
                .color("blue")
                .city("Amsterdam")
                .build();

        input.pipeInput("key1", sensorData.toRecord());

        final var result = output.readRecord();
        final var metadataKeys = new String(result.headers().lastHeader("metadata_keys").value(), StandardCharsets.UTF_8);

        assertThat(metadataKeys).contains("timestamp").doesNotContain("@type", "@schema");
        assertThat(result.value()).contains("name").doesNotContain("@type", "@schema");
        assertThat(output.isEmpty()).isTrue();
    }
}
