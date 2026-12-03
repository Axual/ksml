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
import lombok.extern.slf4j.Slf4j;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.extension.ExtendWith;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Test for the field modification example. Python code changes a field and deletes another one, and the
 * resultType of the function decides the schema of the output.
 */
@Slf4j
@ExtendWith({KSMLTestExtension.class})
@SuppressWarnings("java:S2187")
class KSMLFieldModificationTest {

    @KSMLTopic(topic = "ksml_sensordata_avro", valueSerde = KSMLTopic.SerdeType.AVRO)
    protected TestInputTopic<String, GenericRecord> inputTopic;

    @KSMLTopic(topic = "ksml_sensordata_modified", valueSerde = KSMLTopic.SerdeType.AVRO)
    protected TestOutputTopic<String, GenericRecord> outputTopic;

    @KSMLTest(topology = "pipelines/test-field-modification.yaml", schemaDirectory = "schemas")
    @DisplayName("Fields can be modified and removed, and the output has the schema of the resultType")
    void testFieldModification() {
        log.debug("testFieldModification()");

        // Create a sensor data record with all fields including "color"
        SensorData sensorData = SensorData.builder()
                .name("sensor1")
                .owner("Alice")
                .color("blue")
                .city("Amsterdam")
                .build();

        inputTopic.pipeInput("key1", sensorData.toRecord());

        // The pipeline should:
        // 1. Change owner to "Zack"
        // 2. Delete "color"; the resultType SensorDataNoColor has no "color" field
        assertThat(outputTopic.isEmpty()).as("Output topic should have a record").isFalse();

        GenericRecord outputRecord = outputTopic.readValue();

        // Verify owner was changed
        assertThat(outputRecord.get("owner").toString())
                .as("Owner should be changed to 'Zack'")
                .isEqualTo("Zack");

        // Verify the output schema has no "color" field
        assertThat(outputRecord.getSchema().getField("color"))
                .as("Color field should be removed from output schema")
                .isNull();

        // Verify other fields are preserved
        assertThat(outputRecord.get("name").toString()).isEqualTo("sensor1");
        assertThat(outputRecord.get("city").toString()).isEqualTo("Amsterdam");
    }
}
