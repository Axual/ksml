package io.axual.ksml.docs.examples.reference.data_types;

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

import static org.assertj.core.api.Assertions.assertThat;

// The list() and tuple() example from the data types reference
@ExtendWith(KSMLTestExtension.class)
class ListTupleTest {

    private static final String TOPOLOGY = "docs-examples/reference/data-types/list-tuple-processor.yaml";

    @KSMLTopic(topic = "student_records")
    TestInputTopic<String, String> students;

    @KSMLTopic(topic = "processed_grades")
    TestOutputTopic<String, String> grades;

    @KSMLTopic(topic = "processed_locations")
    TestOutputTopic<String, String> locations;

    @KSMLTest(topology = TOPOLOGY)
    @DisplayName("a list(int) and a tuple(double, double, string) are written as JSON arrays")
    void testListAndTupleWrittenAsJsonArrays() {
        students.pipeInput("s1", "{\"grades\": [80, 97], \"coordinates\": [40.3, -164.5]}");
        students.pipeInput("s2", "{\"grades\": [90], \"coordinates\": [-12.5, 30.25]}");

        assertThat(grades.readValuesToList()).containsExactly("[85]", "[95]");
        assertThat(locations.readValuesToList()).containsExactly("[40.3,-164.5,\"Northern\"]", "[-12.5,30.25,\"Southern\"]");
    }
}
