package io.axual.ksml.testrunner;

/*-
 * ========================LICENSE_START=================================
 * KSML Test Runner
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

import io.axual.ksml.execution.ExecutionContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TestExecutionContextTest {
    private final TestExecutionContext context = new TestExecutionContext();

    @AfterEach
    void cleanup() {
        context.cleanup();
    }

    private String schemaDirectory() {
        var url = getClass().getClassLoader().getResource("schemas");
        return Path.of(url.getPath()).toString();
    }

    @Test
    void registersTheProtoOfEachStreamUnderTheSubjectOfItsTopic() throws Exception {
        context.setup(schemaDirectory(), Map.of(), Map.of(
                "apicurio_topic", new StreamDefinition("apicurio_topic", "string", "protobuf:SensorReading"),
                "confluent_topic", new StreamDefinition("confluent_topic", "protobuf_cf:SensorReading", "string")));

        var artifactIds = context.apicurioClient().artifactIds();
        assertTrue(artifactIds.contains("apicurio_topic-value"), artifactIds::toString);
        assertTrue(artifactIds.stream().anyMatch(id -> id.contains("unit.proto")), artifactIds::toString);

        var subjects = context.registryClient().getAllSubjects();
        assertTrue(subjects.contains("confluent_topic-key"), subjects::toString);
        assertTrue(subjects.stream().anyMatch(subject -> subject.contains("unit.proto")), subjects::toString);
        assertEquals(1, context.registryClient().getAllVersions("confluent_topic-key").size());
    }

    @Test
    void registersTheNotationsOfTheSuiteAndRemovesThemInCleanup() {
        context.setup(schemaDirectory(), Map.of("sensor_protobuf",
                new NotationDefinition(NotationDefinition.CONFLUENT_PROTOBUF, null, "fail", null)), Map.of());
        assertTrue(ExecutionContext.INSTANCE.notationLibrary().exists("sensor_protobuf"));
        for (var name : new String[]{"protobuf", "apicurio_protobuf", "protobuf_cf", "confluent_protobuf"}) {
            assertTrue(ExecutionContext.INSTANCE.notationLibrary().exists(name), name);
        }

        context.cleanup();
        assertFalse(ExecutionContext.INSTANCE.notationLibrary().exists("sensor_protobuf"));
    }

    @Test
    void refusesAStreamWhoseProtoIsMissing() {
        var streams = Map.of("t", new StreamDefinition("t", "string", "protobuf:NoSuchMessage"));
        var dir = schemaDirectory();
        var e = assertThrows(TestDefinitionException.class, () -> context.setup(dir, Map.of(), streams));
        assertTrue(e.getMessage().contains("Protobuf schema not found for stream"), e.getMessage());
        assertTrue(e.getMessage().contains("topic=t, type=protobuf:NoSuchMessage"), e.getMessage());
    }
}
