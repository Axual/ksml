package io.axual.ksml.data.notation.protobuf;

/*-
 * ========================LICENSE_START=================================
 * KSML Data Library - PROTOBUF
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

import io.axual.ksml.data.exception.SchemaException;
import io.axual.ksml.data.schema.DataSchema;
import io.axual.ksml.data.schema.StructSchema;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ProtobufSchemaLookupTest {
    private static final String DIR = resourceDir();
    private final ProtobufSchemaLookup lookup = new ProtobufSchemaLookup();

    @Test
    void findsTheMessageWithTheNameOfTheFile() {
        final var schema = (ProtobufStructSchema) lookup.resolve(DIR, "sensor_data");

        assertThat(schema.fullName()).isEqualTo("io.example.sensor_data");
        assertThat(schema.descriptor().getFullName()).isEqualTo("io.example.sensor_data");
        assertThat(schema.field("name").schema()).isEqualTo(DataSchema.STRING_SCHEMA);
        assertThat(((StructSchema) schema.field("reading").schema()).fullName()).isEqualTo("io.example.sensor_data.Reading");
    }

    @Test
    void dropsLeadingPartsOfADottedNameToFindTheFile() {
        final var schema = (ProtobufStructSchema) lookup.resolve(DIR, "io.example.sensor_data");
        assertThat(schema.fullName()).isEqualTo("io.example.sensor_data");
    }

    @Test
    void givesTheSameSchemaForAMessageNamedInTwoWays() {
        final var first = (ProtobufStructSchema) lookup.resolve(DIR, "sensor_data");
        final var second = (ProtobufStructSchema) lookup.resolve(DIR, "io.example.sensor_data");

        assertThat(second).isSameAs(first);
        assertThat(second.descriptor()).isSameAs(first.descriptor());
    }

    @Test
    void parsesEachFileOnce(@TempDir Path dir) throws IOException {
        final var file = dir.resolve("Sensor.proto");
        Files.writeString(file, "syntax = \"proto3\"; message Sensor { string id = 1; }");
        final var sensor = lookup.resolve(dir.toString(), "Sensor");

        // A second parse of the file would fail now
        Files.writeString(file, "not a proto file");
        assertThat(lookup.resolve(dir.toString(), "Sensor")).isSameAs(sensor);
    }

    @Test
    void returnsNullWhenNoFileIsFound() {
        assertThat(lookup.resolve(DIR, "io.example.missing")).isNull();
    }

    @Test
    void failsWithTheListOfMessagesWhenTheMessageIsNotInTheFile() {
        assertThatThrownBy(() -> lookup.resolve(DIR, "two_messages"))
                .isInstanceOf(SchemaException.class)
                .hasMessageContaining("'two_messages' not found in two_messages.proto")
                .hasMessageContaining("io.example.First, io.example.Second");
    }

    @Test
    void failsForANestedMessage() {
        assertThatThrownBy(() -> lookup.resolve(DIR, "sensor_data.Reading"))
                .isInstanceOf(SchemaException.class)
                .hasMessageContaining("'sensor_data.Reading' (io.example.sensor_data.Reading in sensor_data.proto) is a nested message")
                .hasMessageContaining("comes in a later version");
    }

    @Test
    void failsForANestedMessageWithThePackageInTheName() {
        assertThatThrownBy(() -> lookup.resolve(DIR, "io.example.sensor_data.Reading"))
                .isInstanceOf(SchemaException.class)
                .hasMessageContaining("io.example.sensor_data.Reading in sensor_data.proto");
    }

    @Test
    void returnsNullWhenTheOuterMessageHasNoSuchNestedMessage() {
        assertThat(lookup.resolve(DIR, "sensor_data.Missing")).isNull();
    }

    @Test
    void treatsAnEmptyOrMissingDirectoryAsTheWorkingDirectory() {
        // The working directory of the test has no Protobuf files
        assertThat(lookup.resolve("", "sensor_data")).isNull();
        assertThat(lookup.resolve(null, "sensor_data")).isNull();
    }

    private static String resourceDir() {
        try {
            return Path.of(ProtobufSchemaLookupTest.class.getResource("/proto-lookup/sensor_data.proto").toURI()).getParent().toString();
        } catch (URISyntaxException e) {
            throw new IllegalStateException(e);
        }
    }
}
