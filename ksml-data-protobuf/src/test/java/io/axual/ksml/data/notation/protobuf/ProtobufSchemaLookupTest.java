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
    void findsTheMessageByItsName() {
        final var schema = (ProtobufStructSchema) lookup.resolve(DIR, "sensor_data");

        assertThat(schema.fullName()).isEqualTo("io.example.sensor_data");
        assertThat(schema.descriptor().getFullName()).isEqualTo("io.example.sensor_data");
        assertThat(schema.field("name").schema()).isEqualTo(DataSchema.STRING_SCHEMA);
        assertThat(((StructSchema) schema.field("reading").schema()).fullName()).isEqualTo("io.example.sensor_data.Reading");
    }

    @Test
    void findsAMessageThatIsNotNamedAfterItsFile() {
        assertThat(((ProtobufStructSchema) lookup.resolve(DIR, "Second")).fullName()).isEqualTo("io.example.Second");
        assertThat(((ProtobufStructSchema) lookup.resolve(DIR, "io.example.other")).fullName()).isEqualTo("io.example.other");
    }

    @Test
    void findsANestedMessage() {
        assertThat(((ProtobufStructSchema) lookup.resolve(DIR, "sensor_data.Reading")).fullName()).isEqualTo("io.example.sensor_data.Reading");
        assertThat(((ProtobufStructSchema) lookup.resolve(DIR, "Reading")).fullName()).isEqualTo("io.example.sensor_data.Reading");
    }

    @Test
    void givesTheSameSchemaForAMessageNamedInTwoWays() {
        final var first = (ProtobufStructSchema) lookup.resolve(DIR, "sensor_data");
        final var second = (ProtobufStructSchema) lookup.resolve(DIR, ".io.example.sensor_data");

        assertThat(second).isSameAs(first);
        assertThat(second.descriptor()).isSameAs(first.descriptor());
    }

    @Test
    void readsTheSchemaDirectoryOnce(@TempDir Path dir) throws IOException {
        final var file = dir.resolve("Sensor.proto");
        Files.writeString(file, "syntax = \"proto3\"; message Sensor { string id = 1; }");
        final var sensor = lookup.resolve(dir.toString(), "Sensor");

        // A second read of the directory would fail now
        Files.writeString(file, "not a proto file");
        Files.writeString(dir.resolve("Other.proto"), "syntax = \"proto3\"; message Other { string id = 1; }");
        assertThat(lookup.resolve(dir.toString(), "Sensor")).isSameAs(sensor);
        assertThat(lookup.resolve(dir.toString(), "Other")).isNull();
    }

    @Test
    void failsForTheNameOfAFileThatHasNoSuchMessage() {
        assertThatThrownBy(() -> lookup.resolve(DIR, "two_messages"))
                .isInstanceOf(SchemaException.class)
                .hasMessageContaining("Protobuf schema 'two_messages' is the name of a file");
    }

    @Test
    void returnsNullWhenNoMessageHasTheName() {
        assertThat(lookup.resolve(DIR, "io.example.missing")).isNull();
        assertThat(lookup.resolve(DIR, "sensor_data.Missing")).isNull();
    }

    @Test
    void findsNothingWithoutASchemaDirectory() {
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
