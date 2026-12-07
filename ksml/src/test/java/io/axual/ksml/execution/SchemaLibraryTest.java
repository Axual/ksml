package io.axual.ksml.execution;

/*-
 * ========================LICENSE_START=================================
 * KSML
 * %%
 * Copyright (C) 2021 - 2024 Axual B.V.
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
import io.axual.ksml.data.notation.Notation;
import io.axual.ksml.data.schema.NamedSchema;
import io.axual.ksml.exception.ExecutionException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class SchemaLibraryTest {

    @Mock
    private Notation notation;
    @Mock
    private NamedSchema remoteSchema;

    private SchemaLibrary library;

    @BeforeEach
    void setUp() {
        library = new SchemaLibrary();
    }

    @Test
    @DisplayName("getSchema by name returns null for an unknown schema when null is allowed")
    void getSchemaByNameReturnsNullWhenUnknownAndNullAllowed() {
        assertThat(library.getSchema("unknown", true)).isNull();
    }

    @Test
    @DisplayName("getSchema by name throws for an unknown schema when null is not allowed")
    void getSchemaByNameThrowsWhenUnknownAndNullNotAllowed() {
        assertThatThrownBy(() -> library.getSchema("unknown", false))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("Unknown schema");
    }

    @Test
    @DisplayName("getSchema by notation returns null when the notation has no schema parser")
    void getSchemaByNotationReturnsNullWhenNoParser() {
        when(notation.name()).thenReturn("avro");
        when(notation.schemaParser()).thenReturn(null);
        assertThat(library.getSchema(notation, "unknown", true)).isNull();
    }

    @Test
    @DisplayName("getSchema by notation throws when the notation has no schema parser and its lookup does not know the schema")
    void getSchemaByNotationThrowsWhenNoParserAndNullNotAllowed() {
        when(notation.name()).thenReturn("protobuf");
        when(notation.schemaLookup()).thenReturn((directory, name) -> null);
        when(notation.schemaParser()).thenReturn(null);
        assertThatThrownBy(() -> library.getSchema(notation, "Missing", false))
                .isInstanceOf(SchemaException.class)
                .hasMessageContaining("Can not load schema: notation=protobuf, schema=Missing");
    }

    @Test
    @DisplayName("getOrFetchRemoteSchema caches the result so the remote is fetched only once")
    void getOrFetchRemoteSchemaCachesResult() {
        when(notation.name()).thenReturn("avro");
        when(notation.fetchRemoteSchema("topic", false)).thenReturn(remoteSchema);

        assertThat(library.getOrFetchRemoteSchema(notation, "topic", false)).isSameAs(remoteSchema);
        // second call is served from cache
        assertThat(library.getOrFetchRemoteSchema(notation, "topic", false)).isSameAs(remoteSchema);

        // the remote schema must be fetched only once; the second lookup is served from cache
        verify(notation, times(1)).fetchRemoteSchema("topic", false);
    }

    @Test
    @DisplayName("Two entries of the same notation type keep their remote schemas apart")
    void remoteSchemasAreCachedPerEntry() {
        final var first = notationEntry("registry_a");
        final var second = notationEntry("registry_b");
        final var otherSchema = mock(NamedSchema.class);
        when(first.fetchRemoteSchema("topic", false)).thenReturn(remoteSchema);
        when(second.fetchRemoteSchema("topic", false)).thenReturn(otherSchema);

        assertThat(library.getOrFetchRemoteSchema(first, "topic", false)).isSameAs(remoteSchema);
        assertThat(library.getOrFetchRemoteSchema(second, "topic", false)).isSameAs(otherSchema);
        assertThat(library.getOrFetchRemoteSchema(first, "topic", false)).isSameAs(remoteSchema);
        verify(first, times(1)).fetchRemoteSchema("topic", false);
        verify(second, times(1)).fetchRemoteSchema("topic", false);
    }

    @Test
    @DisplayName("Two entries of the same notation type keep their local schemas apart")
    void localSchemasAreCachedPerEntry(@TempDir Path dir) throws IOException {
        Files.writeString(dir.resolve("Sensor.avsc"), "{}");
        library.schemaDirectory(dir.toString());
        final var first = notationEntry("registry_a");
        final var second = notationEntry("registry_b");
        final var otherSchema = mock(NamedSchema.class);
        when(first.filenameExtension()).thenReturn(".avsc");
        when(second.filenameExtension()).thenReturn(".avsc");
        when(first.schemaParser()).thenReturn((context, name, schema) -> remoteSchema);
        when(second.schemaParser()).thenReturn((context, name, schema) -> otherSchema);

        assertThat(library.getSchema(first, "Sensor", false)).isSameAs(remoteSchema);
        assertThat(library.getSchema(second, "Sensor", false)).isSameAs(otherSchema);
    }

    @Test
    @DisplayName("The schema lookup of a notation is asked first and gets the schema directory")
    void schemaLookupIsAskedFirst() {
        library.schemaDirectory("schemas");
        final Notation.SchemaLookup lookup = mock(Notation.SchemaLookup.class);
        when(notation.name()).thenReturn("avro");
        when(notation.schemaLookup()).thenReturn(lookup);
        when(lookup.resolve("schemas", "Sensor")).thenReturn(remoteSchema);

        assertThat(library.getSchema(notation, "Sensor", false)).isSameAs(remoteSchema);
        // the second call is served from the cache
        assertThat(library.getSchema(notation, "Sensor", false)).isSameAs(remoteSchema);
        verify(lookup, times(1)).resolve(anyString(), anyString());
        verify(notation, never()).schemaParser();
    }

    @Test
    @DisplayName("When the schema lookup does not know the schema, the schema files are used")
    void schemaLookupFallsBackToFiles(@TempDir Path dir) throws IOException {
        Files.writeString(dir.resolve("Sensor.avsc"), "{}");
        library.schemaDirectory(dir.toString());
        final Notation.SchemaLookup lookup = mock(Notation.SchemaLookup.class);
        when(notation.name()).thenReturn("avro");
        when(notation.schemaLookup()).thenReturn(lookup);
        when(notation.filenameExtension()).thenReturn(".avsc");
        when(notation.schemaParser()).thenReturn((context, name, schema) -> remoteSchema);

        assertThat(library.getSchema(notation, "Sensor", false)).isSameAs(remoteSchema);
        verify(lookup).resolve(dir.toString(), "Sensor");
    }

    @Test
    @DisplayName("A new schema directory loads a schema with the same name again")
    void newSchemaDirectoryForgetsLoadedSchemas(@TempDir Path dir) throws IOException {
        final var oldDirectory = Files.createDirectory(dir.resolve("old"));
        final var newDirectory = Files.createDirectory(dir.resolve("new"));
        Files.writeString(oldDirectory.resolve("Sensor.avsc"), "old");
        Files.writeString(newDirectory.resolve("Sensor.avsc"), "new");
        final var newSchema = mock(NamedSchema.class);
        when(notation.name()).thenReturn("avro");
        when(notation.filenameExtension()).thenReturn(".avsc");
        when(notation.schemaParser()).thenReturn((context, name, schema) -> schema.equals("new") ? newSchema : remoteSchema);

        library.schemaDirectory(oldDirectory.toString());
        assertThat(library.getSchema(notation, "Sensor", false)).isSameAs(remoteSchema);
        library.schemaDirectory(oldDirectory.toString());
        assertThat(library.getSchema("Sensor", false)).isSameAs(remoteSchema);
        library.schemaDirectory(newDirectory.toString());
        assertThat(library.getSchema("Sensor", true)).isNull();
        assertThat(library.getSchema(notation, "Sensor", false)).isSameAs(newSchema);
    }

    private static Notation notationEntry(String entryName) {
        final var result = mock(Notation.class);
        when(result.entryName()).thenReturn(entryName);
        return result;
    }
}
