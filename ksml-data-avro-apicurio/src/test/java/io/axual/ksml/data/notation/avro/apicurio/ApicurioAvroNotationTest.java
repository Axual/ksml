package io.axual.ksml.data.notation.avro.apicurio;

/*-
 * ========================LICENSE_START=================================
 * KSML Data Library - AVRO Apicurio
 * %%
 * Copyright (C) 2021 - 2025 Axual B.V.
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

import io.apicurio.registry.resolver.client.RegistryArtifactReference;
import io.apicurio.registry.resolver.client.RegistryClientFacade;
import io.apicurio.registry.resolver.config.SchemaResolverConfig;
import io.apicurio.registry.rest.client.RegistryClient;
import io.apicurio.registry.rest.client.groups.item.artifacts.item.versions.item.content.ContentRequestBuilder;
import io.apicurio.registry.rest.client.models.HandleReferencesType;
import io.axual.ksml.data.exception.SchemaException;
import io.axual.ksml.data.notation.NotationContext;
import io.axual.ksml.data.schema.StructSchema;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ApicurioAvroNotationTest {
    private static final String SENSOR_DATA_SCHEMA = "{\"type\":\"record\",\"name\":\"SensorData\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"}]}";
    private static final String SENSOR_DATA_WITH_ENUM_SCHEMA = "{\"type\":\"record\",\"name\":\"SensorData\",\"namespace\":\"io.example\",\"fields\":["
            + "{\"name\":\"type\",\"type\":{\"type\":\"enum\",\"name\":\"SensorType\",\"symbols\":[\"AREA\",\"HUMIDITY\"]}}]}";

    @Test
    @DisplayName("supportsRemoteSchema returns true when registry client is configured")
    void supportsRemoteSchema_withClient_returnsTrue() {
        final var registryClient = mock(RegistryClientFacade.class);
        final var provider = new ApicurioAvroNotationProvider(registryClient);
        final var context = new NotationContext();
        final var notation = (ApicurioAvroNotation) provider.createNotation(context);

        assertThat(notation.supportsRemoteSchema()).isTrue();
    }

    @Test
    @DisplayName("supportsRemoteSchema returns false when no registry client is configured")
    void supportsRemoteSchema_withoutClient_returnsFalse() {
        final var provider = new ApicurioAvroNotationProvider();
        final var context = new NotationContext();
        final var notation = (ApicurioAvroNotation) provider.createNotation(context);

        assertThat(notation.supportsRemoteSchema()).isFalse();
    }

    @Test
    @DisplayName("fetchRemoteSchema fetches and parses schema from registry")
    void fetchRemoteSchema_withValidSubject_returnsSchema() {
        final var registryClient = mock(RegistryClientFacade.class);
        when(registryClient.getSchemaByGAV(any(), any(), any())).thenReturn(SENSOR_DATA_SCHEMA);
        final var provider = new ApicurioAvroNotationProvider(registryClient);
        final var context = new NotationContext();
        final var notation = (ApicurioAvroNotation) provider.createNotation(context);

        final var schema = notation.fetchRemoteSchema("my-topic", false);

        assertThat(schema).isInstanceOf(StructSchema.class);
        assertThat(((StructSchema) schema).name()).isEqualTo("SensorData");
    }

    @Test
    @DisplayName("fetchRemoteSchema asks the registry to fill in referenced types when the schema has references")
    void fetchRemoteSchema_withReferences_fetchesDereferencedSchema() {
        final var registryClient = mock(RegistryClientFacade.class);
        final var client = mock(RegistryClient.class, RETURNS_DEEP_STUBS);
        final var reference = RegistryArtifactReference.builder().name("io.example.SensorType").artifactId("io.example.SensorType").version("1").build();
        when(registryClient.getReferencesByGAV("default", "my-topic-value", "branch=latest")).thenReturn(List.of(reference));
        when(registryClient.getClient()).thenReturn(client);
        final var content = client.groups().byGroupId("default").artifacts().byArtifactId("my-topic-value")
                .versions().byVersionExpression("branch=latest").content();
        when(content.get(any()))
                .thenReturn(new ByteArrayInputStream(SENSOR_DATA_WITH_ENUM_SCHEMA.getBytes(StandardCharsets.UTF_8)));
        final var notation = (ApicurioAvroNotation) new ApicurioAvroNotationProvider(registryClient).createNotation(new NotationContext());

        final var schema = notation.fetchRemoteSchema("my-topic", false);

        assertThat(((StructSchema) schema).field("type")).isNotNull();
        verify(registryClient, never()).getSchemaByGAV(any(), any(), any());
        @SuppressWarnings("unchecked")
        final ArgumentCaptor<Consumer<ContentRequestBuilder.GetRequestConfiguration>> requestCaptor = ArgumentCaptor.forClass(Consumer.class);
        verify(content).get(requestCaptor.capture());
        final var request = content.new GetRequestConfiguration();
        requestCaptor.getValue().accept(request);
        assertThat(request.queryParameters.references).isEqualTo(HandleReferencesType.DEREFERENCE);
    }

    @Test
    @DisplayName("fetchRemoteSchema keeps the plain fetch when the client is not the Apicurio v3 client")
    void fetchRemoteSchema_withReferencesAndOtherClient_usesPlainFetch() {
        final var registryClient = mock(RegistryClientFacade.class);
        final var reference = RegistryArtifactReference.builder().name("io.example.SensorType").artifactId("io.example.SensorType").version("1").build();
        when(registryClient.getReferencesByGAV(any(), any(), any())).thenReturn(List.of(reference));
        when(registryClient.getClient()).thenReturn(new Object());
        when(registryClient.getSchemaByGAV(any(), any(), any())).thenReturn(SENSOR_DATA_SCHEMA);
        final var notation = (ApicurioAvroNotation) new ApicurioAvroNotationProvider(registryClient).createNotation(new NotationContext());

        final var schema = notation.fetchRemoteSchema("my-topic", false);

        assertThat(((StructSchema) schema).name()).isEqualTo("SensorData");
    }

    @Test
    @DisplayName("fetchRemoteSchema asks for the latest version in the default group, never null")
    void fetchRemoteSchema_passesGroupAndVersion() {
        // The Apicurio v3 client puts group and version in the URL path and calls Objects.requireNonNull
        // on both, so passing null throws before any request is made. Pin the arguments here.
        final var registryClient = mock(RegistryClientFacade.class);
        when(registryClient.getSchemaByGAV(any(), any(), any())).thenReturn(SENSOR_DATA_SCHEMA);
        final var notation = (ApicurioAvroNotation) new ApicurioAvroNotationProvider(registryClient)
                .createNotation(new NotationContext());

        notation.fetchRemoteSchema("my-topic", true);

        verify(registryClient).getSchemaByGAV("default", "my-topic-key", "branch=latest");
    }

    @Test
    @DisplayName("fetchRemoteSchema uses the configured artifact group when one is set")
    void fetchRemoteSchema_withExplicitGroup_usesThatGroup() {
        final var registryClient = mock(RegistryClientFacade.class);
        when(registryClient.getSchemaByGAV(any(), any(), any())).thenReturn(SENSOR_DATA_SCHEMA);
        final var context = new NotationContext(Map.of(SchemaResolverConfig.EXPLICIT_ARTIFACT_GROUP_ID, "my_group"));
        final var notation = (ApicurioAvroNotation) new ApicurioAvroNotationProvider(registryClient)
                .createNotation(context);

        notation.fetchRemoteSchema("my-topic", false);

        verify(registryClient).getSchemaByGAV("my_group", "my-topic-value", "branch=latest");
    }

    @Test
    @DisplayName("fetchRemoteSchema throws SchemaException when registry is unreachable")
    void fetchRemoteSchema_withUnreachableRegistry_throwsSchemaException() {
        final var registryClient = mock(RegistryClientFacade.class);
        when(registryClient.getSchemaByGAV(any(), any(), any()))
                .thenThrow(new RuntimeException("Connection refused"));

        final var provider = new ApicurioAvroNotationProvider(registryClient);
        final var context = new NotationContext();
        final var notation = (ApicurioAvroNotation) provider.createNotation(context);

        assertThatThrownBy(() -> notation.fetchRemoteSchema("unknown-topic", false))
                .isInstanceOf(SchemaException.class)
                .hasMessageContaining("unknown-topic-value");
    }

    @Test
    @DisplayName("fetchRemoteSchema throws SchemaException when no registry client configured")
    void fetchRemoteSchema_withoutClient_throwsSchemaException() {
        final var provider = new ApicurioAvroNotationProvider();
        final var context = new NotationContext();
        final var notation = (ApicurioAvroNotation) provider.createNotation(context);

        assertThatThrownBy(() -> notation.fetchRemoteSchema("my-topic", false))
                .isInstanceOf(SchemaException.class)
                .hasMessageContaining("no schema registry client");
    }
}
