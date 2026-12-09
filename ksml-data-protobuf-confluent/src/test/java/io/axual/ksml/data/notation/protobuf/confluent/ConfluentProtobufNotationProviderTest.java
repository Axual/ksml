package io.axual.ksml.data.notation.protobuf.confluent;

/*-
 * ========================LICENSE_START=================================
 * KSML Data Library - PROTOBUF Confluent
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

import io.axual.ksml.data.exception.DataException;
import io.axual.ksml.data.exception.RecordSchemaException;
import io.axual.ksml.data.exception.SchemaRegistryUnreachableException;
import io.axual.ksml.data.notation.Notation;
import io.axual.ksml.data.notation.NotationContext;
import io.axual.ksml.data.notation.NotationSettings;
import io.axual.ksml.data.notation.protobuf.ProtobufNotation;
import io.axual.ksml.data.notation.protobuf.RegistryCallGuard;
import io.axual.ksml.data.object.DataString;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.Arrays;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ConfluentProtobufNotationProviderTest {

    @Test
    @DisplayName("Confluent Protobuf accepts the extra fields and writer schema check settings, not the wire format")
    void acceptedSettings_haveNoWireFormat() {
        assertThat(new ConfluentProtobufNotationProvider().acceptedSettings())
                .containsExactlyInAnyOrder(NotationSettings.EXTRA_FIELDS, NotationSettings.WRITER_SCHEMA_CHECK);
    }

    @Test
    @DisplayName("createNotation keeps the type name and the entry name, and needs a schema")
    void createNotation_keepsNamesAndNeedsSchema() {
        final var ctx = new NotationContext("protobuf_cf", Map.of(), null, null, null, null);
        final var notation = new ConfluentProtobufNotationProvider().createNotation(ctx);
        assertThat(notation).isInstanceOf(ProtobufNotation.class);
        assertThat(notation.name()).isEqualTo("confluent_protobuf");
        assertThat(notation.entryName()).isEqualTo("protobuf_cf");
        assertThat(notation.schemaUsage()).isEqualTo(Notation.SchemaUsage.SCHEMA_REQUIRED);
        assertThatThrownBy(() -> notation.serde(DataString.DATATYPE, false))
                .isInstanceOf(DataException.class)
                .hasMessageContaining("confluent_protobuf serde not available");
    }

    @Test
    @DisplayName("The registry client of the notation stops with a clear error when the registry can not be reached")
    void createSrClient_guardsTheCalls() {
        final var provider = new ConfluentProtobufNotationProvider();
        assertThat(provider.createSrClient("protobuf_cf", Map.of())).isNull();

        final var client = provider.createSrClient("protobuf_cf", Map.of("schema.registry.url", "http://localhost:1", "max.retries", 0));
        assertThat(Proxy.isProxyClass(client.getClass())).isTrue();
        assertThatThrownBy(() -> client.getSchemaById(42))
                .isInstanceOf(SchemaRegistryUnreachableException.class)
                .hasMessageStartingWith("KSML schema registry error: Schema registry http://localhost:1 could not be reached")
                .hasMessageContaining("when KSML fetched schema id 42")
                .hasMessageContaining("Check the URL of notation 'protobuf_cf'");
    }

    @Test
    @DisplayName("An unknown schema id of use.schema.id is an error of the record, not of the registry")
    void schemaEntityFetch_isAFetchById() {
        final var fetch = Arrays.stream(SchemaRegistryClient.class.getMethods())
                .filter(m -> m.getName().equals("getSchemaEntityBySubjectAndId"))
                .findFirst().orElseThrow();
        final var client = new RegistryCallGuard("https://sr", "protobuf_cf", null, new ConfluentRegistryCalls())
                .wrap(SchemaRegistryClient.class, (SchemaRegistryClient) Proxy.newProxyInstance(getClass().getClassLoader(),
                        new Class<?>[]{SchemaRegistryClient.class}, (proxy, method, args) -> {
                            throw new RestClientException("Schema not found", 404, 40403);
                        }));
        assertThat(new ConfluentRegistryCalls().describe(fetch, new Object[]{"orders-value", 99}))
                .isEqualTo("fetched schema id 99 of subject 'orders-value'");
        assertThatThrownBy(() -> invoke(fetch, client, "orders-value", 99))
                .isInstanceOf(RecordSchemaException.class)
                .hasMessageContaining("fetched schema id 99");
    }

    @Test
    @DisplayName("The subject lookup of the Confluent 8 naming strategy names the topic, not a subject")
    void associationsLookup_isDescribedInPlainWords() {
        final var lookup = Arrays.stream(SchemaRegistryClient.class.getMethods())
                .filter(m -> m.getName().equals("getAssociationsByResourceName"))
                .findFirst().orElseThrow();
        assertThat(new ConfluentRegistryCalls().describe(lookup, new Object[]{"orders", null, "topic", null, null, 0, -1}))
                .isEqualTo("looked up the subject of the topic");
        assertThat(new ConfluentRegistryCalls().fetchesById(lookup)).isFalse();
    }

    @Test
    @DisplayName("A registry call ends after 10 seconds, or after a larger HTTP timeout of the notation")
    void callTimeout_isTheLargerOfTenSecondsAndTheHttpTimeouts() {
        assertThat(ConfluentProtobufNotationProvider.callTimeout(Map.of())).isEqualTo(Duration.ofSeconds(10));
        assertThat(ConfluentProtobufNotationProvider.callTimeout(Map.of("http.read.timeout.ms", 5000))).isEqualTo(Duration.ofSeconds(10));
        assertThat(ConfluentProtobufNotationProvider.callTimeout(Map.of("http.read.timeout.ms", 30000))).isEqualTo(Duration.ofSeconds(30));
        assertThat(ConfluentProtobufNotationProvider.callTimeout(Map.of("http.read.timeout.ms", "20000", "http.connect.timeout.ms", "25000")))
                .isEqualTo(Duration.ofSeconds(25));
    }

    private static void invoke(Method method, Object target, Object... args) throws Throwable {
        try {
            method.invoke(target, args);
        } catch (InvocationTargetException e) {
            throw e.getCause();
        }
    }
}
