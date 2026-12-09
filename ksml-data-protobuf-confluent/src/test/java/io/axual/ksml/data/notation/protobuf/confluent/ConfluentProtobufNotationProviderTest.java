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
import io.axual.ksml.data.exception.SchemaRegistryUnreachableException;
import io.axual.ksml.data.notation.Notation;
import io.axual.ksml.data.notation.NotationContext;
import io.axual.ksml.data.notation.NotationSettings;
import io.axual.ksml.data.notation.protobuf.ProtobufNotation;
import io.axual.ksml.data.object.DataString;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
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
}
