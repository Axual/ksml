package io.axual.ksml.data.notation.protobuf.apicurio;

/*-
 * ========================LICENSE_START=================================
 * KSML Data Library - Protobuf Apicurio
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

import io.apicurio.registry.resolver.config.SchemaResolverConfig;
import io.axual.ksml.data.notation.apicurio.ApicurioConfigChecks;
import io.axual.ksml.data.exception.DataException;
import io.axual.ksml.data.notation.Notation;
import io.axual.ksml.data.notation.NotationContext;
import io.axual.ksml.data.notation.NotationSettings;
import io.axual.ksml.data.notation.protobuf.ProtobufNotation;
import io.axual.ksml.data.object.DataString;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ApicurioProtobufNotationProviderTest {

    @Test
    @DisplayName("Provider exposes notation/vendor names for Apicurio Protobuf")
    void providerMetadata_isCorrect() {
        assertThat(new ApicurioProtobufNotationProvider())
                .returns(ProtobufNotation.NOTATION_NAME, ApicurioProtobufNotationProvider::notationName)
                .returns("apicurio", ApicurioProtobufNotationProvider::vendorName);
    }

    @Test
    @DisplayName("createNotation fails fast on the deprecated Apicurio v2 auth keys")
    void createNotation_withDeprecatedV2AuthKeys_throws() {
        final Map<String, String> config = new HashMap<>();
        config.put("apicurio.auth.username", "alice");
        final var prov = new ApicurioProtobufNotationProvider();
        final var ctx = new NotationContext(config);
        assertThatThrownBy(() -> prov.createNotation(ctx))
                .isInstanceOf(DataException.class)
                .hasMessageContaining("apicurio.auth.username")
                .hasMessageContaining(SchemaResolverConfig.AUTH_USERNAME);
    }

    @Test
    @DisplayName("createNotation fails fast on the removed Apicurio v2 as-confluent key")
    void createNotation_withRemovedAsConfluentKey_throws() {
        final Map<String, String> config = new HashMap<>();
        config.put("apicurio.registry.as-confluent", "true");
        final var prov = new ApicurioProtobufNotationProvider();
        final var ctx = new NotationContext(config);
        assertThatThrownBy(() -> prov.createNotation(ctx))
                .isInstanceOf(DataException.class)
                .hasMessageContaining("apicurio.registry.as-confluent");
    }

    @Test
    @DisplayName("createNotation fails fast on the removed Legacy4ByteIdHandler value")
    void createNotation_withRemovedIdHandlerValue_throws() {
        final Map<String, String> config = new HashMap<>();
        config.put("apicurio.registry.id-handler", ApicurioConfigChecks.LEGACY_4_BYTE_ID_HANDLER);
        final var prov = new ApicurioProtobufNotationProvider();
        final var ctx = new NotationContext(config);
        assertThatThrownBy(() -> prov.createNotation(ctx))
                .isInstanceOf(DataException.class)
                .hasMessageContaining("Default4ByteIdHandler");
    }

    @Test
    @DisplayName("createNotation creates the registry client, so incomplete TLS settings fail at startup")
    void createNotation_withIncompletePemSettings_throws() {
        final Map<String, String> config = new HashMap<>();
        config.put(SchemaResolverConfig.REGISTRY_URL, "http://registry:8081/apis/registry/v3");
        config.put(SchemaResolverConfig.TLS_CLIENT_CERTIFICATE, "/certs/client.crt");
        final var prov = new ApicurioProtobufNotationProvider();
        final var ctx = new NotationContext(config);
        assertThatThrownBy(() -> prov.createNotation(ctx))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(SchemaResolverConfig.TLS_CLIENT_KEY);
    }

    @Test
    @DisplayName("Apicurio Protobuf accepts the wire format, extra fields and writer schema check settings")
    void acceptedSettings_areTheProtobufSettings() {
        assertThat(new ApicurioProtobufNotationProvider().acceptedSettings())
                .containsExactlyInAnyOrder(NotationSettings.WIRE_FORMAT, NotationSettings.EXTRA_FIELDS, NotationSettings.WRITER_SCHEMA_CHECK);
    }

    @Test
    @DisplayName("createNotation keeps the type name and the entry name, and needs a schema")
    void createNotation_keepsNamesAndNeedsSchema() {
        final var ctx = new NotationContext("protobuf_two", Map.of(), null, null, null, null);
        final var notation = new ApicurioProtobufNotationProvider().createNotation(ctx);
        assertThat(notation).isInstanceOf(ProtobufNotation.class);
        assertThat(notation.name()).isEqualTo("apicurio_protobuf");
        assertThat(notation.entryName()).isEqualTo("protobuf_two");
        assertThat(notation.schemaUsage()).isEqualTo(Notation.SchemaUsage.SCHEMA_REQUIRED);
        assertThatThrownBy(() -> notation.serde(DataString.DATATYPE, false))
                .isInstanceOf(DataException.class)
                .hasMessageContaining("apicurio_protobuf serde not available");
    }
}
