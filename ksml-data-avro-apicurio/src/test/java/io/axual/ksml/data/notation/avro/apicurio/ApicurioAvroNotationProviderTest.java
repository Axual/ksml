package io.axual.ksml.data.notation.avro.apicurio;

/*-
 * ========================LICENSE_START=================================
 * KSML Data Library - AVRO Apicurio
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
import io.axual.ksml.data.notation.NotationContext;
import io.axual.ksml.data.notation.avro.AvroNotation;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ApicurioAvroNotationProviderTest {

    @Test
    @DisplayName("Provider exposes notation/vendor names for Apicurio Avro")
    void providerMetadata_isCorrect() {
        assertThat(new ApicurioAvroNotationProvider())
                .returns(AvroNotation.NOTATION_NAME, ApicurioAvroNotationProvider::notationName)
                .returns("apicurio", ApicurioAvroNotationProvider::vendorName);
    }

    @Test
    @DisplayName("createSrClient returns null when no registry URL is configured")
    void createSrClient_withoutRegistryUrl_returnsNull() {
        assertThat(new ApicurioAvroNotationProvider().createSrClient(new HashMap<>())).isNull();
    }

    @Test
    @DisplayName("createSrClient builds a client when a URL is set but no login")
    void createSrClient_withUrlNoAuth_returnsClient() {
        final Map<String, Object> config = new HashMap<>();
        config.put("apicurio.registry.url", "http://registry:8081/apis/registry/v3");

        assertThat(new ApicurioAvroNotationProvider().createSrClient(config)).isNotNull();
    }

    @Test
    @DisplayName("createSrClient builds a client when a URL and a login are set")
    void createSrClient_withUrlAndAuth_returnsClient() {
        final Map<String, Object> config = new HashMap<>();
        config.put("apicurio.registry.url", "http://registry:8081/apis/registry/v3");
        config.put("apicurio.registry.auth.username", "alice");
        config.put("apicurio.registry.auth.password", "secret");

        assertThat(new ApicurioAvroNotationProvider().createSrClient(config)).isNotNull();
    }

    @Test
    @DisplayName("A client certificate without a client key is rejected by Apicurio when the client is created")
    void createSrClient_withIncompletePemSettings_throws() {
        final Map<String, Object> config = new HashMap<>();
        config.put(SchemaResolverConfig.REGISTRY_URL, "http://registry:8081/apis/registry/v3");
        config.put(SchemaResolverConfig.TLS_CLIENT_CERTIFICATE, "/certs/client.crt");

        assertThatThrownBy(() -> new ApicurioAvroNotationProvider().createSrClient(config))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(SchemaResolverConfig.TLS_CLIENT_KEY);
    }

    @Test
    @DisplayName("Key store settings are read by Apicurio when the client is created")
    void createSrClient_withUnsupportedKeystoreType_throws() {
        final Map<String, Object> config = new HashMap<>();
        config.put(SchemaResolverConfig.REGISTRY_URL, "https://registry:8081/apis/registry/v3");
        config.put(SchemaResolverConfig.TLS_KEYSTORE_LOCATION, "/certs/client.bks");
        config.put(SchemaResolverConfig.TLS_KEYSTORE_TYPE, "BKS");

        assertThatThrownBy(() -> new ApicurioAvroNotationProvider().createSrClient(config))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("BKS");
    }

    @Test
    @DisplayName("Basic-auth credentials are read from the Apicurio v3 apicurio.registry.auth.* keys")
    void authCredentialsUseApicurioV3Keys() {
        final Map<String, Object> config = new HashMap<>();
        config.put("apicurio.registry.url", "http://registry:8081/apis/registry/v3");
        config.put("apicurio.registry.auth.username", "alice");
        config.put("apicurio.registry.auth.password", "secret");

        final var resolverConfig = new SchemaResolverConfig(config);

        assertThat(resolverConfig.getAuthUsername()).isEqualTo("alice");
        assertThat(resolverConfig.getAuthPassword()).isEqualTo("secret");
    }

    @Test
    @DisplayName("createNotation fails fast on the deprecated Apicurio v2 auth keys")
    void createNotation_withDeprecatedV2AuthKeys_throws() {
        final Map<String, String> config = new HashMap<>();
        config.put("apicurio.auth.username", "alice");
        final var prov = new ApicurioAvroNotationProvider();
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
        final var prov = new ApicurioAvroNotationProvider();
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
        final var prov = new ApicurioAvroNotationProvider();
        final var ctx = new NotationContext(config);
        assertThatThrownBy(() -> prov.createNotation(ctx))
                .isInstanceOf(DataException.class)
                .hasMessageContaining("Default4ByteIdHandler");
    }

    @Test
    @DisplayName("createNotation stops when the schema id is not a 4-byte content id in the value")
    void createNotation_withIdOutsideTheValue_throws() {
        final var prov = new ApicurioAvroNotationProvider();
        for (final var setting : Map.of(
                "apicurio.registry.headers.enabled", "true",
                "apicurio.registry.id-handler", "io.apicurio.registry.serde.Legacy8ByteIdHandler",
                "apicurio.registry.use-id", "globalId").entrySet()) {
            final var ctx = new NotationContext("my_entry", null, null, null, null, Map.of(setting.getKey(), setting.getValue()));
            assertThatThrownBy(() -> prov.createNotation(ctx))
                    .isInstanceOf(DataException.class)
                    .hasMessageContaining("Notation 'my_entry' sets " + setting.getKey() + "=" + setting.getValue())
                    .hasMessageContaining("Upgrading to 2.0.0");
        }
    }
}
