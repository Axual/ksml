package io.axual.ksml.data.notation.protobuf.confluent;

/*-
 * ========================LICENSE_START=================================
 * KSML Data Library - Protobuf Confluent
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

import io.axual.ksml.data.notation.Notation;
import io.axual.ksml.data.notation.NotationContext;
import io.axual.ksml.data.notation.NotationSettings;
import io.axual.ksml.data.notation.protobuf.ProtobufNotation;
import io.axual.ksml.data.notation.protobuf.RegistryCallGuard;
import io.axual.ksml.data.notation.vendor.VendorNotationContext;
import io.axual.ksml.data.notation.vendor.VendorNotationProvider;
import io.axual.ksml.data.util.MapUtil;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClientConfig;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClientFactory;
import io.confluent.kafka.schemaregistry.protobuf.ProtobufSchemaProvider;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.serializers.protobuf.KafkaProtobufSerializerConfig;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class ConfluentProtobufNotationProvider extends VendorNotationProvider {
    private final SchemaRegistryClient registryClient;

    public ConfluentProtobufNotationProvider() {
        this(null);
    }

    public ConfluentProtobufNotationProvider(SchemaRegistryClient registryClient) {
        super(ProtobufNotation.NOTATION_NAME, "confluent");
        this.registryClient = registryClient;
    }

    @Override
    public Set<String> acceptedSettings() {
        return Set.of(NotationSettings.EXTRA_FIELDS, NotationSettings.WRITER_SCHEMA_CHECK);
    }

    @Override
    public Notation createNotation(NotationContext context) {
        if (context == null) context = new NotationContext();
        final var srClient = registryClient != null ? registryClient : createSrClient(context.entryName(), MapUtil.stringKeys(context.serdeConfigs()));
        return new ProtobufNotation(new VendorNotationContext(vendorName(), context, new ConfluentProtobufSerdeSupplier(srClient), null));
    }

    // Created here rather than by the serde, so every call goes through the guard of the registry calls
    SchemaRegistryClient createSrClient(String entryName, Map<String, Object> serdeConfigs) {
        if (!serdeConfigs.containsKey(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG)) return null;
        final var configs = new HashMap<>(serdeConfigs);
        configs.putIfAbsent(SchemaRegistryClientConfig.HTTP_READ_TIMEOUT_MS, (int) RegistryCallGuard.CALL_TIMEOUT.toMillis());
        configs.putIfAbsent(SchemaRegistryClientConfig.HTTP_CONNECT_TIMEOUT_MS, (int) RegistryCallGuard.CALL_TIMEOUT.toMillis());
        final var config = new KafkaProtobufSerializerConfig(configs);
        final var client = SchemaRegistryClientFactory.newClient(
                config.getSchemaRegistryUrls(),
                config.getMaxSchemasPerSubject(),
                List.of(new ProtobufSchemaProvider()),
                config.originalsWithPrefix(""),
                config.requestHeaders());
        // The HTTP timeouts end each request, the guard ends the whole call with the retries of the client
        final var guard = new RegistryCallGuard(String.join(",", config.getSchemaRegistryUrls()),
                entryName != null ? entryName : name(), callTimeout(configs), new ConfluentRegistryCalls());
        return guard.wrap(SchemaRegistryClient.class, client);
    }

    /**
     * Returns the time limit of one registry call: 10 seconds, or a larger HTTP timeout that the notation sets.
     *
     * @param configs the serde settings of the notation
     * @return the time limit of one registry call
     */
    static Duration callTimeout(Map<String, ?> configs) {
        var millis = RegistryCallGuard.CALL_TIMEOUT.toMillis();
        for (final var key : List.of(SchemaRegistryClientConfig.HTTP_READ_TIMEOUT_MS, SchemaRegistryClientConfig.HTTP_CONNECT_TIMEOUT_MS)) {
            final var value = configs.get(key);
            if (value != null) millis = Math.max(millis, Long.parseLong(value.toString().trim()));
        }
        return Duration.ofMillis(millis);
    }
}
