package io.axual.ksml.data.notation.protobuf.apicurio;

/*-
 * ========================LICENSE_START=================================
 * KSML Data Library - Protobuf Apicurio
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

import io.apicurio.registry.resolver.client.RegistryClientFacade;
import io.apicurio.registry.resolver.config.SchemaResolverConfig;
import io.apicurio.registry.serde.Default4ByteIdHandler;
import io.apicurio.registry.serde.config.SerdeConfig;
import io.apicurio.registry.serde.kafka.config.KafkaSerdeConfig;
import io.apicurio.registry.serde.protobuf.ProtobufKafkaDeserializer;
import io.apicurio.registry.serde.protobuf.ProtobufKafkaSerializer;
import io.apicurio.registry.serde.strategy.TopicIdStrategy;
import io.axual.ksml.data.notation.protobuf.ProtobufHeaderReader;
import io.axual.ksml.data.notation.protobuf.ProtobufSerdeSupplier;
import io.axual.ksml.data.notation.protobuf.ProtobufVersionPinning;
import io.axual.ksml.data.notation.protobuf.ProtobufWriterSchemas;
import io.axual.ksml.data.serde.ConfigInjectionSerde;
import io.axual.ksml.data.type.DataType;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serializer;

import java.util.Map;

public class ApicurioProtobufSerdeSupplier implements ProtobufSerdeSupplier {
    private final RegistryClientFacade registryClient;
    private final ApicurioVersionLister versionLister;
    private final boolean confluentWireFormat;

    public ApicurioProtobufSerdeSupplier() {
        this(null);
    }

    public ApicurioProtobufSerdeSupplier(RegistryClientFacade registryClient) {
        this(registryClient, false);
    }

    /**
     * @param registryClient      the registry client, or null to let the serdes make one
     * @param confluentWireFormat whether the records have message indexes (the Confluent wire format) instead of a type ref
     */
    public ApicurioProtobufSerdeSupplier(RegistryClientFacade registryClient, boolean confluentWireFormat) {
        this(registryClient, null, confluentWireFormat);
    }

    /**
     * @param registryClient      the guarded registry client, or null to let the serdes make one
     * @param versionLister       the guarded version lister, or null when the versions can not be listed
     * @param confluentWireFormat whether the records have message indexes (the Confluent wire format) instead of a type ref
     */
    ApicurioProtobufSerdeSupplier(RegistryClientFacade registryClient, ApicurioVersionLister versionLister, boolean confluentWireFormat) {
        this.registryClient = registryClient;
        this.versionLister = versionLister;
        this.confluentWireFormat = confluentWireFormat;
    }

    @Override
    public Serde<Object> get(DataType type, boolean isKey) {
        return new ApicurioProtobufSerde(registryClient, confluentWireFormat);
    }

    @Override
    public ProtobufHeaderReader headerReader(boolean isKey) {
        return new ApicurioProtobufHeaderReader(isKey, confluentWireFormat);
    }

    @Override
    public ProtobufVersionPinning versionPinner(String entryName, Map<String, ?> serdeConfigs) {
        return ApicurioProtobufVersionPinner.create(entryName, registryClient, versionLister, serdeConfigs, confluentWireFormat);
    }

    @Override
    public ProtobufWriterSchemas writerSchemas(Map<String, ?> serdeConfigs) {
        return registryClient != null ? new ApicurioWriterSchemas(registryClient, serdeConfigs) : null;
    }

    @Override
    public boolean writesNestedMessages() {
        // Message indexes point to nested messages too; a type ref holds only the simple name
        return confluentWireFormat;
    }

    /**
     * Serde that pins the Apicurio serde configuration KSML relies on, rather than depending on the
     * Apicurio v3 defaults. When headers are not enabled it forces the Confluent-compatible id format
     * (a 4-byte content id in the message payload, not in Kafka headers), matching KSML 1.x. Every value
     * uses {@code putIfAbsent}, so user-supplied configuration always wins.
     */
    static class ApicurioProtobufSerde extends ConfigInjectionSerde {
        private final boolean confluentWireFormat;

        @SuppressWarnings("unchecked")
        ApicurioProtobufSerde(RegistryClientFacade registryClient, boolean confluentWireFormat) {
            this(serializer(registryClient, confluentWireFormat),
                    (Deserializer<Object>) (Deserializer<?>) (registryClient != null ? new ProtobufKafkaDeserializer<>(registryClient) : new ProtobufKafkaDeserializer<>()),
                    confluentWireFormat);
        }

        // Delegate constructor, used by tests to verify the injected defaults without a real Apicurio serde.
        ApicurioProtobufSerde(Serde<Object> delegate) {
            this(delegate.serializer(), delegate.deserializer(), false);
        }

        ApicurioProtobufSerde(Serializer<Object> serializer, Deserializer<Object> deserializer, boolean confluentWireFormat) {
            super(serializer, deserializer);
            this.confluentWireFormat = confluentWireFormat;
        }

        @SuppressWarnings("unchecked")
        private static Serializer<Object> serializer(RegistryClientFacade registryClient, boolean confluentWireFormat) {
            final var serializer = (Serializer<Object>) (Serializer<?>) (registryClient != null ? new ProtobufKafkaSerializer<>(registryClient, new ApicurioProtobufTextSchemaResolver()) : new ProtobufKafkaSerializer<>(new ApicurioProtobufTextSchemaResolver()));
            return confluentWireFormat ? ApicurioProtobufWireFormat.shortFirstIndex(serializer) : serializer;
        }

        @Override
        protected Map<String, Object> modifyConfigs(Map<String, Object> configs, boolean isKey) {
            return ApicurioProtobufWireFormat.withSettings(withDefaults(configs), confluentWireFormat);
        }

        static Map<String, Object> withDefaults(Map<String, Object> configs) {
            // The schema id goes in the value as a 4-byte content id; the provider stops on other settings.
            configs.putIfAbsent(SchemaResolverConfig.ARTIFACT_RESOLVER_STRATEGY, TopicIdStrategy.class.getCanonicalName());
            configs.putIfAbsent(KafkaSerdeConfig.ENABLE_HEADERS, false);
            configs.putIfAbsent(SerdeConfig.USE_ID, "contentId");
            configs.putIfAbsent(SerdeConfig.ID_HANDLER, Default4ByteIdHandler.class.getCanonicalName());
            return configs;
        }
    }
}
