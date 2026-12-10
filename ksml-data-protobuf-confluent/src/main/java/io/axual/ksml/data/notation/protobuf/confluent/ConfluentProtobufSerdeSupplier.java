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

import io.axual.ksml.data.notation.protobuf.ProtobufHeaderReader;
import io.axual.ksml.data.notation.protobuf.ProtobufSerdeSupplier;
import io.axual.ksml.data.notation.protobuf.ProtobufVersionPinning;
import io.axual.ksml.data.notation.protobuf.ProtobufWriterSchemas;
import io.axual.ksml.data.type.DataType;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.serializers.protobuf.KafkaProtobufDeserializer;
import io.confluent.kafka.serializers.protobuf.KafkaProtobufSerializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;

import java.util.Map;

public class ConfluentProtobufSerdeSupplier implements ProtobufSerdeSupplier {
    private final SchemaRegistryClient registryClient;

    public ConfluentProtobufSerdeSupplier(SchemaRegistryClient registryClient) {
        this.registryClient = registryClient;
    }

    @Override
    public Serde<Object> get(DataType type, boolean isKey) {
        return (Serde) Serdes.serdeFrom(
                registryClient != null ? new KafkaProtobufSerializer<>(registryClient) : new KafkaProtobufSerializer<>(),
                registryClient != null ? new KafkaProtobufDeserializer<>(registryClient) : new KafkaProtobufDeserializer<>());
    }

    @Override
    public ProtobufVersionPinning versionPinner(String entryName, Map<String, ?> serdeConfigs) {
        return ConfluentProtobufVersionPinner.create(entryName, registryClient, serdeConfigs);
    }

    @Override
    public ProtobufHeaderReader headerReader(boolean isKey) {
        return new ConfluentProtobufHeaderReader(isKey);
    }

    @Override
    public ProtobufWriterSchemas writerSchemas(Map<String, ?> serdeConfigs) {
        return registryClient != null ? new ConfluentWriterSchemas(registryClient) : null;
    }
}
