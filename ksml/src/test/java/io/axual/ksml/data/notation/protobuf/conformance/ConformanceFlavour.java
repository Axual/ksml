package io.axual.ksml.data.notation.protobuf.conformance;

/*-
 * ========================LICENSE_START=================================
 * KSML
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

import io.apicurio.registry.resolver.client.RegistryArtifactReference;
import io.apicurio.registry.serde.Default4ByteIdHandler;
import io.apicurio.registry.serde.config.SerdeConfig;
import io.apicurio.registry.serde.kafka.config.KafkaSerdeConfig;
import io.axual.ksml.data.notation.InternalTopicNames;
import io.axual.ksml.data.notation.Notation;
import io.axual.ksml.data.notation.NotationContext;
import io.axual.ksml.data.notation.NotationSettings;
import io.axual.ksml.data.notation.confluent.MockConfluentSchemaRegistryClient;
import io.axual.ksml.data.notation.protobuf.ProtobufHeaderReader;
import io.axual.ksml.data.notation.protobuf.ProtobufNotation;
import io.axual.ksml.data.notation.protobuf.ProtobufSerdeSupplier;
import io.axual.ksml.data.notation.protobuf.apicurio.ApicurioProtobufNotationProvider;
import io.axual.ksml.data.notation.protobuf.apicurio.ApicurioProtobufSerdeSupplier;
import io.axual.ksml.data.notation.protobuf.confluent.ConfluentProtobufNotationProvider;
import io.axual.ksml.data.notation.protobuf.confluent.ConfluentProtobufSerdeSupplier;
import io.axual.ksml.notation.MockApicurioSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaReference;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serializer;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * The notations of the conformance suite, each with its own registry in memory. Every case runs once for each.
 * {@link #APICURIO_CONFLUENT_WIRE} is {@code apicurio_protobuf} with {@code wireFormat: confluent}.
 */
enum ConformanceFlavour {
    APICURIO("apicurio_protobuf", false),
    APICURIO_CONFLUENT_WIRE("apicurio_protobuf", true),
    CONFLUENT("confluent_protobuf", false);

    private final String notationType;
    private final boolean confluentWire;

    ConformanceFlavour(String notationType, boolean confluentWire) {
        this.notationType = notationType;
        this.confluentWire = confluentWire;
    }

    String notationType() {
        return notationType;
    }

    /**
     * @return the notation type, with the wire format when it is not the default of the type
     */
    String fileName() {
        return confluentWire ? notationType + "-confluent-wire" : notationType;
    }

    @Override
    public String toString() {
        return confluentWire ? notationType + " wireFormat confluent" : notationType;
    }

    Registry newRegistry() {
        return this == CONFLUENT ? new ConfluentRegistry() : new ApicurioRegistry(confluentWire);
    }

    /**
     * One registry in memory, with the serdes that a producer and a consumer outside KSML use.
     */
    abstract static sealed class Registry permits ApicurioRegistry, ConfluentRegistry {
        abstract Map<String, String> configs();

        abstract ProtobufSerdeSupplier serdeSupplier();

        /**
         * @param entryName the name of the notation entry
         * @param settings  the notation settings, such as {@code extraFields}
         * @param internal  the internal topics of the app
         * @return the notation of this registry
         */
        abstract Notation notation(String entryName, Map<String, String> settings, InternalTopicNames internal);

        /**
         * @param subject the subject or artifact id, such as {@code output-value}
         * @return the text of the newest schema under the subject, or {@code null}
         */
        abstract String latestSchema(String subject);

        /**
         * @param subject the subject or artifact id
         * @return the subjects or artifact ids that the newest schema refers to
         */
        abstract List<String> latestReferences(String subject);

        /**
         * @return every subject or artifact id in the registry, sorted
         */
        abstract List<String> subjects();

        Serializer<Object> producer(boolean isKey) {
            final var serializer = serdeSupplier().get(null, isKey).serializer();
            serializer.configure(new HashMap<>(configs()), isKey);
            return serializer;
        }

        Deserializer<Object> consumer(boolean isKey) {
            final var deserializer = serdeSupplier().get(null, isKey).deserializer();
            deserializer.configure(new HashMap<>(configs()), isKey);
            return deserializer;
        }

        ProtobufHeaderReader headerReader(boolean isKey) {
            return serdeSupplier().headerReader(isKey);
        }

        static NotationContext context(String entryName, Map<String, String> settings, Map<String, String> configs, InternalTopicNames internal) {
            return new NotationContext(entryName, settings, null, null, null, configs, internal);
        }
    }

    static final class ApicurioRegistry extends Registry {
        private final MockApicurioSchemaRegistryClient client = new MockApicurioSchemaRegistryClient();
        private final boolean confluentWire;

        ApicurioRegistry(boolean confluentWire) {
            this.confluentWire = confluentWire;
        }

        @Override
        Map<String, String> configs() {
            return client.configs();
        }

        @Override
        ProtobufSerdeSupplier serdeSupplier() {
            return new ApicurioProtobufSerdeSupplier(client, confluentWire);
        }

        @Override
        Notation notation(String entryName, Map<String, String> settings, InternalTopicNames internal) {
            final var withWireFormat = new HashMap<>(settings);
            if (confluentWire) withWireFormat.putIfAbsent(NotationSettings.WIRE_FORMAT, "confluent");
            return new ApicurioProtobufNotationProvider(client).createNotation(context(entryName, withWireFormat, configs(), internal));
        }

        /**
         * @return the header reader of the other wire format, for a second notation entry
         */
        ProtobufHeaderReader otherWireHeaderReader(boolean isKey) {
            return new ApicurioProtobufSerdeSupplier(client, !confluentWire).headerReader(isKey);
        }

        @Override
        Deserializer<Object> consumer(boolean isKey) {
            if (!confluentWire) return super.consumer(isKey);
            final var deserializer = IndexReadingApicurioDeserializer.create(client);
            final var configs = new HashMap<String, Object>(configs());
            configs.put(SerdeConfig.READ_TYPE_REF, false);
            configs.put(SerdeConfig.READ_INDEXES, true);
            configs.put(KafkaSerdeConfig.ENABLE_HEADERS, false);
            configs.put(SerdeConfig.USE_ID, "contentId");
            configs.put(SerdeConfig.ID_HANDLER, Default4ByteIdHandler.class.getName());
            deserializer.configure(configs, isKey);
            return deserializer;
        }

        @Override
        String latestSchema(String subject) {
            return client.latestSchema(subject);
        }

        @Override
        List<String> latestReferences(String subject) {
            return client.latestReferences(subject).stream().map(RegistryArtifactReference::getName).toList();
        }

        @Override
        List<String> subjects() {
            return client.artifactIds();
        }
    }

    static final class ConfluentRegistry extends Registry {
        private final MockConfluentSchemaRegistryClient client = new MockConfluentSchemaRegistryClient();

        @Override
        Map<String, String> configs() {
            return client.configs();
        }

        @Override
        ProtobufSerdeSupplier serdeSupplier() {
            return new ConfluentProtobufSerdeSupplier(client);
        }

        @Override
        Notation notation(String entryName, Map<String, String> settings, InternalTopicNames internal) {
            return new ConfluentProtobufNotationProvider(client).createNotation(context(entryName, settings, configs(), internal));
        }

        @Override
        String latestSchema(String subject) {
            try {
                return client.getLatestSchemaMetadata(subject).getSchema();
            } catch (IOException | RestClientException _) {
                return null;
            }
        }

        @Override
        List<String> latestReferences(String subject) {
            try {
                return client.getLatestSchemaMetadata(subject).getReferences().stream().map(SchemaReference::getName).toList();
            } catch (IOException | RestClientException _) {
                return List.of();
            }
        }

        @Override
        List<String> subjects() {
            try {
                return client.getAllSubjects().stream().sorted().toList();
            } catch (IOException | RestClientException e) {
                throw new IllegalStateException(e);
            }
        }
    }

    /**
     * @return the name of the notation in a test definition
     */
    static String notationName() {
        return ProtobufNotation.NOTATION_NAME;
    }
}
