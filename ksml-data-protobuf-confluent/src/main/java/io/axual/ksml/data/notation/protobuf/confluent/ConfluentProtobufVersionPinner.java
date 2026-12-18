package io.axual.ksml.data.notation.protobuf.confluent;

/*-
 * ========================LICENSE_START=================================
 * KSML Data Library - Protobuf Confluent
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

import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Message;
import io.axual.ksml.data.exception.DataException;
import io.axual.ksml.data.notation.protobuf.ProtobufMessageIndexes;
import io.axual.ksml.data.notation.protobuf.ProtobufVersionPinner;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import io.confluent.kafka.schemaregistry.protobuf.ProtobufSchema;
import io.confluent.kafka.schemaregistry.utils.QualifiedSubject;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.serializers.protobuf.KafkaProtobufSerializer;
import io.confluent.kafka.serializers.protobuf.KafkaProtobufSerializerConfig;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.serialization.Serializer;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Picks the registered version that a Confluent Protobuf notation writes, when the notation does not register
 * schemas. The local schema is first looked up in its normalized form; when the registry does not know it, the
 * versions of the subject are compared by shape.
 */
final class ConfluentProtobufVersionPinner extends ProtobufVersionPinner<String> {
    private final SchemaRegistryClient client;
    private final Map<String, Object> serdeConfigs;
    private final KafkaProtobufSerializerConfig config;

    private ConfluentProtobufVersionPinner(String entryName, SchemaRegistryClient client, Map<String, Object> serdeConfigs) {
        super(entryName);
        this.client = client;
        this.serdeConfigs = serdeConfigs;
        this.config = new KafkaProtobufSerializerConfig(serdeConfigs);
    }

    /**
     * Returns a picker when the notation writes to subjects that it does not own.
     *
     * @param entryName    the name of the notation entry
     * @param client       the guarded registry client, or null when no registry is set
     * @param serdeConfigs the serde settings of the notation
     * @return the picker, or null when the notation registers schemas, or when the settings pick the version
     */
    static ConfluentProtobufVersionPinner create(String entryName, SchemaRegistryClient client, Map<String, ?> serdeConfigs) {
        if (client == null || serdeConfigs == null) return null;
        final var configs = new HashMap<String, Object>(serdeConfigs);
        final var config = new KafkaProtobufSerializerConfig(configs);
        if (config.autoRegisterSchema() || config.useLatestVersion() || config.useSchemaId() >= 0
                || config.useSchemaGuid() != null || config.getLatestWithMetadataSpec() != null) {
            return null;
        }
        return new ConfluentProtobufVersionPinner(entryName, client, configs);
    }

    @Override
    protected String subject(String topic, boolean isKey, Descriptor local) {
        final var strategy = isKey ? config.keySubjectNameStrategy() : config.valueSubjectNameStrategy();
        // As the serializer does in configure: a strategy that asks the registry, such as AssociatedNameStrategy, needs the client
        strategy.setSchemaRegistryClient(client);
        final var subject = strategy.subjectName(topic, isKey, new ProtobufSchema(local));
        // Same as the Confluent serializer: the context of the context name strategy goes in front of the subject
        final var context = QualifiedSubject.normalizeContext(config.contextNameStrategy().contextName(topic));
        if (context == null) return subject;
        return subject != null ? context + subject : context;
    }

    @Override
    protected String describe(String subject) {
        return "subject '" + subject + "'";
    }

    @Override
    protected RegisteredVersion lookup(String subject, Descriptor local) throws Exception {
        final var schema = new ProtobufSchema(local);
        try {
            final var id = client.getId(subject, schema, true);
            final var version = client.getVersion(subject, schema, true);
            return new RegisteredVersion(String.valueOf(version), id);
        } catch (RestClientException e) {
            // The registry does not know the local schema, so the versions are compared by shape
            if (e.getStatus() >= 400 && e.getStatus() < 500) return null;
            throw e;
        }
    }

    @Override
    protected List<RegisteredVersion> versions(String subject) throws Exception {
        final List<Integer> numbers;
        try {
            numbers = client.getAllVersions(subject);
        } catch (RestClientException e) {
            if (e.getStatus() == 404) return List.of();
            throw e;
        }
        final var result = new ArrayList<RegisteredVersion>();
        for (var index = numbers.size() - 1; index >= 0; index--) {
            final var metadata = client.getSchemaMetadata(subject, numbers.get(index));
            result.add(new RegisteredVersion(String.valueOf(metadata.getVersion()), metadata.getId()));
        }
        return result;
    }

    @Override
    protected Descriptor message(String subject, RegisteredVersion version, String fullName) throws Exception {
        final var schema = client.getSchemaBySubjectAndId(subject, (int) version.id());
        if (!(schema instanceof ProtobufSchema protobufSchema)) {
            throw new DataException("Schema id " + version.id() + " is a " + schema.schemaType() + " schema, not a Protobuf schema");
        }
        try {
            final var message = protobufSchema.toDescriptor(fullName);
            // The serializer writes only messages of the main schema, not of the schemas it imports
            if (message == null || !message.getFile().getName().equals(protobufSchema.toDescriptor().getFile().getName())) return null;
            return message;
        } catch (RuntimeException e) {
            throw new DataException("Schema id " + version.id() + " can not be parsed: " + e.getMessage(), e);
        }
    }

    @Override
    protected String indexMismatch(String subject, RegisteredVersion version, String fullName) throws Exception {
        if (!(client.getSchemaBySubjectAndId(subject, (int) version.id()) instanceof ProtobufSchema schema)) return null;
        // As the serializer and a Confluent reader do, so a wrong index stops KSML before the first record
        final var indexes = schema.toMessageIndexes(fullName, false);
        String found;
        try {
            found = schema.toMessageName(indexes);
        } catch (IllegalArgumentException _) {
            found = null;
        }
        return fullName.equals(found) ? null : ProtobufMessageIndexes.mismatchText(fullName, indexes.indexes(), found);
    }

    @Override
    protected boolean notFound(Exception error) {
        return error instanceof RestClientException restError && restError.getStatus() == 404;
    }

    @Override
    protected Serializer<Object> createSerializer(String subject, RegisteredVersion version, boolean isKey) {
        final var configs = new HashMap<>(serdeConfigs);
        configs.put(AbstractKafkaSchemaSerDeConfig.AUTO_REGISTER_SCHEMAS, false);
        configs.put(AbstractKafkaSchemaSerDeConfig.USE_SCHEMA_ID, (int) version.id());
        configs.put(AbstractKafkaSchemaSerDeConfig.NORMALIZE_SCHEMAS, false);
        final var serializer = new PinnedSerializer(client, subject, (int) version.id());
        serializer.configure(configs, isKey);
        @SuppressWarnings("unchecked") final var result = (Serializer<Object>) (Serializer<?>) serializer;
        return result;
    }

    /**
     * Writes with the registered schema of the picked version, under the subject of the picker. The registered
     * schema carries its references, so the imports of the local schema are not looked up again by their text.
     */
    private static final class PinnedSerializer extends KafkaProtobufSerializer<Message> {
        private final SchemaRegistryClient client;
        private final String subject;
        private final int id;

        private PinnedSerializer(SchemaRegistryClient client, String subject, int id) {
            super(client);
            this.client = client;
            this.subject = subject;
            this.id = id;
        }

        @Override
        public byte[] serialize(String topic, Headers headers, Message message) {
            final ProtobufSchema registered;
            try {
                registered = (ProtobufSchema) client.getSchemaBySubjectAndId(subject, id);
            } catch (IOException | RestClientException e) {
                throw new SerializationException("Error serializing Protobuf message", e);
            }
            return serializeImpl(subject, topic, isKey, headers, message, registered);
        }
    }
}
