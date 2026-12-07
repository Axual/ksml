package io.axual.ksml.testrunner;

/*-
 * ========================LICENSE_START=================================
 * KSML Test Runner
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

import com.google.protobuf.DynamicMessage;
import io.axual.ksml.data.exception.BaseException;
import io.axual.ksml.data.exception.DataException;
import io.axual.ksml.data.notation.NotationContext;
import io.axual.ksml.data.notation.vendor.VendorNotationProvider;
import io.axual.ksml.data.schema.DataSchema;
import io.axual.ksml.data.notation.avro.AvroNotation;
import io.axual.ksml.data.notation.avro.confluent.ConfluentAvroNotationProvider;
import io.axual.ksml.data.notation.binary.BinaryNotation;
import io.axual.ksml.data.notation.confluent.MockConfluentSchemaRegistryClient;
import io.axual.ksml.data.notation.json.JsonNotation;
import io.axual.ksml.data.notation.protobuf.ProtobufSerdeSupplier;
import io.axual.ksml.data.notation.protobuf.ProtobufStructSchema;
import io.axual.ksml.data.notation.protobuf.apicurio.ApicurioProtobufNotationProvider;
import io.axual.ksml.data.notation.protobuf.apicurio.ApicurioProtobufSerdeSupplier;
import io.axual.ksml.data.notation.protobuf.confluent.ConfluentProtobufNotationProvider;
import io.axual.ksml.data.notation.protobuf.confluent.ConfluentProtobufSerdeSupplier;
import io.axual.ksml.execution.ExecutionContext;
import io.axual.ksml.notation.MockApicurioSchemaRegistryClient;
import io.axual.ksml.type.UserType;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

/**
 * Sets up the KSML execution context for test runs, registering notations
 * and schema directories. Follows the same pattern as KSMLTestExtension.
 */
@Slf4j
public class TestExecutionContext {
    static final String PROTOBUF = "protobuf";
    static final String PROTOBUF_CF = "protobuf_cf";

    private record ProtobufEntry(ProtobufSerdeSupplier serdeSupplier, Map<String, String> configs) {
    }

    @Getter(AccessLevel.PACKAGE)
    private MockConfluentSchemaRegistryClient registryClient;
    @Getter(AccessLevel.PACKAGE)
    private MockApicurioSchemaRegistryClient apicurioClient;
    private final Map<String, ProtobufEntry> protobufNotations = new HashMap<>();
    private final List<String> suiteNotations = new ArrayList<>();

    /**
     * Initialize the execution context with all required notations, optional schema directory,
     * and topic type map for mock registry population.
     *
     * @param schemaDirectory optional path to schema files, or null
     * @param topicTypeMap    merged map of topic types from registry and produce blocks
     */
    public void setup(String schemaDirectory, Map<String, StreamDefinition> topicTypeMap) {
        setup(schemaDirectory, Map.of(), topicTypeMap);
    }

    /**
     * Initialize the execution context with all required notations, the notations of the suite, optional schema
     * directory, and topic type map for mock registry population.
     *
     * @param schemaDirectory optional path to schema files, or null
     * @param notations       the notations block of the suite, by name; may be null
     * @param topicTypeMap    merged map of topic types from registry and produce blocks
     */
    public void setup(String schemaDirectory, Map<String, NotationDefinition> notations, Map<String, StreamDefinition> topicTypeMap) {
        log.debug("Setting up test execution context");

        // Register JSON and Binary notations
        var jsonNotation = new JsonNotation(new NotationContext());
        ExecutionContext.INSTANCE.notationLibrary().register(UserType.DEFAULT_NOTATION,
                new BinaryNotation(new NotationContext(), jsonNotation::serde));
        ExecutionContext.INSTANCE.notationLibrary().register(JsonNotation.NOTATION_NAME, jsonNotation);

        // Register Avro notation with mock schema registry under both "avro" and "confluent_avro"
        registryClient = new MockConfluentSchemaRegistryClient();
        var provider = new ConfluentAvroNotationProvider(registryClient);
        var context = new NotationContext(registryClient.configs());
        var mockAvroNotation = provider.createNotation(context);
        ExecutionContext.INSTANCE.notationLibrary().register(AvroNotation.NOTATION_NAME, mockAvroNotation);
        ExecutionContext.INSTANCE.notationLibrary().register("confluent_avro", mockAvroNotation);
        ExecutionContext.INSTANCE.notationLibrary().register("apicurio_avro", mockAvroNotation);

        // Register Protobuf notations: Apicurio on its own mock, Confluent on the same mock as Avro
        apicurioClient = new MockApicurioSchemaRegistryClient();
        protobufNotations.clear();
        registerProtobuf(PROTOBUF, NotationDefinition.APICURIO_PROTOBUF, Map.of());
        registerProtobuf(NotationDefinition.APICURIO_PROTOBUF, NotationDefinition.APICURIO_PROTOBUF, Map.of());
        registerProtobuf(PROTOBUF_CF, NotationDefinition.CONFLUENT_PROTOBUF, Map.of());
        registerProtobuf(NotationDefinition.CONFLUENT_PROTOBUF, NotationDefinition.CONFLUENT_PROTOBUF, Map.of());
        if (notations != null) {
            notations.forEach((name, definition) -> {
                registerProtobuf(name, definition.type(), definition.settings());
                suiteNotations.add(name);
            });
        }

        // Register schema directory if provided
        if (schemaDirectory != null && !schemaDirectory.isEmpty()) {
            log.debug("Registering schema directory: {}", schemaDirectory);
            ExecutionContext.INSTANCE.schemaLibrary().schemaDirectory(schemaDirectory);
        } else {
            ExecutionContext.INSTANCE.schemaLibrary().schemaDirectory("");
        }

        // Populate mock registry from topic type map
        if (topicTypeMap != null && schemaDirectory != null) {
            populateMockRegistry(schemaDirectory, topicTypeMap);
        }
    }

    private void registerProtobuf(String name, String type, Map<String, String> settings) {
        final VendorNotationProvider provider;
        final ProtobufSerdeSupplier serdeSupplier;
        final Map<String, String> configs;
        if (NotationDefinition.CONFLUENT_PROTOBUF.equals(type)) {
            provider = new ConfluentProtobufNotationProvider(registryClient);
            serdeSupplier = new ConfluentProtobufSerdeSupplier(registryClient);
            configs = registryClient.configs();
        } else {
            provider = new ApicurioProtobufNotationProvider(apicurioClient);
            serdeSupplier = new ApicurioProtobufSerdeSupplier(apicurioClient);
            configs = apicurioClient.configs();
        }

        final var accepted = provider.acceptedSettings();
        for (var setting : settings.keySet()) {
            if (!accepted.contains(setting)) {
                final var allowed = accepted.isEmpty() ? "none" : String.join(", ", new TreeSet<>(accepted));
                throw new TestDefinitionException("Notation '" + name + "' of type '" + type
                        + "' does not accept the setting '" + setting + "'. Settings this type accepts: " + allowed);
            }
        }

        final var context = new NotationContext(name, settings, null, null, null, configs,
                ExecutionContext.INSTANCE.internalTopicNames());
        try {
            ExecutionContext.INSTANCE.notationLibrary().register(name, provider.createNotation(context));
        } catch (DataException e) {
            throw new TestDefinitionException(e.getMessage(), e);
        }
        protobufNotations.put(name, new ProtobufEntry(serdeSupplier, configs));
    }

    /**
     * Populate the mock schema registries with schemas from the topic type map.
     * For each topic entry with an Avro schema reference (e.g. "avro:SensorData"),
     * loads the .avsc file from the schema directory and registers it under the
     * conventional subject name ({topic}-key or {topic}-value). Protobuf schemas
     * (e.g. "protobuf:Order") are registered under the same subject, with their imports.
     */
    private void populateMockRegistry(String schemaDirectory, Map<String, StreamDefinition> topicTypeMap) {
        for (var entry : topicTypeMap.values()) {
            registerSchema(schemaDirectory, entry.topic(), entry.keyType(), true);
            registerSchema(schemaDirectory, entry.topic(), entry.valueType(), false);
        }
    }

    private void registerSchema(String schemaDirectory, String topic, String typeString, boolean isKey) {
        if (typeString == null || !typeString.contains(":")) {
            return;
        }
        var parts = typeString.split(":", 2);
        if (protobufNotations.containsKey(parts[0])) {
            registerProtobufSchema(parts[0], parts[1], topic, typeString, isKey);
        } else if (parts[0].toLowerCase().contains("avro")) {
            registerAvroSchema(schemaDirectory, parts[1], topic, typeString, isKey);
        }
    }

    private void registerAvroSchema(String schemaDirectory, String schemaName, String topic, String typeString, boolean isKey) {
        var suffix = isKey ? "-key" : "-value";
        var subject = topic + suffix;
        var schemaFile = Path.of(schemaDirectory, schemaName + ".avsc");

        if (!Files.exists(schemaFile)) {
            throw new TestDefinitionException(
                    "Schema file not found for registry entry: " + schemaFile
                            + " (topic=" + topic + ", type=" + typeString + ")");
        }

        try {
            var schemaString = Files.readString(schemaFile);
            var parsedSchema = registryClient.parseSchema("AVRO", schemaString, List.of());
            if (parsedSchema.isPresent()) {
                registryClient.register(subject, parsedSchema.get());
                log.debug("Registered schema '{}' under subject '{}'", schemaName, subject);
            } else {
                throw new TestDefinitionException(
                        "Failed to parse Avro schema from " + schemaFile + " for subject " + subject);
            }
        } catch (IOException | io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException e) {
            throw new TestDefinitionException(
                    "Failed to register schema for subject '" + subject + "': " + e.getMessage(), e);
        }
    }

    /**
     * Registers the .proto of a stream as a producer would: the serializer of the registry writes an empty message
     * of the schema, which registers the schema and its imports under the subject of the topic.
     */
    private void registerProtobufSchema(String notationName, String schemaName, String topic, String typeString, boolean isKey) {
        final var notation = ExecutionContext.INSTANCE.notationLibrary().get(notationName);
        final DataSchema found;
        try {
            found = ExecutionContext.INSTANCE.schemaLibrary().getSchema(notation, schemaName, false);
        } catch (BaseException e) {
            throw new TestDefinitionException("Protobuf schema not found for stream: " + e.getMessage()
                    + " (topic=" + topic + ", type=" + typeString + ")", e);
        }
        if (!(found instanceof ProtobufStructSchema schema)) {
            throw new TestDefinitionException("Schema '" + schemaName + "' is not a Protobuf message (topic="
                    + topic + ", type=" + typeString + ")");
        }

        final var entry = protobufNotations.get(notationName);
        try (var serializer = entry.serdeSupplier().get(null, isKey).serializer()) {
            serializer.configure(new HashMap<>(entry.configs()), isKey);
            serializer.serialize(topic, DynamicMessage.getDefaultInstance(schema.descriptor()));
            log.debug("Registered Protobuf schema '{}' for topic '{}'", schemaName, topic);
        } catch (RuntimeException e) {
            throw new TestDefinitionException("Failed to register Protobuf schema '" + schemaName + "' for topic '"
                    + topic + "': " + e.getMessage(), e);
        }
    }

    /**
     * Reset the execution context for test isolation.
     */
    public void cleanup() {
        log.debug("Cleaning up test execution context");
        ExecutionContext.INSTANCE.schemaLibrary().schemaDirectory("");
        ExecutionContext.INSTANCE.internalTopicNames().set(null);
        suiteNotations.forEach(ExecutionContext.INSTANCE.notationLibrary()::unregister);
        suiteNotations.clear();
        protobufNotations.clear();
        registryClient = null;
        apicurioClient = null;
    }
}
