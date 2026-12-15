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

import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Message;
import io.axual.ksml.TopologyGenerator;
import io.axual.ksml.data.notation.NotationContext;
import io.axual.ksml.data.notation.avro.AvroNotation;
import io.axual.ksml.data.notation.avro.confluent.ConfluentAvroNotationProvider;
import io.axual.ksml.data.notation.binary.BinaryNotation;
import io.axual.ksml.data.notation.confluent.MockConfluentSchemaRegistryClient;
import io.axual.ksml.data.notation.json.JsonNotation;
import io.axual.ksml.data.notation.protobuf.ProtobufNotation;
import io.axual.ksml.definition.parser.TopologyDefinitionParser;
import io.axual.ksml.execution.ExecutionContext;
import io.axual.ksml.generator.InternalTopics;
import io.axual.ksml.generator.TopologyDefinition;
import io.axual.ksml.generator.YAMLObjectMapper;
import io.axual.ksml.parser.ParseNode;
import io.axual.ksml.python.PythonContextConfig;
import io.axual.ksml.type.UserType;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.test.TestRecord;
import tools.jackson.databind.JsonNode;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Properties;

/**
 * Runs one KSML definition in a {@link TopologyTestDriver}, with the notation {@code protobuf} of one flavour, and
 * gives the tools to write records as an outside producer and to read them as an outside consumer.
 */
final class ConformanceRun implements AutoCloseable {
    static final String APP_ID = "conformance";

    private final ConformanceFlavour.Registry registry;
    private final TopologyGenerator generator;
    private final TopologyTestDriver driver;

    private ConformanceRun(ConformanceFlavour.Registry registry, TopologyGenerator generator, TopologyTestDriver driver) {
        this.registry = registry;
        this.generator = generator;
        this.driver = driver;
    }

    /**
     * Registers the notations and starts the definition.
     *
     * @param flavour         the notation that {@code protobuf} stands for
     * @param schemaDirectory the folder with the {@code .proto} files of KSML
     * @param settings        the notation settings, empty for the defaults
     * @param definition      the KSML definition
     * @param stateDirectory  the state folder of Kafka Streams
     * @return the started run; close it when done
     */
    static ConformanceRun start(ConformanceFlavour flavour, Path schemaDirectory, Map<String, String> settings, String definition, Path stateDirectory) {
        return start(flavour, schemaDirectory, settings, Map.of(), definition, stateDirectory);
    }

    /**
     * Starts a run with more notation entries of the same flavour, on the same registry.
     *
     * @param extraEntries the settings of each extra notation entry, by entry name
     */
    static ConformanceRun start(ConformanceFlavour flavour, Path schemaDirectory, Map<String, String> settings,
                                Map<String, Map<String, String>> extraEntries, String definition, Path stateDirectory) {
        final var registry = flavour.newRegistry();
        final var context = ExecutionContext.INSTANCE;
        context.schemaLibrary().schemaDirectory(schemaDirectory.toString());
        final var jsonNotation = new JsonNotation(new NotationContext());
        context.notationLibrary().register(JsonNotation.NOTATION_NAME, jsonNotation);
        context.notationLibrary().register(UserType.DEFAULT_NOTATION, new BinaryNotation(new NotationContext(), jsonNotation::serde));
        final var avroRegistry = new MockConfluentSchemaRegistryClient();
        context.notationLibrary().register(AvroNotation.NOTATION_NAME,
                new ConfluentAvroNotationProvider(avroRegistry).createNotation(new NotationContext(avroRegistry.configs())));
        TopologyGenerator generator = null;
        try {
            context.notationLibrary().register(ProtobufNotation.NOTATION_NAME,
                    registry.notation(ProtobufNotation.NOTATION_NAME, settings, context.internalTopicNames()));
            extraEntries.forEach((name, entrySettings) ->
                    context.notationLibrary().register(name, registry.notation(name, entrySettings, context.internalTopicNames())));
            generator = new TopologyGenerator(APP_ID, null, PythonContextConfig.builder().build());
            final var topology = generator.create(new StreamsBuilder(), Map.<String, TopologyDefinition>of("definition", parse(definition)));
            context.internalTopicNames().set(InternalTopics.serdeNamesOf(topology.describe(), APP_ID));
            final var props = new Properties();
            props.put(StreamsConfig.APPLICATION_ID_CONFIG, APP_ID);
            props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");
            props.put(StreamsConfig.STATE_DIR_CONFIG, stateDirectory.toString());
            return new ConformanceRun(registry, generator, new TopologyTestDriver(topology, props));
        } catch (RuntimeException e) {
            if (generator != null) generator.close();
            reset();
            throw e;
        }
    }

    private static TopologyDefinition parse(String definition) {
        return new TopologyDefinitionParser("conformance")
                .parse(ParseNode.fromRoot(YAMLObjectMapper.INSTANCE.readValue(definition, JsonNode.class), "conformance"));
    }

    private static void reset() {
        ExecutionContext.INSTANCE.internalTopicNames().set(null);
        ExecutionContext.INSTANCE.schemaLibrary().schemaDirectory("");
    }

    ConformanceFlavour.Registry registry() {
        return registry;
    }

    TopologyTestDriver driver() {
        return driver;
    }

    /**
     * Writes a message as a producer outside KSML does, with the registry serializer, so the writer's schema is
     * registered under the subject of the topic.
     */
    void produce(String topic, String key, Message message) {
        final var headers = new RecordHeaders();
        final var bytes = registry.producer(false).serialize(topic, headers, message);
        driver.createInputTopic(topic, new StringSerializer(), new ByteArraySerializer())
                .pipeInput(new TestRecord<>(key, bytes, headers));
    }

    /**
     * Writes a record with a Protobuf key and a Protobuf value, both with the registry serializer.
     */
    void produce(String topic, Message key, Message value) {
        final var headers = new RecordHeaders();
        final var keyBytes = registry.producer(true).serialize(topic, headers, key);
        final var valueBytes = registry.producer(false).serialize(topic, headers, value);
        driver.createInputTopic(topic, new ByteArraySerializer(), new ByteArraySerializer())
                .pipeInput(new TestRecord<>(keyBytes, valueBytes, headers));
    }

    void produceBytes(String topic, byte[] key, byte[] value) {
        driver.createInputTopic(topic, new ByteArraySerializer(), new ByteArraySerializer()).pipeInput(key, value);
    }

    void produceString(String topic, String key, String value) {
        driver.createInputTopic(topic, new StringSerializer(), new StringSerializer()).pipeInput(key, value);
    }

    List<TestRecord<byte[], byte[]>> records(String topic) {
        return driver.createOutputTopic(topic, new ByteArrayDeserializer(), new ByteArrayDeserializer()).readRecordsToList();
    }

    List<String> strings(String topic) {
        return driver.createOutputTopic(topic, new StringDeserializer(), new StringDeserializer()).readValuesToList();
    }

    /**
     * Decodes a record with a descriptor of {@code protoc}, after the header of the flavour.
     */
    DynamicMessage decode(Descriptor descriptor, byte[] data, Headers headers, boolean isKey) {
        final var header = registry.headerReader(isKey).read(data, headers);
        try {
            return DynamicMessage.parseFrom(descriptor, header.payloadInput(data));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Decodes a record as a consumer outside KSML does, with the registry deserializer and the schema that KSML
     * registered.
     */
    Message consume(String topic, byte[] data, Headers headers, boolean isKey) {
        return (Message) registry.consumer(isKey).deserialize(topic, headers, data);
    }

    @Override
    public void close() {
        try {
            driver.close();
        } finally {
            generator.close();
            reset();
        }
    }
}
