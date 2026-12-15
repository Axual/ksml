package io.axual.ksml.testutil;

/*-
 * ========================LICENSE_START=================================
 * KSML
 * %%
 * Copyright (C) 2021 - 2024 Axual B.V.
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

import tools.jackson.databind.JsonNode;
import com.google.common.collect.ImmutableMap;
import io.axual.ksml.TopologyGenerator;
import io.axual.ksml.data.mapper.DataObjectFlattener;
import io.axual.ksml.data.mapper.DataTypeFlattener;
import io.axual.ksml.data.notation.NotationContext;
import io.axual.ksml.data.notation.avro.AvroNotation;
import io.axual.ksml.data.notation.avro.confluent.ConfluentAvroNotationProvider;
import io.axual.ksml.data.notation.avro.confluent.ConfluentAvroSerdeSupplier;
import io.axual.ksml.data.notation.confluent.MockConfluentSchemaRegistryClient;
import io.axual.ksml.data.notation.jsonschema.JsonSchemaNotation;
import io.axual.ksml.data.notation.jsonschema.apicurio.ApicurioJsonSchemaNotationProvider;
import io.axual.ksml.notation.MockApicurioSchemaRegistryClient;
import io.axual.ksml.data.notation.protobuf.ProtobufNotation;
import io.axual.ksml.data.notation.protobuf.apicurio.ApicurioProtobufNotationProvider;
import io.axual.ksml.definition.parser.TopologyDefinitionParser;
import io.axual.ksml.execution.ExecutionContext;
import io.axual.ksml.generator.YAMLObjectMapper;
import io.axual.ksml.parser.ParseNode;
import io.axual.ksml.python.PythonContextConfig;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.IntegerDeserializer;
import org.apache.kafka.common.serialization.IntegerSerializer;
import org.apache.kafka.common.serialization.LongDeserializer;
import org.apache.kafka.common.serialization.LongSerializer;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.graalvm.home.Version;
import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.BeforeEachCallback;
import org.junit.jupiter.api.extension.ConditionEvaluationResult;
import org.junit.jupiter.api.extension.ExecutionCondition;
import org.junit.jupiter.api.extension.ExtensionContext;

import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/**
 * A test extension supporting tests annotated with {@link KSMLTopologyTest}.
 * Instances of this extension are created by {@link KSMLTopologyTestContextProvider}.
 */
@Slf4j
public class KSMLTopologyTestExtension implements ExecutionCondition, BeforeEachCallback, AfterEachCallback {

    private final DataObjectFlattener dataMapper = new DataObjectFlattener();
    private final DataTypeFlattener typeMapper = new DataTypeFlattener();
    private final Set<Field> modifiedFields = new HashSet<>();

    private TopologyTestDriver topologyTestDriver;
    // Closed after the test driver, to free the Python contexts of the topology
    private TopologyGenerator topologyGenerator;

    /**
     * Map of annotated {@link TestInputTopic} field names to their annotation.
     */
    private final Map<String, KSMLTopic> inputTopics;

    /**
     * Map of annotated {@link org.apache.kafka.streams.TestOutputTopic} to their annotations.
     */
    private final Map<String, KSMLTopic> outputTopics;

    /**
     * If present, name of a field of type {@link TopologyTestDriver} which should be linked by the extension.
     */
    private final String testDriverRef;

    private final String schemaDirectory;

    private final String topologyName;

    private final String modulesDirectory;

    public KSMLTopologyTestExtension(final String schemaDirectory, final String modulesDirectory, final String topologyName, final Map<String, KSMLTopic> inputTopics, final Map<String, KSMLTopic> outputTopics, final String testDriverRef) {
        this.inputTopics = inputTopics;
        this.outputTopics = outputTopics;
        this.schemaDirectory = schemaDirectory;
        this.topologyName = topologyName;
        this.testDriverRef = testDriverRef;
        this.modulesDirectory = modulesDirectory;
    }

    /**
     * Check if the test(s) are running on GraalVM.
     *
     * @param extensionContext the extension context
     * @return enabled only if the test is running on GraalVM
     */
    @Override
    public ConditionEvaluationResult evaluateExecutionCondition(final ExtensionContext extensionContext) {
        if (extensionContext.getTestMethod().isEmpty()) {
            // at class level verification
            log.debug("Check for GraalVM");
            if (Version.getCurrent().isRelease()) {
                return ConditionEvaluationResult.enabled("running on GraalVM");
            }
            log.warn("KSML tests need GraalVM to run, test disabled");
            extensionContext.publishReportEntry("KSML tests need GraalVM, test disabled");
            return ConditionEvaluationResult.disabled("KSML tests need GraalVM to run");
        }
        return ConditionEvaluationResult.enabled("on method");
    }

    @Override
    public void beforeEach(final ExtensionContext extensionContext) throws Exception {
        String modulesDirectoryAbsolute = "";
        final var streamsBuilder = TestStreamsBuilder.create();
        if (extensionContext.getTestMethod().isEmpty()) {
            return;
        }

        // get the annotation on the method
        log.debug("Setting up KSML test");
        final var method = extensionContext.getTestMethod().get();
        final var methodName = method.getName();

        if (!KSMLTopologyTestInvocationContext.NO_SCHEMAS.equals(schemaDirectory)) {
            log.debug("Annotated schema directory variable: `{}`", schemaDirectory);
            final var schemaDirectoryURI = ClassLoader.getSystemResource(schemaDirectory).toURI();
            final var schemaDirectoryAbsolute = schemaDirectoryURI.getPath();
            ExecutionContext.INSTANCE.schemaLibrary().schemaDirectory(schemaDirectoryAbsolute);
            log.debug("Registered schema directory: {}", schemaDirectoryAbsolute);
        } else {
            ExecutionContext.INSTANCE.schemaLibrary().schemaDirectory(KSMLTest.NO_SCHEMAS);
        }

        if (!KSMLTopologyTestInvocationContext.NO_MODULES.equals(modulesDirectory)) {
            log.debug("annotated modules directory variable: `{}`", modulesDirectory);
            final var modulesDirectoryURI = ClassLoader.getSystemResource(modulesDirectory).toURI();
            modulesDirectoryAbsolute = modulesDirectoryURI.getPath();
        }

        final var confluentSrClient = new MockConfluentSchemaRegistryClient();
        final var avroProvider = new ConfluentAvroNotationProvider(confluentSrClient);
        final var avroContext = new NotationContext(dataMapper, typeMapper, confluentSrClient.configs());
        final var mockAvroNotation = avroProvider.createNotation(avroContext);
        ExecutionContext.INSTANCE.notationLibrary().register(AvroNotation.NOTATION_NAME, mockAvroNotation);

        final var apicurioSrClient = new MockApicurioSchemaRegistryClient();
        final var jsonSchemaProvider = new ApicurioJsonSchemaNotationProvider(apicurioSrClient);
        final var jsonSchemaContext = new NotationContext(dataMapper, typeMapper, apicurioSrClient.configs());
        final var mockJsonSchemaNotation = jsonSchemaProvider.createNotation(jsonSchemaContext);
        ExecutionContext.INSTANCE.notationLibrary().register(JsonSchemaNotation.NOTATION_NAME, mockJsonSchemaNotation);

        final var protobufProvider = new ApicurioProtobufNotationProvider(apicurioSrClient);
        final var protobufContext = new NotationContext(dataMapper, typeMapper, apicurioSrClient.configs());
        final var mockProtobufNotation = protobufProvider.createNotation(protobufContext);
        ExecutionContext.INSTANCE.notationLibrary().register(ProtobufNotation.NOTATION_NAME, mockProtobufNotation);

        // Get the KSML definition classpath relative path and load the topology into the test driver
        log.debug("Loading topology {}", topologyName);
        final var uri = ClassLoader.getSystemResource(topologyName).toURI();
        final var path = Paths.get(uri);
        final var definition = YAMLObjectMapper.INSTANCE.readValue(Files.readString(path), JsonNode.class);
        final var definitions = ImmutableMap.of("definition",
                new TopologyDefinitionParser("test").parse(ParseNode.fromRoot(definition, methodName)));

        // create a PythonContext, pass in the configured module path (PythonContextConfig handles empty string gracefully)
        PythonContextConfig pythonContextConfig = PythonContextConfig.builder()
                .modulePath(modulesDirectoryAbsolute)
                .build();
        // Build with optimization 'all', the default of the runner
        topologyGenerator = new TopologyGenerator(methodName + ".app", StreamsConfig.OPTIMIZE,
                pythonContextConfig);
        final var topology = topologyGenerator.create(streamsBuilder, definitions);
        final var description = topology.describe();
        log.info("{}", description);
        topologyTestDriver = new TopologyTestDriver(topology);

        // create in- and output topics and assign them to variables in the test
        final var testClass = extensionContext.getRequiredTestClass();
        final var testInstance = extensionContext.getRequiredTestInstance();

        log.debug("Registering annotated fields");
        for (final var entry : inputTopics.entrySet()) {
            final var fieldName = entry.getKey();
            final var ksmlTopic = entry.getValue();
            log.debug("Set variable {} to topic {}", fieldName, ksmlTopic.topic());
            final var inputTopicField = testClass.getDeclaredField(fieldName);
            inputTopicField.setAccessible(true);
            inputTopicField.set(testInstance, topologyTestDriver.createInputTopic(ksmlTopic.topic(), getKeySerializer(ksmlTopic), getValueSerializer(ksmlTopic)));
            modifiedFields.add(inputTopicField);
        }
        for (final var entry : outputTopics.entrySet()) {
            final var fieldName = entry.getKey();
            final var ksmlTopic = entry.getValue();
            log.debug("Set variable {} to topic {}", fieldName, ksmlTopic.topic());
            final var outputTopicField = testClass.getDeclaredField(fieldName);
            outputTopicField.setAccessible(true);
            outputTopicField.set(testInstance, topologyTestDriver.createOutputTopic(ksmlTopic.topic(), getKeyDeserializer(ksmlTopic), getValueDeserializer(ksmlTopic)));
            modifiedFields.add(outputTopicField);
        }

        // if a variable is configured for the test driver reference, set the reference
        if (testDriverRef != null) {
            log.debug("Set variable {} to test driver", testDriverRef);
            final var testDriverField = testClass.getDeclaredField(testDriverRef);
            testDriverField.setAccessible(true);
            testDriverField.set(testInstance, topologyTestDriver);
            modifiedFields.add(testDriverField);
        }
    }

    @Override
    public void afterEach(final ExtensionContext context) throws Exception {
        if (context.getTestMethod().isEmpty()) {
            // not at method level
            return;
        }
        final var method = context.getTestMethod().get();
        final var annotation = method.getAnnotation(KSMLTopologyTest.class);
        if (annotation == null) {
            // method was not annotated, nothing to do
            return;
        }

        // clean up
        log.debug("Clean up topology test driver");
        if (topologyTestDriver != null) {
            topologyTestDriver.close();
            topologyTestDriver = null;
        }
        if (topologyGenerator != null) {
            topologyGenerator.close();
            topologyGenerator = null;
        }

        // clear any set fields
        log.debug("clean up test instance variables");
        final var testInstance = context.getRequiredTestInstance();
        for (final var field : modifiedFields) {
            log.debug("Clearing {}", field.getName());
            field.setAccessible(true);
            field.set(testInstance, null);
        }
        modifiedFields.clear();
    }

    private Serializer<?> getKeySerializer(final KSMLTopic ksmlTopic) {
        return getSerializer(ksmlTopic, true);
    }

    private Serializer<?> getValueSerializer(final KSMLTopic ksmlTopic) {
        return getSerializer(ksmlTopic, false);
    }

    private Serializer<?> getSerializer(final KSMLTopic ksmlTopic, final boolean isKey) {
        return switch (isKey ? ksmlTopic.keySerde() : ksmlTopic.valueSerde()) {
            case AVRO -> {
                final var avroNotation = (AvroNotation) ExecutionContext.INSTANCE.notationLibrary().get(AvroNotation.NOTATION_NAME);
                final var registryClient = (MockConfluentSchemaRegistryClient) ((ConfluentAvroSerdeSupplier) avroNotation.serdeSupplier()).registryClient();
                final var result = new KafkaAvroSerializer(registryClient);
                result.configure(registryClient.configs(), isKey);
                yield result;
            }
            case STRING -> new StringSerializer();
            case LONG -> new LongSerializer();
            case INTEGER -> new IntegerSerializer();
        };
    }

    private Deserializer<?> getKeyDeserializer(final KSMLTopic ksmlTopic) {
        return getDeserializer(ksmlTopic, true);
    }

    private Deserializer<?> getValueDeserializer(final KSMLTopic ksmlTopic) {
        return getDeserializer(ksmlTopic, false);
    }

    private Deserializer<?> getDeserializer(final KSMLTopic ksmlTopic, final boolean isKey) {
        return switch (isKey ? ksmlTopic.keySerde() : ksmlTopic.valueSerde()) {
            case AVRO -> {
                final var avroNotation = (AvroNotation) ExecutionContext.INSTANCE.notationLibrary().get(AvroNotation.NOTATION_NAME);
                final var registryClient = (MockConfluentSchemaRegistryClient) ((ConfluentAvroSerdeSupplier) avroNotation.serdeSupplier()).registryClient();
                final var result = new KafkaAvroDeserializer(registryClient);
                result.configure(registryClient.configs(), isKey);
                yield result;
            }
            case STRING -> new StringDeserializer();
            case LONG -> new LongDeserializer();
            case INTEGER -> new IntegerDeserializer();
        };
    }
}
