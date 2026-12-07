package io.axual.ksml.data.notation;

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

import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.DynamicMessage;
import io.axual.ksml.TopologyGenerator;
import io.axual.ksml.data.notation.binary.BinaryNotation;
import io.axual.ksml.data.notation.json.JsonNotation;
import io.axual.ksml.data.notation.protobuf.ProtoFileParser;
import io.axual.ksml.data.notation.protobuf.ProtobufDescriptorSchemaMapper;
import io.axual.ksml.data.notation.protobuf.ProtobufMessageMapper;
import io.axual.ksml.data.notation.protobuf.ProtobufNotation;
import io.axual.ksml.data.notation.protobuf.ProtobufStructSchema;
import io.axual.ksml.data.notation.protobuf.apicurio.ApicurioProtobufNotationProvider;
import io.axual.ksml.data.object.DataStruct;
import io.axual.ksml.data.type.StructType;
import io.axual.ksml.definition.parser.TopologyDefinitionParser;
import io.axual.ksml.execution.ExecutionContext;
import io.axual.ksml.generator.TopologyDefinition;
import io.axual.ksml.generator.YAMLObjectMapper;
import io.axual.ksml.notation.MockApicurioSchemaRegistryClient;
import io.axual.ksml.parser.ParseNode;
import io.axual.ksml.python.PythonContextConfig;
import io.axual.ksml.type.UserType;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TopologyTestDriver;
import org.graalvm.home.Version;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.JsonNode;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A Protobuf record converted to JSON with {@code convertValue} and back to the same message keeps its values, also
 * for the kinds that JSON can not hold as they are.
 */
@EnabledIf(value = "onGraalVM", disabledReason = "This test needs GraalVM to run")
class ProtobufJsonRoundTripTest {
    private static final String PROTO = """
            syntax = "proto3";
            package trip;
            enum Color { COLOR_UNKNOWN = 0; RED = 1; GREEN = 2; }
            message Kinds {
              bytes raw = 1;
              Color color = 2;
              int64 big = 3;
              uint64 ubig = 4;
              uint32 u32 = 5;
              map<int32, string> by_id = 6;
              map<bool, string> by_flag = 7;
              double d = 8;
              float f = 9;
              int32 count = 10;
              repeated bytes chunks = 11;
              Color unknown_color = 12;
            }
            """;
    private static final String DEFINITION = """
            streams:
              pb_in:
                topic: pb_in
                keyType: string
                valueType: protobuf:Kinds
              json_mid:
                topic: json_mid
                keyType: string
                valueType: json
              pb_out:
                topic: pb_out
                keyType: string
                valueType: protobuf:Kinds
            pipelines:
              to_json:
                from: pb_in
                via:
                  - type: convertValue
                    into: json
                to: json_mid
              to_protobuf:
                from: json_mid
                via:
                  - type: convertValue
                    into: protobuf:Kinds
                to: pb_out
            """;
    private static final Descriptor KINDS = ProtoFileParser.parse(Map.of("Kinds.proto", PROTO), "Kinds.proto").findMessageTypeByName("Kinds");
    private static final ProtobufStructSchema SCHEMA = new ProtobufDescriptorSchemaMapper().toDataSchema(KINDS);

    private final MockApicurioSchemaRegistryClient registryClient = new MockApicurioSchemaRegistryClient();
    private final ProtobufMessageMapper mapper = new ProtobufMessageMapper();

    @TempDir
    Path schemaDirectory;
    @TempDir
    Path stateDirectory;

    static boolean onGraalVM() {
        return Version.getCurrent().isRelease();
    }

    @BeforeEach
    void setUp() throws Exception {
        Files.writeString(schemaDirectory.resolve("Kinds.proto"), PROTO);
        final var context = ExecutionContext.INSTANCE;
        context.schemaLibrary().schemaDirectory(schemaDirectory.toString());
        final var jsonNotation = new JsonNotation();
        context.notationLibrary().register(JsonNotation.NOTATION_NAME, jsonNotation);
        context.notationLibrary().register(UserType.DEFAULT_NOTATION, new BinaryNotation(jsonNotation::serde));
        final var notationContext = new NotationContext(ProtobufNotation.NOTATION_NAME, null, null, null, null, registryClient.configs());
        context.notationLibrary().register(ProtobufNotation.NOTATION_NAME,
                new ApicurioProtobufNotationProvider(registryClient).createNotation(notationContext));
    }

    @AfterEach
    void tearDown() {
        ExecutionContext.INSTANCE.schemaLibrary().schemaDirectory("");
    }

    @Test
    void keepsTheValuesOfEveryKindThatJsonCanNotHoldAsTheyAre() {
        final var colors = KINDS.findFieldByName("color").getEnumType();
        final var byId = KINDS.findFieldByName("by_id").getMessageType();
        final var byFlag = KINDS.findFieldByName("by_flag").getMessageType();
        final var message = DynamicMessage.newBuilder(KINDS)
                .setField(KINDS.findFieldByName("raw"), ByteString.copyFrom(new byte[]{0, 1, -1, 127}))
                .setField(KINDS.findFieldByName("color"), colors.findValueByName("GREEN"))
                .setField(KINDS.findFieldByName("big"), Long.MAX_VALUE)
                .setField(KINDS.findFieldByName("ubig"), -1L)
                .setField(KINDS.findFieldByName("u32"), -1)
                .addRepeatedField(KINDS.findFieldByName("by_id"), DynamicMessage.newBuilder(byId)
                        .setField(byId.findFieldByName("key"), -5).setField(byId.findFieldByName("value"), "minus five").build())
                .addRepeatedField(KINDS.findFieldByName("by_id"), DynamicMessage.newBuilder(byId)
                        .setField(byId.findFieldByName("key"), 7).setField(byId.findFieldByName("value"), "seven").build())
                .addRepeatedField(KINDS.findFieldByName("by_flag"), DynamicMessage.newBuilder(byFlag)
                        .setField(byFlag.findFieldByName("key"), true).setField(byFlag.findFieldByName("value"), "yes").build())
                .setField(KINDS.findFieldByName("d"), 7.0)
                .setField(KINDS.findFieldByName("f"), 1.5f)
                .setField(KINDS.findFieldByName("count"), 7)
                .addRepeatedField(KINDS.findFieldByName("chunks"), ByteString.copyFrom(new byte[]{9}))
                .addRepeatedField(KINDS.findFieldByName("chunks"), ByteString.EMPTY)
                .setField(KINDS.findFieldByName("unknown_color"), colors.findValueByNumberCreatingIfUnknown(42))
                .build();

        final var result = roundTrip(message);

        assertThat(result.json()).contains("\"raw\":\"AAH/fw==\"", "\"color\":\"GREEN\"", "\"big\":9223372036854775807", "\"d\":7.0");
        assertThat(result.message()).isEqualTo(message);
    }

    @Test
    void keepsNotANumberAndInfinity() {
        final var message = DynamicMessage.newBuilder(KINDS)
                .setField(KINDS.findFieldByName("d"), Double.NaN)
                .setField(KINDS.findFieldByName("f"), Float.NEGATIVE_INFINITY)
                .build();

        final var result = roundTrip(message);

        assertThat(result.json()).contains("\"d\":\"NaN\"", "\"f\":\"-Infinity\"");
        assertThat(result.message()).isEqualTo(message);
    }

    private record RoundTrip(String json, DynamicMessage message) {
    }

    private RoundTrip roundTrip(DynamicMessage message) {
        final var serde = ExecutionContext.INSTANCE.notationLibrary().get(ProtobufNotation.NOTATION_NAME).serde(new StructType(SCHEMA), false);
        final var input = serde.serializer().serialize("pb_in", mapper.toDataObject(message, SCHEMA));
        try (final var generator = new TopologyGenerator("app", null, PythonContextConfig.builder().build())) {
            final var definition = new TopologyDefinitionParser("test")
                    .parse(ParseNode.fromRoot(YAMLObjectMapper.INSTANCE.readValue(DEFINITION, JsonNode.class), "test"));
            final var topology = generator.create(new StreamsBuilder(), Map.<String, TopologyDefinition>of("definition", definition));
            final var props = new Properties();
            props.put(StreamsConfig.APPLICATION_ID_CONFIG, "app");
            props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");
            props.put(StreamsConfig.STATE_DIR_CONFIG, stateDirectory.toString());
            try (final var driver = new TopologyTestDriver(topology, props)) {
                driver.createInputTopic("pb_in", new StringSerializer(), new ByteArraySerializer()).pipeInput("k", input);
                final var json = driver.createOutputTopic("json_mid", new StringDeserializer(), new StringDeserializer()).readValue();
                final var output = driver.createOutputTopic("pb_out", new StringDeserializer(), new ByteArrayDeserializer()).readValue();
                final var struct = (DataStruct) serde.deserializer().deserialize("pb_out", output);
                return new RoundTrip(json, mapper.toMessage(struct, KINDS));
            }
        }
    }
}
