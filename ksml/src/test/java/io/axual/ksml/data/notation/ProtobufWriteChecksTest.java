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

import io.axual.ksml.TopologyGenerator;
import io.axual.ksml.data.notation.protobuf.apicurio.ApicurioProtobufNotationProvider;
import io.axual.ksml.exception.TopologyException;
import io.axual.ksml.execution.ExecutionContext;
import io.axual.ksml.notation.MockApicurioSchemaRegistryClient;
import io.axual.ksml.testutil.TestStreamsBuilder;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.TopologyTestDriver;
import org.graalvm.home.Version;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import static io.axual.ksml.testutil.TopologyTestUtil.APPLICATION_ID;
import static io.axual.ksml.testutil.TopologyTestUtil.description;
import static io.axual.ksml.testutil.TopologyTestUtil.parse;
import static io.axual.ksml.testutil.TopologyTestUtil.registerBinaryNotation;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ProtobufWriteChecksTest {
    private static final String ENTRY = "protobuf_shop";

    @TempDir
    Path schemaDirectory;

    @BeforeEach
    void setUp() throws IOException {
        Files.writeString(schemaDirectory.resolve("Order.proto"), """
                syntax = "proto3";
                package shop;
                message Order { string id = 1; }
                """);
        Files.writeString(schemaDirectory.resolve("Refund.proto"), """
                syntax = "proto3";
                package shop;
                message Refund { string id = 1; }
                """);
        ExecutionContext.INSTANCE.schemaLibrary().schemaDirectory(schemaDirectory.toString());
        registerBinaryNotation();
        final var registryClient = new MockApicurioSchemaRegistryClient();
        final var context = new NotationContext(ENTRY, Map.of(), null, null, null, registryClient.configs());
        ExecutionContext.INSTANCE.notationLibrary().register(ENTRY, new ApicurioProtobufNotationProvider(registryClient).createNotation(context));
    }

    @AfterEach
    void tearDown() {
        ExecutionContext.INSTANCE.schemaLibrary().schemaDirectory("");
    }

    @Test
    void writingAnotherMessageFailsAtStartup() {
        final var yaml = """
                streams:
                  orders:
                    topic: orders
                    keyType: string
                    valueType: protobuf_shop:Order
                  refunds:
                    topic: refunds
                    keyType: string
                    valueType: protobuf_shop:Refund
                pipelines:
                  copy:
                    from: orders
                    to: refunds
                """;

        assertThatThrownBy(() -> description(yaml))
                .isInstanceOf(TopologyException.class)
                .hasMessageContaining("Protobuf message shop.Order can not be written as Protobuf message shop.Refund");
    }

    @Test
    void aNestedMessageAsRecordTypeFailsAtStartup() throws IOException {
        Files.writeString(schemaDirectory.resolve("Basket.proto"), """
                syntax = "proto3";
                package shop;
                message Basket { message Item { string id = 1; } repeated Item items = 1; }
                """);
        final var yaml = """
                streams:
                  orders:
                    topic: orders
                    keyType: string
                    valueType: protobuf_shop:Order
                  items:
                    topic: items
                    keyType: string
                    valueType: protobuf_shop:Basket.Item
                pipelines:
                  copy:
                    from: orders
                    to: items
                """;

        assertThatThrownBy(() -> description(yaml))
                .hasStackTraceContaining("The Protobuf message 'Basket.Item' (shop.Basket.Item in Basket.proto) is a nested message");
    }

    @Test
    @EnabledIf(value = "onGraalVM", disabledReason = "This test needs GraalVM to run")
    void checksAPythonResultAgainstTheResultType() {
        final var yaml = """
                streams:
                  ids:
                    topic: ids
                    keyType: string
                    valueType: string
                  orders:
                    topic: orders
                    keyType: string
                    valueType: protobuf_shop:Order
                pipelines:
                  to_order:
                    from: ids
                    via:
                      - type: mapValues
                        mapper:
                          resultType: protobuf_shop:Order
                          expression: '{"idd": value}'
                    to: orders
                """;

        try (final var generator = new TopologyGenerator(APPLICATION_ID);
             final var driver = new TopologyTestDriver(generator.create(TestStreamsBuilder.create(), Map.of("definition", parse(yaml))))) {
            final var input = driver.createInputTopic("ids", new StringSerializer(), new StringSerializer());
            assertThatThrownBy(() -> input.pipeInput("k", "o1"))
                    .hasStackTraceContaining("Notation protobuf_shop can not write the value: Protobuf message shop.Order has no fields [idd]");
        }
    }

    static boolean onGraalVM() {
        return Version.getCurrent().isRelease();
    }
}
