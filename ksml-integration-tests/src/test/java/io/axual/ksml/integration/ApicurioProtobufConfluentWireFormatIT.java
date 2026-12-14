package io.axual.ksml.integration;

/*-
 * ========================LICENSE_START=================================
 * KSML Integration Tests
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

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.DynamicMessage;
import io.apicurio.registry.serde.protobuf.ProtobufKafkaSerializer;
import io.axual.ksml.data.notation.Notation;
import io.axual.ksml.data.notation.NotationContext;
import io.axual.ksml.data.notation.NotationSettings;
import io.axual.ksml.data.notation.protobuf.ProtoFileParser;
import io.axual.ksml.data.notation.protobuf.ProtobufDescriptorSchemaMapper;
import io.axual.ksml.data.notation.protobuf.apicurio.ApicurioProtobufNotationProvider;
import io.axual.ksml.data.object.DataLong;
import io.axual.ksml.data.object.DataString;
import io.axual.ksml.data.object.DataStruct;
import io.axual.ksml.data.schema.StructSchema;
import io.axual.ksml.data.type.StructType;
import io.axual.ksml.integration.testutil.ApicurioSchemaRegistryContainer;
import io.confluent.kafka.serializers.protobuf.KafkaProtobufDeserializer;
import io.confluent.kafka.serializers.protobuf.KafkaProtobufSerializer;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.Arrays;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code apicurio_protobuf} with {@code wireFormat: confluent} against a real Apicurio Registry: the Confluent
 * clients read and write through the Confluent API of Apicurio, and the Apicurio client writes with message indexes.
 * The registry runs without legacy-id mode, so the Confluent API gives content ids, as KSML uses.
 */
class ApicurioProtobufConfluentWireFormatIT {
    private static final String ENTRY = "protobuf_cf";
    // Line comes after the map field, whose entry message protoc counts as a nested type
    private static final String SCHEMA = """
            syntax = "proto3";
            package it.wire;
            message Order {
              string id = 1;
              map<string, string> tags = 2;
              message Item { string name = 1; }
              message Line { string sku = 1; int64 qty = 2; }
              Line line = 3;
            }
            """;
    private static final Descriptor ORDER = ProtoFileParser.parse(Map.of("order.proto", SCHEMA), "order.proto").findMessageTypeByName("Order");
    private static final Descriptor LINE = ORDER.findNestedTypeByName("Line");
    private static final StructType LINE_TYPE = new StructType((StructSchema) new ProtobufDescriptorSchemaMapper().toDataSchema(LINE));
    private static final StructType ORDER_TYPE = new StructType((StructSchema) new ProtobufDescriptorSchemaMapper().toDataSchema(ORDER));
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final HttpClient HTTP = HttpClient.newHttpClient();

    private static ApicurioSchemaRegistryContainer registry;

    @BeforeAll
    static void startRegistry() {
        registry = new ApicurioSchemaRegistryContainer();
        registry.start();
    }

    @AfterAll
    static void stopRegistry() {
        if (registry != null) registry.stop();
    }

    @Test
    void confluentReadsANestedMessageThatKsmlWrites() throws Exception {
        final var topic = topic();
        register(topic + "-value");

        final var notation = notation();
        notation.checkWrite(LINE_TYPE, false, topic);
        final var line = new DataStruct(LINE_TYPE.schema());
        line.put("sku", new DataString("A1"));
        line.put("qty", new DataLong(3L));
        final var bytes = notation.serde(LINE_TYPE, false).serializer().serialize(topic, new RecordHeaders(), line);

        // Message indexes [0, 1]: Order, then Line as the second nested message; the map entry does not count
        assertThat(Arrays.copyOfRange(bytes, 5, 8)).containsExactly(0x04, 0x00, 0x02);
        try (var confluent = new KafkaProtobufDeserializer<DynamicMessage>()) {
            confluent.configure(Map.of("schema.registry.url", ccompatUrl()), false);
            final var read = confluent.deserialize(topic, new RecordHeaders(), bytes);
            assertThat(read.getDescriptorForType().getFullName()).isEqualTo("it.wire.Order.Line");
            assertThat(read.getField(read.getDescriptorForType().findFieldByName("sku"))).isEqualTo("A1");
            assertThat(read.getField(read.getDescriptorForType().findFieldByName("qty"))).isEqualTo(3L);
        }
    }

    @Test
    void ksmlReadsANestedMessageThatConfluentWrites() {
        final var topic = topic();
        final var line = DynamicMessage.newBuilder(LINE)
                .setField(LINE.findFieldByName("sku"), "B2")
                .setField(LINE.findFieldByName("qty"), 5L)
                .build();
        final byte[] bytes;
        try (var confluent = new KafkaProtobufSerializer<DynamicMessage>()) {
            confluent.configure(Map.of("schema.registry.url", ccompatUrl()), false);
            bytes = confluent.serialize(topic, new RecordHeaders(), line);
        }

        final var read = notation().serde(LINE_TYPE, false).deserializer().deserialize(topic, new RecordHeaders(), bytes);
        assertThat(read).isInstanceOfSatisfying(DataStruct.class, struct -> {
            assertThat(struct.get("sku")).isEqualTo(new DataString("B2"));
            assertThat(struct.get("qty")).isEqualTo(new DataLong(5L));
        });
    }

    @Test
    void ksmlReadsTheIndexesThatTheApicurioClientWrites() {
        final var topic = topic();
        final var order = DynamicMessage.newBuilder(ORDER).setField(ORDER.findFieldByName("id"), "o1").build();
        final byte[] bytes;
        try (var apicurio = new ProtobufKafkaSerializer<DynamicMessage>()) {
            apicurio.configure(Map.of(
                    "apicurio.registry.url", registryUrl("/apis/registry/v3"),
                    "apicurio.registry.auto-register", "true",
                    "apicurio.registry.serde.send-indexes", "true",
                    "apicurio.registry.serde.send-type-ref", "false",
                    "apicurio.registry.use-id", "contentId",
                    "apicurio.registry.id-handler", "io.apicurio.registry.serde.Default4ByteIdHandler",
                    "apicurio.registry.headers.enabled", "false"), false);
            bytes = apicurio.serialize(topic, new RecordHeaders(), order);
        }

        final var read = notation().serde(ORDER_TYPE, false).deserializer().deserialize(topic, new RecordHeaders(), bytes);
        assertThat(read).isInstanceOfSatisfying(DataStruct.class, struct -> assertThat(struct.get("id")).isEqualTo(new DataString("o1")));
    }

    private static Notation notation() {
        return new ApicurioProtobufNotationProvider().createNotation(new NotationContext(ENTRY,
                Map.of(NotationSettings.WIRE_FORMAT, "confluent"), null, null, null,
                Map.of("apicurio.registry.url", registryUrl("/apis/registry/v3"))));
    }

    private static void register(String artifactId) throws Exception {
        final var body = JSON.createObjectNode();
        body.put("artifactId", artifactId);
        body.put("artifactType", "PROTOBUF");
        body.putObject("firstVersion").putObject("content").put("content", SCHEMA).put("contentType", "application/x-protobuf");
        final var request = HttpRequest.newBuilder(URI.create(registryUrl("/apis/registry/v3/groups/default/artifacts")))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(JSON.writeValueAsString(body)))
                .build();
        final var response = HTTP.send(request, HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).as(response.body()).isBetween(200, 299);
    }

    private static String topic() {
        return "wire_" + UUID.randomUUID();
    }

    private static String ccompatUrl() {
        return registryUrl("/apis/ccompat/v7");
    }

    private static String registryUrl(String path) {
        return "http://localhost:" + registry.getMappedPort(8081) + path;
    }
}
