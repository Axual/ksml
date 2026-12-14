package io.axual.ksml.data.notation.protobuf.apicurio;

/*-
 * ========================LICENSE_START=================================
 * KSML Data Library - Protobuf Apicurio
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
import com.microsoft.kiota.ApiExceptionBuilder;
import io.apicurio.registry.resolver.client.RegistryArtifactReference;
import io.apicurio.registry.resolver.client.RegistryClientFacade;
import io.apicurio.registry.resolver.client.RegistryVersionCoordinates;
import io.apicurio.registry.rest.client.models.ArtifactReference;
import io.apicurio.registry.rest.client.models.ProblemDetails;
import io.apicurio.registry.serde.protobuf.ProtobufKafkaDeserializer;
import io.axual.ksml.data.exception.DataException;
import io.axual.ksml.data.exception.RecordSchemaException;
import io.axual.ksml.data.notation.protobuf.ProtoFileParser;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class ApicurioProtobufVersionPinnerTest {
    private static final String V1 = """
            syntax = "proto3";
            package pp.apicurio;
            message Sensor { string id = 1; int64 value = 2; }
            """;
    private static final String V2 = V1.replace("int64 value = 2;", "int64 value = 2; string unit = 3;");
    private static final Descriptor LOCAL = ProtoFileParser.parse(Map.of("sensor.proto", V1), "sensor.proto").findMessageTypeByName("Sensor");

    // One registered version of an artifact
    private record Stored(String groupId, String artifactId, String version, long globalId, long contentId, String content,
                          List<RegistryArtifactReference> references) {
    }

    private final List<Stored> stored = new ArrayList<>();
    private final RegistryClientFacade client = mock(RegistryClientFacade.class);
    private final ApicurioVersionLister lister = (groupId, artifactId) -> {
        final var result = new ArrayList<ApicurioVersionLister.ListedVersion>();
        for (final var version : stored) {
            if (version.groupId().equals(groupId) && version.artifactId().equals(artifactId)) {
                result.addFirst(new ApicurioVersionLister.ListedVersion(version.version(), version.globalId(), version.contentId()));
            }
        }
        if (result.isEmpty()) {
            throw new ApiExceptionBuilder().withMessage("not found").withResponseStatusCode(404).build();
        }
        return result;
    };

    ApicurioProtobufVersionPinnerTest() {
        when(client.getSchemaByGAV(anyString(), anyString(), anyString())).thenAnswer(i -> find(i.getArgument(0), i.getArgument(1), i.getArgument(2)).content());
        when(client.getReferencesByGAV(anyString(), anyString(), anyString())).thenAnswer(i -> find(i.getArgument(0), i.getArgument(1), i.getArgument(2)).references());
        when(client.getVersionCoordinatesByGAV(anyString(), anyString(), anyString())).thenAnswer(i -> {
            final var version = find(i.getArgument(0), i.getArgument(1), i.getArgument(2));
            return RegistryVersionCoordinates.create(version.globalId(), version.contentId(), version.groupId(), version.artifactId(), version.version());
        });
        when(client.getSchemaByGlobalId(anyLong(), anyBoolean())).thenAnswer(i -> byId(i.getArgument(0), true).content());
        when(client.getReferencesByGlobalId(anyLong())).thenAnswer(i -> byId(i.getArgument(0), true).references());
        when(client.getSchemaByContentId(anyLong())).thenAnswer(i -> byId(i.getArgument(0), false).content());
        when(client.getReferencesByContentId(anyLong())).thenAnswer(i -> byId(i.getArgument(0), false).references());
    }

    private Stored find(String groupId, String artifactId, String version) {
        return stored.stream()
                .filter(s -> s.groupId().equals(groupId) && s.artifactId().equals(artifactId) && s.version().equals(version))
                .findFirst().orElseThrow();
    }

    private Stored byId(long id, boolean global) {
        return stored.stream().filter(s -> (global ? s.globalId() : s.contentId()) == id).findFirst().orElseThrow();
    }

    private void register(String groupId, String artifactId, String content, List<RegistryArtifactReference> references) {
        final var number = stored.size() + 1;
        stored.add(new Stored(groupId, artifactId, String.valueOf(number), 100L + number, 10L + number, content, references));
    }

    private void register(String content) {
        register("default", "sensors-value", content, List.of());
    }

    private static Map<String, Object> configs(Object... keysAndValues) {
        final var result = new HashMap<String, Object>();
        result.put("apicurio.registry.url", "http://registry.test/apis/registry/v3");
        for (var index = 0; index < keysAndValues.length; index += 2) result.put((String) keysAndValues[index], keysAndValues[index + 1]);
        return result;
    }

    private ApicurioProtobufVersionPinner pinner(Object... keysAndValues) {
        return ApicurioProtobufVersionPinner.create("my_protobuf", client, lister, configs(keysAndValues), false);
    }

    private static DynamicMessage sensor() {
        return DynamicMessage.newBuilder(LOCAL)
                .setField(LOCAL.findFieldByName("id"), "s1")
                .setField(LOCAL.findFieldByName("value"), 7L)
                .build();
    }

    @Test
    void picksNothingWhenTheSettingsRegisterOrPickTheSchema() {
        assertThat(pinner("apicurio.registry.auto-register", true)).isNull();
        assertThat(pinner("apicurio.registry.find-latest", true)).isNull();
        assertThat(pinner("apicurio.registry.artifact.version", "3")).isNull();
        assertThat(ApicurioProtobufVersionPinner.create("my_protobuf", client, null, configs(), false)).isNull();
        assertThat(ApicurioProtobufVersionPinner.create("my_protobuf", null, lister, configs(), false)).isNull();
        assertThat(pinner()).isNotNull();
    }

    @Test
    void writesTheContentIdOfTheMatchingVersionWhenANewerVersionHasMoreFields() {
        register("// registered by the owner\n" + V1);
        register(V2);

        final var pin = pinner().pin("sensors", false, LOCAL);
        final var bytes = pin.serializer().serialize("sensors", sensor());

        assertThat(pin.subject()).isEqualTo("artifact 'sensors-value' in group 'default'");
        assertThat(pin.version().version()).isEqualTo("1");
        assertThat(pin.version().id()).isEqualTo(11L);
        assertThat(bytes[0]).isZero();
        assertThat(ByteBuffer.wrap(bytes, 1, 4).getInt()).isEqualTo(11);
        try (final var deserializer = new ProtobufKafkaDeserializer<DynamicMessage>(client)) {
            deserializer.configure(ApicurioProtobufSerdeSupplier.ApicurioProtobufSerde.withDefaults(configs()), false);
            final var read = deserializer.deserialize("sensors", bytes);
            assertThat(read.getField(read.getDescriptorForType().findFieldByName("id"))).isEqualTo("s1");
            assertThat(read.getField(read.getDescriptorForType().findFieldByName("value"))).isEqualTo(7L);
        }
    }

    @Test
    void writesTheFirstMessageAsTheSingleByteZeroWithTheConfluentWireFormat() throws Exception {
        register(V1);

        final var bytes = ApicurioProtobufVersionPinner.create("my_protobuf", client, lister, configs(), true)
                .pin("sensors", false, LOCAL).serializer().serialize("sensors", sensor());

        assertThat(ByteBuffer.wrap(bytes, 1, 4).getInt()).isEqualTo(11);
        assertThat(bytes[5]).isZero();
        assertThat(DynamicMessage.parseFrom(LOCAL, java.util.Arrays.copyOfRange(bytes, 6, bytes.length))).isEqualTo(sensor());
    }

    @Test
    void writesTheIndexesOfANestedMessageWithTheConfluentWireFormat() throws Exception {
        final var schema = """
                syntax = "proto3";
                package pp.apicurio;
                message Other { string id = 1; }
                message Outer { message Line { string sku = 1; } }
                """;
        register(schema);
        final var line = ProtoFileParser.parse(Map.of("outer.proto", schema), "outer.proto").findMessageTypeByName("Outer").findNestedTypeByName("Line");
        final var message = DynamicMessage.newBuilder(line).setField(line.findFieldByName("sku"), "k1").build();

        final var bytes = ApicurioProtobufVersionPinner.create("my_protobuf", client, lister, configs(), true)
                .pin("sensors", false, line).serializer().serialize("sensors", message);

        // [1, 0]: a zigzag count of 2, then the zigzag indexes 1 and 0
        assertThat(java.util.Arrays.copyOfRange(bytes, 5, 8)).containsExactly(0x04, 0x02, 0x00);
        assertThat(DynamicMessage.parseFrom(line, java.util.Arrays.copyOfRange(bytes, 8, bytes.length))).isEqualTo(message);
    }

    @Test
    void stopsWhenAReaderFindsAnotherMessageAtTheIndexes() {
        final var schema = """
                syntax = "proto3";
                package Order;
                message Item { string sku = 1; }
                message Order { string id = 1; }
                """;
        register(schema);
        final var item = ProtoFileParser.parse(Map.of("order.proto", schema), "order.proto").findMessageTypeByName("Item");
        final var confluent = ApicurioProtobufVersionPinner.create("my_protobuf", client, lister, configs(), true);

        assertThatThrownBy(() -> confluent.pin("sensors", false, item))
                .isInstanceOf(DataException.class)
                .hasMessageContaining("Notation my_protobuf can not write the value of a record to topic sensors")
                .hasMessageContaining("in version 1 (schema id 11) of artifact 'sensors-value' in group 'default'")
                .hasMessageContaining("the serializer writes the message indexes [1] for message Order.Item, but a reader finds message Order.Order");
        // The Apicurio wire format writes the name, so it has no such problem
        assertThat(pinner().pin("sensors", false, item).version().id()).isEqualTo(11L);
    }

    @Test
    void writesTheGlobalIdWhenTheSettingsAskForIt() {
        register(V1);

        assertThat(pinner("apicurio.registry.use-id", "globalId").pin("sensors", false, LOCAL).version().id()).isEqualTo(101L);
    }

    @Test
    void usesTheExplicitGroupAndArtifact() {
        register("sensors", "sensor-schema", V1, List.of());

        final var pin = pinner("apicurio.registry.artifact.group-id", "sensors", "apicurio.registry.artifact.artifact-id", "sensor-schema")
                .pin("sensors", true, LOCAL);

        assertThat(pin.subject()).isEqualTo("artifact 'sensor-schema' in group 'sensors'");
        assertThat(pin.version().id()).isEqualTo(11L);
    }

    @Test
    void readsTheReferencesOfAVersion() {
        final var unit = """
                syntax = "proto3";
                package pp.apicurio;
                message Unit { string name = 1; }
                """;
        final var local = """
                syntax = "proto3";
                package pp.apicurio;
                import "unit.proto";
                message Sensor { string id = 1; Unit unit = 2; }
                """;
        register("default", "unit", unit, List.of());
        final var clientReference = new ArtifactReference();
        clientReference.setName("unit.proto");
        clientReference.setGroupId("default");
        clientReference.setArtifactId("unit");
        clientReference.setVersion("1");
        final var reference = RegistryArtifactReference.fromClientArtifactReference(clientReference);
        register("default", "sensors-value", local, List.of(reference));
        final var localSensor = ProtoFileParser.parse(Map.of("sensor.proto", local, "unit.proto", unit), "sensor.proto").findMessageTypeByName("Sensor");

        assertThat(pinner().pin("sensors", false, localSensor).version().version()).isEqualTo("2");
    }

    @Test
    void namesTheArtifactAndTheDifferenceWhenNoVersionMatches() {
        register(V2);
        final var pinner = pinner();

        assertThatThrownBy(() -> pinner.pin("sensors", false, LOCAL))
                .isInstanceOf(RecordSchemaException.class)
                .hasMessageContaining("no version of artifact 'sensors-value' in group 'default' has the shape of message pp.apicurio.Sensor")
                .hasMessageContaining("in version 1, the registered schema has field 3 (unit)");
    }

    @Test
    void skipsAVersionThatCanNotBeParsed() {
        register(V1);
        register("syntax = \"proto3\"; message {");

        assertThat(pinner().pin("sensors", false, LOCAL).version().version()).isEqualTo("1");
    }

    @Test
    void failsWhenTheArtifactIsUnknown() {
        final var pinner = pinner();

        assertThatThrownBy(() -> pinner.pin("sensors", false, LOCAL))
                .isInstanceOf(RecordSchemaException.class)
                .hasMessageContaining("artifact 'sensors-value' in group 'default' has no schema versions in the registry");
    }

    @Test
    void namesTheHttpStatusAndTheProblemWhenAVersionCanNotBeFetched() {
        register(V1);
        final var problem = new ProblemDetails();
        problem.setTitle("Conflict");
        problem.setDetail("Version '1' of artifact 'sensors-value' is being changed.");
        doThrow(new ApiExceptionBuilder(() -> problem).withResponseStatusCode(409).build())
                .when(client).getSchemaByGAV("default", "sensors-value", "1");
        final var pinner = pinner();

        assertThatThrownBy(() -> pinner.pin("sensors", false, LOCAL))
                .isInstanceOf(DataException.class)
                .hasMessageEndingWith("the schema registry call failed: HTTP 409 (Version '1' of artifact 'sensors-value' is being changed.)");
    }

    @Test
    void skipsAVersionWhoseImportTheRegistryDoesNotHave() {
        register(V1);
        final var clientReference = new ArtifactReference();
        clientReference.setName("unit.proto");
        clientReference.setGroupId("default");
        clientReference.setArtifactId("unit");
        clientReference.setVersion("1");
        register("default", "sensors-value", V2, List.of(RegistryArtifactReference.fromClientArtifactReference(clientReference)));
        doThrow(new ApiExceptionBuilder().withResponseStatusCode(404).build())
                .when(client).getSchemaByGAV("default", "unit", "1");

        assertThat(pinner().pin("sensors", false, LOCAL).version().version()).isEqualTo("1");
    }

    @Test
    void namesTheHttpStatusWhenAnApicurioErrorHasNoMessage() {
        register(V1);
        doThrow(new ApiExceptionBuilder().withResponseStatusCode(409).build())
                .when(client).getSchemaByGAV("default", "sensors-value", "1");
        final var pinner = pinner();

        assertThatThrownBy(() -> pinner.pin("sensors", false, LOCAL))
                .isInstanceOf(DataException.class)
                .hasMessageEndingWith("the schema registry call failed: HTTP 409");
    }
}
