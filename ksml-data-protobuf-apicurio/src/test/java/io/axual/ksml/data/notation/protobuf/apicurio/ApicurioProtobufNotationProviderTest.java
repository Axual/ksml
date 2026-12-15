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

import io.apicurio.registry.resolver.config.SchemaResolverConfig;
import io.axual.ksml.data.notation.apicurio.ApicurioConfigChecks;
import io.axual.ksml.data.exception.DataException;
import io.axual.ksml.data.exception.SchemaRegistryUnreachableException;
import io.axual.ksml.data.notation.Notation;
import io.axual.ksml.data.notation.NotationContext;
import io.axual.ksml.data.notation.NotationMetrics;
import io.axual.ksml.data.notation.NotationSettings;
import io.axual.ksml.data.notation.protobuf.ProtoFileParser;
import io.axual.ksml.data.notation.protobuf.ProtobufDescriptorSchemaMapper;
import io.axual.ksml.data.notation.protobuf.ProtobufNotation;
import io.axual.ksml.data.notation.protobuf.ProtobufSerde;
import io.axual.ksml.data.notation.protobuf.ProtobufWriteException;
import io.axual.ksml.data.object.DataInteger;
import io.axual.ksml.data.object.DataString;
import io.axual.ksml.data.object.DataStruct;
import io.axual.ksml.data.type.StructType;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ApicurioProtobufNotationProviderTest {

    @Test
    @DisplayName("Provider exposes notation/vendor names for Apicurio Protobuf")
    void providerMetadata_isCorrect() {
        assertThat(new ApicurioProtobufNotationProvider())
                .returns(ProtobufNotation.NOTATION_NAME, ApicurioProtobufNotationProvider::notationName)
                .returns("apicurio", ApicurioProtobufNotationProvider::vendorName);
    }

    @Test
    @DisplayName("createNotation accepts both wire formats and stops at an unknown one")
    void createNotation_wireFormat() {
        final var prov = new ApicurioProtobufNotationProvider();
        final var confluent = new NotationContext("pb", Map.of(NotationSettings.WIRE_FORMAT, "confluent"), null, null, null, Map.of());
        assertThat(prov.createNotation(confluent)).isNotNull();
        final var defaults = new NotationContext("pb", Map.of(NotationSettings.WIRE_FORMAT, "apicurio", NotationSettings.EXTRA_FIELDS, "fail", NotationSettings.WRITER_SCHEMA_CHECK, "fail"), null, null, null, Map.of());
        assertThat(prov.createNotation(defaults)).isNotNull();
        final var unknown = new NotationContext("pb", Map.of(NotationSettings.WIRE_FORMAT, "avro"), null, null, null, Map.of());
        assertThatThrownBy(() -> prov.createNotation(unknown))
                .isInstanceOf(DataException.class)
                .hasMessageContaining("Notation 'pb': the value 'avro' of setting 'wireFormat' is not known. Use 'apicurio' or 'confluent'.");
    }

    @Test
    @DisplayName("createNotation stops when the config sets a wire format setting that does not match wireFormat")
    void createNotation_wireFormatConflict() {
        final var prov = new ApicurioProtobufNotationProvider();
        final var apicurio = new NotationContext("pb", Map.of(), null, null, null, Map.of("apicurio.registry.serde.send-indexes", "true"));
        assertThatThrownBy(() -> prov.createNotation(apicurio))
                .isInstanceOf(DataException.class)
                .hasMessageContaining("Notation 'pb' has wireFormat apicurio, but its config sets apicurio.registry.serde.send-indexes to true")
                .hasMessageContaining("set wireFormat to confluent");
        final var confluent = new NotationContext("pb", Map.of(NotationSettings.WIRE_FORMAT, "confluent"), null, null, null, Map.of("apicurio.registry.serde.read-type-ref", "true"));
        assertThatThrownBy(() -> prov.createNotation(confluent))
                .isInstanceOf(DataException.class)
                .hasMessageContaining("Notation 'pb' has wireFormat confluent, but its config sets apicurio.registry.serde.read-type-ref to true");
        final var matching = new NotationContext("pb", Map.of(NotationSettings.WIRE_FORMAT, "confluent"), null, null, null, Map.of("apicurio.registry.serde.send-indexes", "true"));
        assertThat(prov.createNotation(matching)).isNotNull();
    }

    @Test
    @DisplayName("createNotation accepts writerSchemaCheck warn and stops at an unknown value")
    void createNotation_writerSchemaCheck() {
        final var prov = new ApicurioProtobufNotationProvider();
        final var warn = new NotationContext("pb", Map.of(NotationSettings.WRITER_SCHEMA_CHECK, "warn"), null, null, null, Map.of());
        assertThat(prov.createNotation(warn)).isNotNull();
        final var unknown = new NotationContext("pb", Map.of(NotationSettings.WRITER_SCHEMA_CHECK, "skip"), null, null, null, Map.of());
        assertThatThrownBy(() -> prov.createNotation(unknown))
                .isInstanceOf(DataException.class)
                .hasMessageContaining("Notation 'pb': the value 'skip' of setting 'writerSchemaCheck' is not known. Use 'fail' or 'warn'.");
    }

    @Test
    @DisplayName("createNotation accepts extraFields drop and stops at an unknown value")
    void createNotation_extraFields() {
        final var prov = new ApicurioProtobufNotationProvider();
        final var drop = new NotationContext("pb", Map.of(NotationSettings.EXTRA_FIELDS, "drop"), null, null, null, Map.of());
        assertThat(prov.createNotation(drop)).isNotNull();
        final var unknown = new NotationContext("pb", Map.of(NotationSettings.EXTRA_FIELDS, "keep"), null, null, null, Map.of());
        assertThatThrownBy(() -> prov.createNotation(unknown))
                .isInstanceOf(DataException.class)
                .hasMessageContaining("Notation 'pb': the value 'keep' of setting 'extraFields' is not known. Use 'fail' or 'drop'.");
    }

    @Test
    @DisplayName("createNotation fails fast on the deprecated Apicurio v2 auth keys")
    void createNotation_withDeprecatedV2AuthKeys_throws() {
        final Map<String, String> config = new HashMap<>();
        config.put("apicurio.auth.username", "alice");
        final var prov = new ApicurioProtobufNotationProvider();
        final var ctx = new NotationContext(config);
        assertThatThrownBy(() -> prov.createNotation(ctx))
                .isInstanceOf(DataException.class)
                .hasMessageContaining("apicurio.auth.username")
                .hasMessageContaining(SchemaResolverConfig.AUTH_USERNAME);
    }

    @Test
    @DisplayName("createNotation fails fast on the removed Apicurio v2 as-confluent key")
    void createNotation_withRemovedAsConfluentKey_throws() {
        final Map<String, String> config = new HashMap<>();
        config.put("apicurio.registry.as-confluent", "true");
        final var prov = new ApicurioProtobufNotationProvider();
        final var ctx = new NotationContext(config);
        assertThatThrownBy(() -> prov.createNotation(ctx))
                .isInstanceOf(DataException.class)
                .hasMessageContaining("apicurio.registry.as-confluent");
    }

    @Test
    @DisplayName("createNotation fails fast on the removed Legacy4ByteIdHandler value")
    void createNotation_withRemovedIdHandlerValue_throws() {
        final Map<String, String> config = new HashMap<>();
        config.put("apicurio.registry.id-handler", ApicurioConfigChecks.LEGACY_4_BYTE_ID_HANDLER);
        final var prov = new ApicurioProtobufNotationProvider();
        final var ctx = new NotationContext(config);
        assertThatThrownBy(() -> prov.createNotation(ctx))
                .isInstanceOf(DataException.class)
                .hasMessageContaining("Default4ByteIdHandler");
    }

    @Test
    @DisplayName("createNotation creates the registry client, so incomplete TLS settings fail at startup")
    void createNotation_withIncompletePemSettings_throws() {
        final Map<String, String> config = new HashMap<>();
        config.put(SchemaResolverConfig.REGISTRY_URL, "http://registry:8081/apis/registry/v3");
        config.put(SchemaResolverConfig.TLS_CLIENT_CERTIFICATE, "/certs/client.crt");
        final var prov = new ApicurioProtobufNotationProvider();
        final var ctx = new NotationContext(config);
        assertThatThrownBy(() -> prov.createNotation(ctx))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(SchemaResolverConfig.TLS_CLIENT_KEY);
    }

    @Test
    @DisplayName("Apicurio Protobuf accepts the wire format, extra fields and writer schema check settings")
    void acceptedSettings_areTheProtobufSettings() {
        assertThat(new ApicurioProtobufNotationProvider().acceptedSettings())
                .containsExactlyInAnyOrder(NotationSettings.WIRE_FORMAT, NotationSettings.EXTRA_FIELDS, NotationSettings.WRITER_SCHEMA_CHECK);
    }

    @Test
    @DisplayName("createNotation keeps the type name and the entry name, and needs a schema")
    void createNotation_keepsNamesAndNeedsSchema() {
        final var ctx = new NotationContext("protobuf_two", Map.of(), null, null, null, null);
        final var notation = new ApicurioProtobufNotationProvider().createNotation(ctx);
        assertThat(notation).isInstanceOf(ProtobufNotation.class);
        assertThat(notation.name()).isEqualTo("apicurio_protobuf");
        assertThat(notation.entryName()).isEqualTo("protobuf_two");
        assertThat(notation.schemaUsage()).isEqualTo(Notation.SchemaUsage.SCHEMA_REQUIRED);
        assertThatThrownBy(() -> notation.serde(DataString.DATATYPE, false))
                .isInstanceOf(DataException.class)
                .hasMessageContaining("apicurio_protobuf serde not available");
    }

    @Test
    @DisplayName("Writing a nested message fails at startup with the Apicurio wire format, and works with the Confluent wire format")
    void checkWrite_failsForANestedMessage() {
        final var file = ProtoFileParser.parse(Map.of("shop.proto", """
                syntax = "proto3";
                package shop;
                message Order { string id = 1; message Item { string sku = 1; } }
                """), "shop.proto");
        final var schemaMapper = new ProtobufDescriptorSchemaMapper();
        final var order = new StructType(schemaMapper.toDataSchema(file.findMessageTypeByName("Order")));
        final var item = new StructType(schemaMapper.toDataSchema(file.findMessageTypeByName("Order").findNestedTypeByName("Item")));
        final var notation = new ApicurioProtobufNotationProvider().createNotation(new NotationContext("protobuf_ap", Map.of(), null, null, null, null));

        notation.checkWrite(order, false);
        assertThatThrownBy(() -> notation.checkWrite(item, true))
                .isInstanceOf(DataException.class)
                .hasMessageContaining("Notation protobuf_ap can not write the nested message shop.Order.Item as the key of a record")
                .hasMessageContaining("or set wireFormat to confluent");

        final var confluent = new ApicurioProtobufNotationProvider().createNotation(
                new NotationContext("protobuf_cf", Map.of(NotationSettings.WIRE_FORMAT, "confluent"), null, null, null, null));
        confluent.checkWrite(item, true);
    }

    @Test
    @DisplayName("With the Confluent wire format, a message that a reader finds at other indexes fails at startup without a registry")
    void checkWrite_failsWhenThePackageNameHidesTheMessage() {
        final var file = ProtoFileParser.parse(Map.of("order.proto", """
                syntax = "proto3";
                package Order;
                message Item { string sku = 1; }
                message Order { string id = 1; }
                """), "order.proto");
        final var item = new StructType(new ProtobufDescriptorSchemaMapper().toDataSchema(file.findMessageTypeByName("Item")));
        final var confluent = new ApicurioProtobufNotationProvider().createNotation(
                new NotationContext("protobuf_cf", Map.of(NotationSettings.WIRE_FORMAT, "confluent"), null, null, null, null));
        final var apicurio = new ApicurioProtobufNotationProvider().createNotation(new NotationContext("protobuf_ap", Map.of(), null, null, null, null));

        assertThatThrownBy(() -> confluent.checkWrite(item, false))
                .isInstanceOf(DataException.class)
                .hasMessageContaining("Notation protobuf_cf can not write Order.Item as the value of a record: the serializer writes"
                        + " the message indexes [1] for message Order.Item, but a reader finds message Order.Order");
        apicurio.checkWrite(item, false);
    }

    @Test
    @DisplayName("checkValue fails for a struct that does not fit the message, and names the notation entry")
    void checkValue_failsForAStructThatDoesNotFit() {
        final var file = ProtoFileParser.parse(Map.of("shop.proto", """
                syntax = "proto3";
                package shop;
                message Order { string id = 1; }
                """), "shop.proto");
        final var order = new StructType(new ProtobufDescriptorSchemaMapper().toDataSchema(file.findMessageTypeByName("Order")));
        final var notation = new ApicurioProtobufNotationProvider().createNotation(new NotationContext("protobuf_ap", Map.of(), null, null, null, null));
        final var good = new DataStruct();
        good.put("id", new DataString("o1"));
        final var typo = new DataStruct();
        typo.put("idd", new DataString("o1"));

        notation.checkValue(order, good);
        notation.checkValue(DataString.DATATYPE, typo);
        assertThatThrownBy(() -> notation.checkValue(order, typo))
                .isInstanceOf(DataException.class)
                .hasMessage("KSML data error: Notation protobuf_ap can not write the value: Protobuf message shop.Order has no fields [idd]");
    }

    @Test
    @DisplayName("checkValue counts each failure once, with the tags of the serializer and the topic none")
    void checkValue_countsTheFailure() {
        final var file = ProtoFileParser.parse(Map.of("shop.proto", """
                syntax = "proto3";
                package shop;
                message Order { string id = 1; }
                """), "shop.proto");
        final var order = new StructType(new ProtobufDescriptorSchemaMapper().toDataSchema(file.findMessageTypeByName("Order")));
        final var counted = new ArrayList<Map<String, String>>();
        final NotationMetrics metrics = (name, tags) -> {
            assertThat(name).isEqualTo(ProtobufSerde.ERRORS_METRIC);
            counted.add(tags);
        };
        final var notation = new ApicurioProtobufNotationProvider().createNotation(new NotationContext("protobuf_ap", Map.of(), metrics, null, null, null));
        final var good = new DataStruct();
        good.put("id", new DataString("o1"));
        final var number = new DataStruct();
        number.put("id", new DataInteger(5));
        final var typo = new DataStruct();
        typo.put("idd", new DataString("o1"));

        notation.checkValue(order, good);
        assertThatThrownBy(() -> notation.checkValue(order, number))
                .hasMessage("KSML data error: Notation protobuf_ap can not write the value: Protobuf message shop.Order, field 'id': can not write integer to a field of type string");
        assertThatThrownBy(() -> notation.checkValue(order, typo)).isInstanceOf(DataException.class);

        assertThat(counted).containsExactly(
                Map.of("topic", ProtobufSerde.NO_TOPIC, "direction", ProtobufSerde.DIRECTION_WRITE, "reason", ProtobufWriteException.REASON_VALUE),
                Map.of("topic", ProtobufSerde.NO_TOPIC, "direction", ProtobufSerde.DIRECTION_WRITE, "reason", ProtobufWriteException.REASON_EXTRA_FIELD));
    }

    @Test
    @DisplayName("checkValue gives the write error also when the counter fails")
    void checkValue_givesTheErrorWhenTheCounterFails() {
        final var file = ProtoFileParser.parse(Map.of("shop.proto", """
                syntax = "proto3";
                package shop;
                message Order { string id = 1; }
                """), "shop.proto");
        final var order = new StructType(new ProtobufDescriptorSchemaMapper().toDataSchema(file.findMessageTypeByName("Order")));
        final NotationMetrics metrics = (name, tags) -> {
            throw new IllegalArgumentException("broken counter");
        };
        final var notation = new ApicurioProtobufNotationProvider().createNotation(new NotationContext("protobuf_ap", Map.of(), metrics, null, null, null));
        final var number = new DataStruct();
        number.put("id", new DataInteger(5));

        assertThatThrownBy(() -> notation.checkValue(order, number))
                .isInstanceOf(DataException.class)
                .hasMessage("KSML data error: Notation protobuf_ap can not write the value: Protobuf message shop.Order, field 'id': can not write integer to a field of type string");
    }

    @Test
    @DisplayName("The version lister of the notation stops with a clear error when the registry can not be reached")
    void createVersionLister_guardsTheCalls() {
        final var provider = new ApicurioProtobufNotationProvider();
        assertThat(provider.createVersionLister("protobuf_ap", Map.of(), null)).isNull();

        final Map<String, Object> configs = Map.of(SchemaResolverConfig.REGISTRY_URL, "http://localhost:1/apis/registry/v3");
        final var lister = provider.createVersionLister("protobuf_ap", configs, provider.createSrClient("protobuf_ap", configs));
        assertThat(Proxy.isProxyClass(lister.getClass())).isTrue();
        assertThatThrownBy(() -> lister.listVersions("default", "sensors-value"))
                .isInstanceOf(SchemaRegistryUnreachableException.class)
                .hasMessageContaining("could not be reached")
                .hasMessageContaining("when KSML fetched the versions of artifact 'sensors-value'");
    }

    @Test
    @DisplayName("The registry client of the notation stops with a clear error when the registry can not be reached")
    void createSrClient_guardsTheCalls() {
        final var provider = new ApicurioProtobufNotationProvider();
        assertThat(provider.createSrClient("protobuf_ap", Map.of())).isNull();

        final var client = provider.createSrClient("protobuf_ap", Map.of(SchemaResolverConfig.REGISTRY_URL, "http://user:secret@localhost:1/apis/registry/v3"));
        assertThat(Proxy.isProxyClass(client.getClass())).isTrue();
        assertThatThrownBy(() -> client.getSchemaByGlobalId(42, false))
                .isInstanceOf(SchemaRegistryUnreachableException.class)
                .hasMessageStartingWith("KSML schema registry error: Schema registry http://localhost:1/apis/registry/v3 could not be reached")
                .hasMessageContaining("when KSML fetched schema id 42")
                .hasMessageContaining("Check the URL of notation 'protobuf_ap'")
                .hasMessageNotContaining("secret");
    }

    @Test
    @DisplayName("createNotation stops when the schema id is not a 4-byte content id in the value")
    void createNotation_withIdOutsideTheValue_throws() {
        final var prov = new ApicurioProtobufNotationProvider();
        for (final var setting : Map.of(
                "apicurio.registry.headers.enabled", "true",
                "apicurio.registry.id-handler", "io.apicurio.registry.serde.Legacy8ByteIdHandler",
                "apicurio.registry.use-id", "globalId").entrySet()) {
            final var ctx = new NotationContext("my_entry", null, null, null, null, Map.of(setting.getKey(), setting.getValue()));
            assertThatThrownBy(() -> prov.createNotation(ctx))
                    .isInstanceOf(DataException.class)
                    .hasMessageContaining("Notation 'my_entry' sets " + setting.getKey() + "=" + setting.getValue())
                    .hasMessageContaining("Upgrading to 2.0.0");
        }
    }
}
