package io.axual.ksml.data.notation.protobuf;

/*-
 * ========================LICENSE_START=================================
 * KSML Data Library - PROTOBUF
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

import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.EnumValueDescriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.TextFormat;
import com.google.protobuf.Timestamp;
import io.axual.ksml.data.exception.SchemaException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Checks {@link ProtoFileParser} against descriptor sets made by {@code protoc} 33.0, stored next to the
 * {@code .proto} files in base64 because test resources are filtered
 * ({@code protoc --include_imports --descriptor_set_out=x.pb x.proto && base64 -i x.pb -o x.pb.base64}).
 */
class ProtoFileParserTest {
    private static final Path DIR = resourceDir();
    private final ProtoFileParser parser = new ProtoFileParser(DIR);

    @ParameterizedTest
    @ValueSource(strings = {"optional3", "oneof", "maps", "nested", "recursive", "enums", "nopackage", "import", "deepimport", "wkt", "proto2", "reserved", "options"})
    void sameDescriptorAsProtoc(String name) throws Exception {
        final var wire = parser.parse(name + ".proto");
        final var protoc = protocDescriptor(name);
        assertThat(print(normalize(wire.toProto()))).isEqualTo(print(normalize(protoc.toProto())));
        assertThat(jsonNames(wire)).isEqualTo(jsonNames(protoc));
        // Imported files, also the imports of imports, must be the same as with protoc too
        final var wireImports = userImports(wire);
        final var protocImports = userImports(protoc);
        assertThat(wireImports.keySet()).isEqualTo(protocImports.keySet());
        for (final var entry : protocImports.entrySet()) {
            assertThat(print(normalize(wireImports.get(entry.getKey()).toProto()))).isEqualTo(print(normalize(entry.getValue().toProto())));
            assertThat(jsonNames(wireImports.get(entry.getKey()))).isEqualTo(jsonNames(entry.getValue()));
        }
    }

    @Test
    void customOptionIsReadAsExtension() {
        final var file = parser.parse("options.proto");
        final var options = file.findMessageTypeByName("Msg").findFieldByName("secret").getOptions();
        final var extension = file.findExtensionByName("my_opt");
        assertThat(options.getUnknownFields().asMap()).isEmpty();
        assertThat(options.getAllFields()).containsEntry(extension, "pii");
    }

    @Test
    void keepsTheTextOfTheFile() throws Exception {
        final var file = parser.parse("options.proto");
        assertThat(ProtobufSchemaTexts.find(file)).isEqualTo(Files.readString(DIR.resolve("options.proto")));
        assertThat(ProtobufSchemaTexts.find(file.getDependencies().getFirst())).isNull();
    }

    @Test
    void importedMessageTypesHaveTheirFields() {
        final var customer = parser.parse("deepimport.proto").findMessageTypeByName("Customer");
        final var address = customer.findFieldByName("home").getMessageType();
        assertThat(address.getFullName()).isEqualTo("pp.shop.address.Address");
        assertThat(address.getFields()).extracting(FieldDescriptor::getName).containsExactly("city", "level", "since", "geo");
        // A type of an import of an import
        assertThat(address.findFieldByName("level").getEnumType().getValues()).extracting(EnumValueDescriptor::getName)
                .containsExactly("LEVEL_UNKNOWN", "LEVEL_HIGH");
        assertThat(customer.findFieldByName("places").getMessageType().getFields()).extracting(FieldDescriptor::getName)
                .containsExactly("lat", "lon");
        assertThat(customer.findFieldByName("balance").getMessageType().getFields()).extracting(FieldDescriptor::getName)
                .containsExactly("currency", "units");
    }

    @Test
    void proto3OptionalHasPresence() {
        final var msg = parser.parse("optional3.proto").findMessageTypeByName("Msg");
        assertThat(msg.findFieldByName("note").hasPresence()).isTrue();
        assertThat(msg.findFieldByName("note").toProto().getProto3Optional()).isTrue();
        assertThat(msg.getOneofs()).hasSize(2);
        assertThat(msg.findFieldByName("id").hasPresence()).isFalse();
        assertThat(msg.getRealOneofs()).isEmpty();
    }

    @Test
    void oneofMapNestedRecursiveAndEnumGaps() {
        assertThat(parser.parse("oneof.proto").findMessageTypeByName("Msg").getRealOneofs().getFirst().getFields())
                .extracting(FieldDescriptor::getName).containsExactly("email", "phone", "pager");
        final var maps = parser.parse("maps.proto").findMessageTypeByName("Msg");
        assertThat(maps.findFieldByName("by_bool").isMapField()).isTrue();
        assertThat(maps.findFieldByName("by_u64").getMessageType().findFieldByName("key").getType()).isEqualTo(FieldDescriptor.Type.UINT64);
        final var l1 = parser.parse("nested.proto").findMessageTypeByName("L1");
        assertThat(l1.findFieldByName("direct_e3").getEnumType().getFullName()).isEqualTo("pp.nested.L1.L2.L3.E3");
        final var node = parser.parse("recursive.proto").findMessageTypeByName("Node");
        assertThat(node.findFieldByName("children").getMessageType()).isSameAs(node);
        final var status = parser.parse("enums.proto").findEnumTypeByName("Status");
        assertThat(status.findValueByNumber(10).getName()).isEqualTo("STATUS_DONE");
        assertThat(status.findValueByNumber(-1).getName()).isEqualTo("STATUS_NEG");
    }

    @Test
    void fileWithoutPackage() {
        final var file = parser.parse("nopackage.proto");
        assertThat(file.getPackage()).isEmpty();
        assertThat(file.getMessageTypes()).extracting(Descriptor::getFullName).containsExactly("NoPkg");
    }

    @Test
    void importOfUserFileAndWellKnownTypes() {
        final var order = parser.parse("import.proto").findMessageTypeByName("Order");
        assertThat(order.findFieldByName("price").getMessageType().getFullName()).isEqualTo("pp.shop.common.Money");
        final var event = parser.parse("wkt.proto").findMessageTypeByName("Event");
        // The well-known types are the instances of protobuf-java itself.
        assertThat(event.findFieldByName("at").getMessageType()).isSameAs(Timestamp.getDescriptor());
    }

    @Test
    void proto2RequiredDefaultsAndExtensions() throws Exception {
        final var file = parser.parse("proto2.proto");
        final var msg = file.findMessageTypeByName("Msg");
        assertThat(msg.findFieldByName("id").isRequired()).isTrue();
        assertThat(msg.findFieldByName("count").getDefaultValue()).isEqualTo(42);
        assertThat(msg.findFieldByName("color").getDefaultValue()).hasToString("GREEN");
        assertThat(msg.findFieldByName("packed_nums").isPacked()).isTrue();
        assertThat(msg.findFieldByName("color").getEnumType().isClosed()).isTrue();
        assertThat(msg.isExtensionNumber(150)).isTrue();
        final var ext = file.findExtensionByName("ext_note");
        assertThat(ext.getContainingType()).isSameAs(msg);
        // An extension value written by one side is read back as an unknown field without an extension registry.
        final var withExt = DynamicMessage.newBuilder(msg).setField(msg.findFieldByName("id"), "x").setField(ext, "note").build();
        final var read = DynamicMessage.parseFrom(msg, withExt.toByteArray());
        assertThat(read.getUnknownFields().hasField(100)).isTrue();
        assertThat(read.toByteArray()).isEqualTo(withExt.toByteArray());
    }

    @Test
    void reservedAndJsonNameAreAddedBack() {
        final var file = parser.parse("reserved.proto");
        final var msg = file.findMessageTypeByName("Msg");
        assertThat(msg.isReservedNumber(2)).isTrue();
        assertThat(msg.isReservedNumber(10)).isTrue();
        assertThat(msg.isReservedNumber(12)).isFalse();
        assertThat(msg.isReservedName("foo")).isTrue();
        assertThat(msg.findFieldByName("full_name").getJsonName()).isEqualTo("fullName2");
        assertThat(msg.findFieldByName("plain_name").getJsonName()).isEqualTo("plainName");
        assertThat(msg.findNestedTypeByName("Inner").isReservedName("old")).isTrue();
        assertThat(msg.findNestedTypeByName("Inner").findFieldByName("x").getJsonName()).isEqualTo("ex");
        final var e = file.findEnumTypeByName("E");
        assertThat(e.isReservedNumber(8)).isTrue();
        assertThat(e.isReservedName("OLD")).isTrue();
    }

    @Test
    void groupsGiveAClearError() {
        assertThatThrownBy(() -> parser.parse("bad/group.proto"))
                .isInstanceOf(SchemaException.class)
                .hasMessageContaining("bad/group.proto")
                .hasMessageContaining("group");
    }

    @Test
    void editionsGiveAClearError() {
        assertThatThrownBy(() -> parser.parse("bad/editions.proto"))
                .isInstanceOf(SchemaException.class)
                .hasMessageContaining("bad/editions.proto")
                .hasMessageContaining("edition");
    }

    @Test
    void unknownTypeNamesFileLineAndColumn() {
        assertThatThrownBy(() -> parser.parse("bad/unknowntype.proto"))
                .isInstanceOf(SchemaException.class)
                .hasMessageContaining("unable to resolve strin")
                .hasMessageContaining("bad/unknowntype.proto:5:3");
    }

    @Test
    void syntaxErrorNamesFileLineAndColumn() {
        assertThatThrownBy(() -> parser.parse("bad/syntax.proto"))
                .isInstanceOf(SchemaException.class)
                .hasMessageContaining("bad/syntax.proto:6:4")
                .hasMessageContaining("expected ';'");
    }

    @Test
    void missingImportIsNamed() {
        assertThatThrownBy(() -> parser.parse("bad/missingimport.proto"))
                .isInstanceOf(SchemaException.class)
                .hasMessageContaining("shop/nothere.proto");
    }

    @Test
    void importOutsideTheSchemaDirectoryIsRefused() {
        assertThatThrownBy(() -> parser.parse("bad/outside.proto"))
                .isInstanceOf(SchemaException.class)
                .hasMessageContaining("outside the schema directory");
        assertThatThrownBy(() -> parser.parse("bad/absolute.proto"))
                .isInstanceOf(SchemaException.class)
                .hasMessageContaining("outside the schema directory");
        assertThatThrownBy(() -> parser.parse("../outside.proto"))
                .isInstanceOf(SchemaException.class)
                .hasMessageContaining("outside the schema directory");
        final var outside = DIR.getParent().resolve("x.proto").toString();
        assertThatThrownBy(() -> parser.parse(outside))
                .isInstanceOf(SchemaException.class)
                .hasMessageContaining("outside the schema directory");
    }

    @Test
    void textsWithReferencesInMemory() {
        final var file = ProtoFileParser.parse(Map.of(
                "order.proto", "syntax = \"proto3\"; package shop; import \"common.proto\"; message Order { string id = 1; shop.common.Address ship_to = 2; }",
                "common.proto", "syntax = \"proto3\"; package shop.common; message Address { string city = 1; }"), "order.proto");
        final var shipTo = file.findMessageTypeByName("Order").findFieldByName("ship_to").getMessageType();
        assertThat(shipTo.getFullName()).isEqualTo("shop.common.Address");
        assertThat(shipTo.getFields()).extracting(FieldDescriptor::getName).containsExactly("city");
    }

    @Test
    void textWithAPathOutsideItsFolderIsRefused() {
        final var files = Map.of("../order.proto", "syntax = \"proto3\"; message Order { string id = 1; }");
        assertThatThrownBy(() -> ProtoFileParser.parse(files, "../order.proto"))
                .isInstanceOf(SchemaException.class)
                .hasMessageContaining("is not a relative path");
    }

    // ----- helpers

    private static Path resourceDir() {
        try {
            return Path.of(ProtoFileParserTest.class.getResource("/proto-parser/optional3.proto").toURI()).getParent();
        } catch (URISyntaxException e) {
            throw new IllegalStateException(e);
        }
    }

    private static FileDescriptor protocDescriptor(String name) throws Exception {
        final var set = FileDescriptorSet.parseFrom(Base64.getMimeDecoder().decode(Files.readString(DIR.resolve(name + ".pb.base64"))));
        final Map<String, FileDescriptor> built = new HashMap<>();
        for (final var proto : set.getFileList()) {
            final var deps = proto.getDependencyList().stream().map(built::get).toArray(FileDescriptor[]::new);
            built.put(proto.getName(), FileDescriptor.buildFrom(proto, deps));
        }
        return built.get(name + ".proto");
    }

    // All imported files and their imports, without the well-known types
    private static Map<String, FileDescriptor> userImports(FileDescriptor file) {
        final Map<String, FileDescriptor> result = new TreeMap<>();
        final List<FileDescriptor> todo = new ArrayList<>(file.getDependencies());
        while (!todo.isEmpty()) {
            final var dependency = todo.removeFirst();
            if (!dependency.getName().startsWith("google/protobuf/") && result.put(dependency.getName(), dependency) == null) {
                todo.addAll(dependency.getDependencies());
            }
        }
        return result;
    }

    private static String print(FileDescriptorProto proto) {
        return TextFormat.printer().printToString(proto);
    }

    /** Field json names as protobuf-java computes them (protoc writes all of them, Wire only the declared ones). */
    private static Map<String, String> jsonNames(FileDescriptor file) {
        final Map<String, String> result = new HashMap<>();
        final List<Descriptor> todo = new ArrayList<>(file.getMessageTypes());
        while (!todo.isEmpty()) {
            final var d = todo.removeFirst();
            d.getFields().forEach(f -> result.put(f.getFullName(), f.getJsonName()));
            todo.addAll(d.getNestedTypes());
        }
        return result;
    }

    /**
     * Removes what may differ without a change in meaning: the order of nested types (Wire puts map entries
     * first), the stored json_name (compared separately), and the explicit syntax "proto2" (protoc leaves it empty).
     */
    private static FileDescriptorProto normalize(FileDescriptorProto proto) {
        // Read the bytes again without extensions, so a custom option is an unknown field on both sides
        final FileDescriptorProto plain;
        try {
            plain = FileDescriptorProto.parseFrom(proto.toByteString());
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalStateException(e);
        }
        final var b = plain.toBuilder().clearSourceCodeInfo();
        if (b.getSyntax().equals("proto2")) b.clearSyntax();
        final var messages = b.getMessageTypeList().stream().map(ProtoFileParserTest::normalize).sorted(Comparator.comparing(DescriptorProto::getName)).toList();
        b.clearMessageType().addAllMessageType(messages);
        final var extensions = b.getExtensionList().stream().map(f -> f.toBuilder().clearJsonName().build()).toList();
        b.clearExtension().addAllExtension(extensions);
        return b.build();
    }

    private static DescriptorProto normalize(DescriptorProto message) {
        final var b = message.toBuilder();
        final var fields = b.getFieldList().stream().map(f -> f.toBuilder().clearJsonName().build()).sorted(Comparator.comparingInt(FieldDescriptorProto::getNumber)).toList();
        b.clearField().addAllField(fields);
        final var nested = b.getNestedTypeList().stream().map(ProtoFileParserTest::normalize).sorted(Comparator.comparing(DescriptorProto::getName)).toList();
        b.clearNestedType().addAllNestedType(nested);
        return b.build();
    }
}
