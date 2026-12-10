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

import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Descriptors.FieldDescriptor;
import io.axual.ksml.data.exception.SchemaException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.Base64;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ProtobufMessageIndexTest {
    private static final String ANYTHING = """
            syntax = "proto3";
            package shop;

            message Order {
              string id = 1;
              message Item { string sku = 1; }
            }
            message Address { string street = 1; }
            """;
    private static final String ORDER_V2 = """
            syntax = "proto3";
            package shop.v2;

            message Order { string id = 1; int32 count = 2; }
            """;

    @TempDir
    Path dir;

    @ParameterizedTest
    @CsvSource({
            "shop.Order, shop.Order",
            "shop.v2.Order, shop.v2.Order",
            ".shop.Order, shop.Order",
            "v2.Order, shop.v2.Order",
            "Order.Item, shop.Order.Item",
            "Item, shop.Order.Item",
            "Address, shop.Address",
            ".shop.Order.Item, shop.Order.Item"})
    void findsAMessageByItsFullNameOrByTheEndOfOneFullName(String name, String fullName) throws IOException {
        final var index = designExample();
        assertThat(index.find(name).getFullName()).isEqualTo(fullName);
    }

    @Test
    void listsTheCandidatesAndProposesLongerNamesForAnAmbiguousName() throws IOException {
        final var index = designExample();
        assertThatThrownBy(() -> index.find("Order"))
                .isInstanceOf(SchemaException.class)
                .hasMessageContaining("Protobuf schema 'Order' is ambiguous: shop.Order (anything.proto), shop.v2.Order (order_v2.proto).")
                .hasMessageContaining("Use a longer name, for example 'shop.Order' or 'v2.Order'.");
    }

    @Test
    void failsForTheNameOfAFile() throws IOException {
        final var index = designExample();
        assertThatThrownBy(() -> index.find("order_v2"))
                .isInstanceOf(SchemaException.class)
                .hasMessageContaining("Protobuf schema 'order_v2' is the name of a file");
    }

    @Test
    void matchesOnlyWholePartsOfAName() throws IOException {
        final var index = designExample();
        assertThat(index.find("der")).isNull();
        assertThat(index.find("op.Order")).isNull();
        assertThat(index.find(".Order")).isNull();
        assertThat(index.find("Missing")).isNull();
    }

    @Test
    void aFullNameThatIsAlsoTheEndOfAnotherFullNameIsAmbiguous() throws IOException {
        write("anything.proto", ANYTHING);
        write("nopackage.proto", "syntax = \"proto3\"; message Order { string id = 1; }");
        final var index = ProtobufMessageIndex.build(dir);

        assertThatThrownBy(() -> index.find("Order"))
                .isInstanceOf(SchemaException.class)
                .hasMessageContaining("Order (nopackage.proto), shop.Order (anything.proto)")
                .hasMessageContaining("for example '.Order' or 'shop.Order'");
        assertThat(index.find(".Order").getFullName()).isEqualTo("Order");
        assertThat(index.find("shop.Order").getFullName()).isEqualTo("shop.Order");
    }

    @Test
    void aNewFileWithTheSameShortNameMakesTheNameAmbiguous() throws IOException {
        write("anything.proto", ANYTHING);
        assertThat(ProtobufMessageIndex.build(dir).find("Order").getFullName()).isEqualTo("shop.Order");

        write("Order.proto", "syntax = \"proto3\"; package billing; message Order { string id = 1; }");
        final var index = ProtobufMessageIndex.build(dir);
        assertThatThrownBy(() -> index.find("Order"))
                .isInstanceOf(SchemaException.class)
                .hasMessageContaining("billing.Order (Order.proto), shop.Order (anything.proto)");
    }

    @Test
    void failsWhenTwoFilesDeclareTheSameFullName() throws IOException {
        write("anything.proto", ANYTHING);
        write("copy/order.proto", "syntax = \"proto3\"; package shop; message Order { string other = 1; }");

        assertThatThrownBy(() -> ProtobufMessageIndex.build(dir))
                .isInstanceOf(SchemaException.class)
                .hasMessageContaining("Protobuf message shop.Order is declared in two files: anything.proto and copy/order.proto");
    }

    @Test
    void aFileThatDoesNotParseStopsOnlyShortNames() throws IOException {
        write("anything.proto", ANYTHING);
        write("broken.proto", "syntax = \"proto3\"; message Broken { strin id = 1; }");
        final var index = ProtobufMessageIndex.build(dir);

        assertThat(index.find("shop.Order").getFullName()).isEqualTo("shop.Order");
        assertThat(index.find(".shop.Address").getFullName()).isEqualTo("shop.Address");
        assertThatThrownBy(() -> index.find("Address"))
                .isInstanceOf(SchemaException.class)
                .hasMessageContaining("'Address' is not the full name of a message, and these files do not parse: broken.proto");
        assertThatThrownBy(() -> index.find(".shop.Missing"))
                .isInstanceOf(SchemaException.class)
                .hasMessageContaining("'.shop.Missing' was not found, and these files do not parse: broken.proto");
    }

    @Test
    void aGroupOrAnEditionInAProtoFileStopsTheIndexWithTheFileAndLine() throws IOException {
        write("anything.proto", ANYTHING);
        write("legacy.proto", "syntax = \"proto2\";\npackage shop;\nmessage Legacy {\n  optional group Line = 1 { optional int32 n = 2; }\n}\n");
        assertThatThrownBy(() -> ProtobufMessageIndex.build(dir))
                .isInstanceOf(ProtoFileParser.UnsupportedFeatureException.class)
                .hasMessageContaining("legacy.proto:4:3")
                .hasMessageContaining("'group' is not supported");

        Files.delete(dir.resolve("legacy.proto"));
        write("modern.proto", "edition = \"2023\";\npackage shop;\nmessage Modern { int32 n = 1; }\n");
        assertThatThrownBy(() -> ProtobufMessageIndex.build(dir))
                .isInstanceOf(ProtoFileParser.UnsupportedFeatureException.class)
                .hasMessageContaining("modern.proto:1:")
                .hasMessageContaining("edition");
    }

    @Test
    void wellKnownTypesAreNeverFoundByAShortNameAlsoWithCopiesInTheDirectory() throws IOException {
        write("google/protobuf/timestamp.proto", """
                syntax = "proto3";
                package google.protobuf;
                message Timestamp { int64 seconds = 1; int32 nanos = 2; }
                """);
        write("event.proto", """
                syntax = "proto3";
                package shop;
                import "google/protobuf/timestamp.proto";
                message Event { google.protobuf.Timestamp at = 1; }
                """);
        final var index = ProtobufMessageIndex.build(dir);

        assertThat(index.find("Timestamp")).isNull();
        assertThat(index.find("protobuf.Timestamp")).isNull();
        // The field uses the built-in type, not the copy
        final var at = index.find("Event").findFieldByName("at").getMessageType();
        assertThat(at).isSameAs(com.google.protobuf.Timestamp.getDescriptor());
    }

    @Test
    void readsSubFoldersAndStartsImportPathsAtTheSchemaDirectory() throws IOException {
        write("common/address.proto", "syntax = \"proto3\"; package shop.common; message Address { string city = 1; }");
        write("orders/order.proto", """
                syntax = "proto3";
                package shop;
                import "common/address.proto";
                message Order { shop.common.Address ship_to = 1; }
                """);
        final var index = ProtobufMessageIndex.build(dir);

        final var address = index.find("Address");
        assertThat(address.getFullName()).isEqualTo("shop.common.Address");
        // One descriptor for a file that is imported and also read on its own
        assertThat(index.find("shop.Order").findFieldByName("ship_to").getMessageType()).isSameAs(address);
    }

    @Test
    void readsTheLinkLayoutOfAConfigMapMount() throws IOException {
        // Kubernetes keeps the real files in a hidden folder and links to them
        write("..2026_12_10_10_00_00.1/Order.proto", """
                syntax = "proto3";
                package shop;
                import "common/address.proto";
                message Order { string id = 1; shop.common.Address ship_to = 2; }
                """);
        write("..2026_12_10_10_00_00.1/common/address.proto", "syntax = \"proto3\"; package shop.common; message Address { string city = 1; }");
        Files.createSymbolicLink(dir.resolve("..data"), Path.of("..2026_12_10_10_00_00.1"));
        Files.createSymbolicLink(dir.resolve("Order.proto"), Path.of("..data/Order.proto"));
        Files.createSymbolicLink(dir.resolve("common"), Path.of("..data/common"));
        // A folder that starts with a dot is skipped, even with a file that does not parse
        write(".git/broken.proto", "not a proto file");
        // A link loop is skipped
        Files.createSymbolicLink(dir.resolve("common/loop"), Path.of(".."));

        final var index = ProtobufMessageIndex.build(dir);

        assertThat(index.find("Order").getFullName()).isEqualTo("shop.Order");
        assertThat(index.find("Address").getFullName()).isEqualTo("shop.common.Address");
    }

    @Test
    void readsAFileThatTwoLinksReachOnce() throws IOException {
        write("real/order.proto", "syntax = \"proto3\"; package shop; message Order { string id = 1; }");
        Files.createSymbolicLink(dir.resolve("order.proto"), Path.of("real/order.proto"));

        assertThat(ProtobufMessageIndex.build(dir).find("Order").getFullName()).isEqualTo("shop.Order");
    }

    @Test
    @DisabledOnOs(OS.WINDOWS)
    void namesTheReasonWhenASubFolderCanNotBeRead() throws IOException {
        write("shop/order.proto", "syntax = \"proto3\"; package shop; message Order { string id = 1; }");
        final var locked = Files.createDirectory(dir.resolve("locked"));
        Files.setPosixFilePermissions(locked, Set.of());
        try {
            assertThatThrownBy(() -> ProtobufMessageIndex.build(dir))
                    .isInstanceOf(SchemaException.class)
                    .hasMessageContaining("no permission to read " + locked);
        } finally {
            Files.setPosixFilePermissions(locked, PosixFilePermissions.fromString("rwx------"));
        }
    }

    @Test
    void readsADescriptorSetWithoutCompiling() throws IOException {
        Files.write(dir.resolve("orders.desc"), descriptorSet(Map.of(
                "orders/order.proto", "syntax = \"proto3\"; package shop; import \"common/address.proto\"; message Order { shop.common.Address ship_to = 1; }",
                "common/address.proto", "syntax = \"proto3\"; package shop.common; message Address { string city = 1; }"), "orders/order.proto"));
        final var index = ProtobufMessageIndex.build(dir);

        assertThat(index.find("Order").findFieldByName("ship_to").getMessageType()).isSameAs(index.find("Address"));
        assertThatThrownBy(() -> index.find("orders"))
                .isInstanceOf(SchemaException.class)
                .hasMessageContaining("is the name of a file");
    }

    @Test
    void usesTheDescriptorSetWhenAProtoFileHasTheSamePath() throws IOException {
        Files.write(dir.resolve("order.desc"), descriptorSet(Map.of(
                "order.proto", "syntax = \"proto3\"; package shop; message Order { string from_set = 1; }"), "order.proto"));
        write("order.proto", "syntax = \"proto3\"; package shop; message Order { string from_text = 1; }");

        final var order = ProtobufMessageIndex.build(dir).find("Order");
        assertThat(order.getFields()).extracting(FieldDescriptor::getName).containsExactly("from_set");
    }

    @Test
    void readsAGroupFromADescriptorSetMadeByProtoc() throws IOException {
        Files.write(dir.resolve("grouped.desc"), resource("grouped.desc.base64"));

        final var grouped = ProtobufMessageIndex.build(dir).find("Grouped");
        assertThat(grouped.findFieldByName("line").getType()).isEqualTo(FieldDescriptor.Type.GROUP);
    }

    @Test
    void failsForADescriptorSetWithAnEdition() throws IOException {
        Files.write(dir.resolve("modern.desc"), resource("modern.desc.base64"));

        assertThatThrownBy(() -> ProtobufMessageIndex.build(dir))
                .isInstanceOf(ProtoFileParser.UnsupportedFeatureException.class)
                .hasMessageContaining("Protobuf descriptor set 'modern.desc': file 'modern.proto' uses an Edition");
    }

    @Test
    void failsWhenTwoDescriptorSetsHoldOneFileWithOtherContent() throws IOException {
        Files.write(dir.resolve("a.desc"), descriptorSet(Map.of("order.proto", "syntax = \"proto3\"; package shop; message Order { string a = 1; }"), "order.proto"));
        Files.write(dir.resolve("b.desc"), descriptorSet(Map.of("order.proto", "syntax = \"proto3\"; package shop; message Order { string b = 1; }"), "order.proto"));

        assertThatThrownBy(() -> ProtobufMessageIndex.build(dir))
                .isInstanceOf(SchemaException.class)
                .hasMessageContaining("'b.desc' holds the file 'order.proto' with other content than an earlier descriptor set");
    }

    private ProtobufMessageIndex designExample() throws IOException {
        write("anything.proto", ANYTHING);
        write("order_v2.proto", ORDER_V2);
        return ProtobufMessageIndex.build(dir);
    }

    private void write(String path, String text) throws IOException {
        final var file = dir.resolve(path);
        Files.createDirectories(file.getParent());
        Files.writeString(file, text);
    }

    // The same content as protoc --include_imports --descriptor_set_out: the file and its imports, imports first
    private static byte[] descriptorSet(Map<String, String> files, String fileName) {
        final var file = ProtoFileParser.parse(files, fileName);
        final var set = FileDescriptorSet.newBuilder();
        file.getDependencies().forEach(d -> set.addFile(d.toProto()));
        set.addFile(file.toProto());
        return set.build().toByteArray();
    }

    private static byte[] resource(String name) throws IOException {
        try (final var in = ProtobufMessageIndexTest.class.getResourceAsStream("/proto-index/" + name)) {
            return Base64.getMimeDecoder().decode(in.readAllBytes());
        }
    }
}
