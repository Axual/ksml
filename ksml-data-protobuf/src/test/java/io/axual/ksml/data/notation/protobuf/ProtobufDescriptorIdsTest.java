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

import com.google.protobuf.Descriptors.Descriptor;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class ProtobufDescriptorIdsTest {
    private static final String ORDER = """
            syntax = "proto3";
            package pp.ids;
            message Order {
              string id = 1;
              Item item = 2;
              Status status = 3;
              oneof payment { string iban = 4; int64 card = 5; }
            }
            message Item { string sku = 1; int32 count = 2; }
            enum Status { NEW = 0; DONE = 1; }
            """;

    private static long id(String proto) {
        return ProtobufDescriptorIds.keep(order("ids.proto", proto));
    }

    private static Descriptor order(String fileName, String proto) {
        return ProtoFileParser.parse(Map.of(fileName, proto), fileName).findMessageTypeByName("Order");
    }

    @Test
    void givesTheSameIdWhenOnlyOptionsFileNamesOrTheOrderOfDeclarationsDiffer() {
        final var base = id(ORDER);

        assertThat(ProtobufDescriptorIds.keep(order("other.proto", ORDER))).isEqualTo(base);
        assertThat(id(ORDER.replace("package pp.ids;", "package pp.ids;\noption java_package = \"com.example\";"))).isEqualTo(base);
        assertThat(id(ORDER.replace("int32 count = 2;", "int32 count = 2 [deprecated = true];"))).isEqualTo(base);
        assertThat(id("""
                syntax = "proto3";
                package pp.ids;
                enum Status { NEW = 0; DONE = 1; }
                message Item { int32 count = 2; string sku = 1; }
                message Order {
                  oneof payment { int64 card = 5; string iban = 4; }
                  Status status = 3;
                  Item item = 2;
                  string id = 1;
                }
                """)).isEqualTo(base);
    }

    @Test
    void givesAnotherIdWhenTheMessageOrATypeItReachesChanges() {
        final var base = id(ORDER);

        assertThat(id(ORDER.replace("string id = 1;", "bytes id = 1;"))).isNotEqualTo(base);
        assertThat(id(ORDER.replace("string id = 1;", "string id = 6;"))).isNotEqualTo(base);
        assertThat(id(ORDER.replace("string id = 1;", "string order_id = 1;"))).isNotEqualTo(base);
        assertThat(id(ORDER.replace("string id = 1;", "repeated string id = 1;"))).isNotEqualTo(base);
        assertThat(id(ORDER.replace("string id = 1;", "optional string id = 1;"))).isNotEqualTo(base);
        assertThat(id(ORDER.replace("int32 count = 2;", "sint32 count = 2;"))).isNotEqualTo(base);
        assertThat(id(ORDER.replace("DONE = 1;", "DONE = 2;"))).isNotEqualTo(base);
        assertThat(id(ORDER.replace("oneof payment { string iban = 4; int64 card = 5; }", "string iban = 4; int64 card = 5;"))).isNotEqualTo(base);
    }

    @Test
    void keepsTheDescriptorByItsId() {
        final var descriptor = order("kept.proto", ORDER.replace("pp.ids", "pp.kept"));
        final var id = ProtobufDescriptorIds.keep(descriptor);

        assertThat(ProtobufDescriptorIds.find(id)).isSameAs(descriptor);
        assertThat(ProtobufDescriptorIds.toHex(id)).hasSize(16);
    }
}
