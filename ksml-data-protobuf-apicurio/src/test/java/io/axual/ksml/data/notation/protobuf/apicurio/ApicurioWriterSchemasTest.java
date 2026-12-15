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

import io.apicurio.registry.resolver.client.RegistryArtifactReference;
import io.apicurio.registry.resolver.client.RegistryClientFacade;
import io.apicurio.registry.rest.client.models.ArtifactReference;
import io.apicurio.registry.serde.config.SerdeConfig;
import io.axual.ksml.data.notation.protobuf.ProtobufRecordHeader;
import io.axual.ksml.data.notation.protobuf.UnparsableSchemaException;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ApicurioWriterSchemasTest {
    private static final String ORDER = """
            syntax = "proto3";
            package pp.writer;
            message Order { string id = 1; }
            """;

    private final RegistryClientFacade client = mock(RegistryClientFacade.class);

    private static ProtobufRecordHeader header(long id, String messageName) {
        return new ProtobufRecordHeader(id, null, messageName, null, 0, 0);
    }

    @Test
    void fetchesTheSchemaByContentIdByDefault() {
        when(client.getSchemaByContentId(7L)).thenReturn(ORDER);

        final var message = new ApicurioWriterSchemas(client, Map.of()).message(header(7, "Order"), "pp.writer.Order");

        assertThat(message.getFullName()).isEqualTo("pp.writer.Order");
        verify(client, never()).getSchemaByGlobalId(anyLong(), anyBoolean());
    }

    @Test
    void fetchesTheSchemaByGlobalIdWhenTheSerdeSaysSo() {
        when(client.getSchemaByGlobalId(9L, false)).thenReturn(ORDER);

        final var message = new ApicurioWriterSchemas(client, Map.of(SerdeConfig.USE_ID, "globalId")).message(header(9, "Order"), "pp.writer.Order");

        assertThat(message.getFullName()).isEqualTo("pp.writer.Order");
        verify(client, never()).getSchemaByContentId(anyLong());
    }

    @Test
    void addsTheReferencesAndTheirReferences() {
        when(client.getSchemaByContentId(1L)).thenReturn("""
                syntax = "proto3";
                package pp.writer;
                import "customer.proto";
                message Order { string id = 1; Customer customer = 2; }
                """);
        when(client.getReferencesByContentId(1L)).thenReturn(List.of(reference("customer.proto", "customer")));
        when(client.getSchemaByGAV("default", "customer", "1")).thenReturn("""
                syntax = "proto3";
                package pp.writer;
                import "address.proto";
                message Customer { Address address = 1; }
                """);
        when(client.getReferencesByGAV("default", "customer", "1")).thenReturn(List.of(reference("address.proto", "address")));
        when(client.getSchemaByGAV("default", "address", "1")).thenReturn("""
                syntax = "proto3";
                package pp.writer;
                message Address { string city = 1; }
                """);

        final var message = new ApicurioWriterSchemas(client, Map.of()).message(header(1, "Order"), "pp.writer.Order");

        assertThat(message.findFieldByName("customer").getMessageType().findFieldByName("address").getMessageType().getFullName())
                .isEqualTo("pp.writer.Address");
    }

    @Test
    void findsANestedMessageByItsSimpleName() {
        when(client.getSchemaByContentId(2L)).thenReturn("""
                syntax = "proto3";
                package pp.writer;
                message Outer { message Line { string sku = 1; } }
                """);

        final var message = new ApicurioWriterSchemas(client, Map.of()).message(header(2, "Line"), "pp.writer.Outer.Line");

        assertThat(message.getFullName()).isEqualTo("pp.writer.Outer.Line");
    }

    @Test
    void picksTheMessageWithTheLocalNameWhenTwoHaveTheSameSimpleName() {
        when(client.getSchemaByContentId(3L)).thenReturn("""
                syntax = "proto3";
                package pp.writer;
                message A { message Item { string a = 1; } }
                message B { message Item { string b = 1; } }
                """);
        final var schemas = new ApicurioWriterSchemas(client, Map.of());

        assertThat(schemas.message(header(3, "Item"), "pp.writer.B.Item").getFullName()).isEqualTo("pp.writer.B.Item");
        assertThat(schemas.message(header(3, "Item"), "pp.writer.Other").getFullName()).isEqualTo("pp.writer.A.Item");
    }

    @Test
    void findsTheMessageAtTheMessageIndexes() {
        when(client.getSchemaByContentId(6L)).thenReturn("""
                syntax = "proto3";
                package pp.writer;
                enum Kind { A = 0; }
                message Order { string id = 1; }
                message Outer { message Skip { string s = 1; } message Line { string sku = 1; } }
                """);
        final var schemas = new ApicurioWriterSchemas(client, Map.of());

        assertThat(schemas.message(indexes(6, 1, 1), "pp.writer.Order").getFullName()).isEqualTo("pp.writer.Outer.Line");
        assertThat(schemas.message(indexes(6, 0), "pp.writer.Outer.Line").getFullName()).isEqualTo("pp.writer.Order");
        assertThat(schemas.message(indexes(6, 2), "pp.writer.Order")).isNull();
    }

    private static ProtobufRecordHeader indexes(long id, Integer... indexes) {
        return new ProtobufRecordHeader(id, null, null, List.of(indexes), 0, 0);
    }

    @Test
    void hintsAtAGlobalIdOrAnEightByteId() {
        assertThat(new ApicurioWriterSchemas(client, Map.of()).unknownIdHint())
                .contains("global id or an 8-byte id")
                .contains("apicurio.registry.use-id=contentId")
                .contains("apicurio.ccompat.legacy-id-mode.enabled=true");
    }

    @Test
    void returnsNullWhenTheSchemaHasNoMessageWithTheName() {
        when(client.getSchemaByContentId(4L)).thenReturn(ORDER);

        assertThat(new ApicurioWriterSchemas(client, Map.of()).message(header(4, "Missing"), "pp.writer.Order")).isNull();
    }

    @Test
    void failsWhenTheSchemaCanNotBeParsed() {
        when(client.getSchemaByContentId(5L)).thenReturn("this is not a proto file");
        final var schemas = new ApicurioWriterSchemas(client, Map.of());
        final var header = header(5, "Order");

        assertThatThrownBy(() -> schemas.message(header, "pp.writer.Order"))
                .isInstanceOf(UnparsableSchemaException.class)
                .hasMessageStartingWith("schema id 5 can not be parsed");
    }

    private static RegistryArtifactReference reference(String name, String artifactId) {
        final var reference = new ArtifactReference();
        reference.setName(name);
        reference.setGroupId(null);
        reference.setArtifactId(artifactId);
        reference.setVersion("1");
        return RegistryArtifactReference.fromClientArtifactReference(reference);
    }
}
