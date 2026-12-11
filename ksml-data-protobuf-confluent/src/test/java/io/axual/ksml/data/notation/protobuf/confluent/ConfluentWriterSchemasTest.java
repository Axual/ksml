package io.axual.ksml.data.notation.protobuf.confluent;

/*-
 * ========================LICENSE_START=================================
 * KSML Data Library - Protobuf Confluent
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

import io.axual.ksml.data.notation.protobuf.ProtobufRecordHeader;
import io.axual.ksml.data.notation.protobuf.UnparsableSchemaException;
import io.confluent.kafka.schemaregistry.ParsedSchema;
import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.client.MockSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import io.confluent.kafka.schemaregistry.protobuf.ProtobufSchema;
import io.confluent.kafka.schemaregistry.protobuf.ProtobufSchemaProvider;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ConfluentWriterSchemasTest {
    private static final String ORDERS = """
            syntax = "proto3";
            package pp.writer;
            message Order { string id = 1; message Line { string sku = 1; } }
            message Customer { string name = 1; }
            """;

    private final MockSchemaRegistryClient client = new MockSchemaRegistryClient(List.of(new ProtobufSchemaProvider()));

    private static ProtobufRecordHeader header(int id, Integer... indexes) {
        return new ProtobufRecordHeader((long) id, null, null, List.of(indexes), 0, 0);
    }

    @Test
    void findsTheMessageByItsIndexes() throws IOException, RestClientException {
        final var id = client.register("orders-value", new ProtobufSchema(ORDERS));
        final var schemas = new ConfluentWriterSchemas(client);

        assertThat(schemas.message(header(id), "pp.writer.Order").getFullName()).isEqualTo("pp.writer.Order");
        assertThat(schemas.message(header(id, 1), "pp.writer.Customer").getFullName()).isEqualTo("pp.writer.Customer");
        assertThat(schemas.message(header(id, 0, 0), "pp.writer.Order.Line").getFullName()).isEqualTo("pp.writer.Order.Line");
    }

    @Test
    void returnsNullWhenTheIndexesPointToNoMessage() throws IOException, RestClientException {
        final var id = client.register("orders-value", new ProtobufSchema(ORDERS));
        final var schemas = new ConfluentWriterSchemas(client);

        assertThat(schemas.message(header(id, 5), "pp.writer.Order")).isNull();
        assertThat(schemas.message(header(id, 0, 3), "pp.writer.Order")).isNull();
    }

    @Test
    void failsForASchemaThatIsNotProtobuf() {
        final var schemas = new ConfluentWriterSchemas(returning(new AvroSchema("\"string\"")));
        final var header = header(1);

        assertThatThrownBy(() -> schemas.message(header, "pp.writer.Order"))
                .isInstanceOf(UnparsableSchemaException.class)
                .hasMessage("schema id 1 is a AVRO schema, not a Protobuf schema");
    }

    @Test
    void failsWithTheCauseWhenTheRegistryAnswersWithAnError() {
        final var error = new RestClientException("Internal error", 500, 50001);
        final var schemas = new ConfluentWriterSchemas(new MockSchemaRegistryClient(List.of(new ProtobufSchemaProvider())) {
            @Override
            public ParsedSchema getSchemaById(int id) throws RestClientException {
                throw error;
            }
        });
        final var header = header(2);

        assertThatThrownBy(() -> schemas.message(header, "pp.writer.Order"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("schema id 2 can not be fetched: Internal error; error code: 50001")
                .hasCause(error);
    }

    private static MockSchemaRegistryClient returning(ParsedSchema schema) {
        return new MockSchemaRegistryClient(List.of(new ProtobufSchemaProvider())) {
            @Override
            public ParsedSchema getSchemaById(int id) {
                return schema;
            }
        };
    }
}
