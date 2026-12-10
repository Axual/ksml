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

import com.google.protobuf.Descriptors.Descriptor;

import java.io.IOException;

import io.axual.ksml.data.notation.protobuf.ProtobufRecordHeader;
import io.axual.ksml.data.notation.protobuf.ProtobufWriterSchemas;
import io.axual.ksml.data.notation.protobuf.UnparsableSchemaException;
import io.confluent.kafka.schemaregistry.ParsedSchema;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import io.confluent.kafka.schemaregistry.protobuf.MessageIndexes;
import io.confluent.kafka.schemaregistry.protobuf.ProtobufSchema;

/**
 * Fetches the schema of a record from a Confluent registry, by the schema id in its header.
 */
final class ConfluentWriterSchemas implements ProtobufWriterSchemas {
    private final SchemaRegistryClient client;

    /**
     * @param client the guarded registry client
     */
    ConfluentWriterSchemas(SchemaRegistryClient client) {
        this.client = client;
    }

    @Override
    public Descriptor message(ProtobufRecordHeader header, String local) {
        final long id = header.schemaId();
        final ParsedSchema schema;
        try {
            schema = client.getSchemaById((int) id);
        } catch (IOException | RestClientException e) {
            throw new IllegalStateException("schema id " + id + " can not be fetched: " + e.getMessage(), e);
        }
        if (!(schema instanceof ProtobufSchema protobufSchema)) {
            throw new UnparsableSchemaException("schema id " + id + " is a " + schema.schemaType() + " schema, not a Protobuf schema", null);
        }
        try {
            return protobufSchema.toDescriptor(protobufSchema.toMessageName(new MessageIndexes(header.messageIndexes())));
        } catch (IllegalArgumentException | IndexOutOfBoundsException _) {
            // The indexes point to no message of the schema
            return null;
        } catch (RuntimeException e) {
            throw new UnparsableSchemaException("schema id " + id + " can not be parsed: " + e.getMessage(), e);
        }
    }
}
