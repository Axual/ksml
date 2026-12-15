package io.axual.ksml.data.notation.protobuf.conformance;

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

import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Message;
import io.apicurio.registry.resolver.ParsedSchema;
import io.apicurio.registry.resolver.client.RegistryClientFacade;
import io.apicurio.registry.serde.kafka.KafkaDeserializer;
import io.apicurio.registry.serde.protobuf.MessageIndexesUtil;
import io.apicurio.registry.serde.protobuf.ProtobufDeserializer;
import io.apicurio.registry.utils.protobuf.schema.ProtobufSchema;
import io.axual.ksml.data.notation.protobuf.ProtobufMessageIndexes;
import org.apache.kafka.common.serialization.Deserializer;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.List;

/**
 * Apicurio deserializer that finds the message at the message indexes, as a Confluent consumer does. The Apicurio
 * 3.3 deserializer reads the indexes but does not use them, so it can not read the Confluent wire format alone.
 */
final class IndexReadingApicurioDeserializer extends ProtobufDeserializer<Message> {
    IndexReadingApicurioDeserializer(RegistryClientFacade client) {
        super(client);
    }

    @SuppressWarnings("unchecked")
    static Deserializer<Object> create(RegistryClientFacade client) {
        return (Deserializer<Object>) (Deserializer<?>) new KafkaDeserializer<ProtobufSchema, Message>(new IndexReadingApicurioDeserializer(client)) {
        };
    }

    @Override
    protected Message internalReadData(ParsedSchema<ProtobufSchema> schema, ByteBuffer buffer, int start, int length) {
        final var in = new ByteArrayInputStream(buffer.array(), buffer.arrayOffset() + start, length);
        try {
            final var indexes = MessageIndexesUtil.readFrom(in);
            final var file = schema.getParsedSchema().getProtoFileElement();
            final var descriptor = find(schema.getParsedSchema().getFileDescriptor().getMessageTypes(), file.getPackageName(),
                    ProtobufMessageIndexes.messageNameAt(file, indexes));
            return DynamicMessage.parseFrom(descriptor, in);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static Descriptor find(List<Descriptor> messages, String packageName, String fullName) {
        var name = fullName;
        if (packageName != null && !packageName.isEmpty()) name = name.substring(packageName.length() + 1);
        Descriptor result = null;
        for (final var part : name.split("\\.")) {
            final var list = result == null ? messages : result.getNestedTypes();
            result = list.stream().filter(d -> d.getName().equals(part)).findFirst().orElseThrow();
        }
        return result;
    }
}
