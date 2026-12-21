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

import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.Message;
import com.squareup.wire.schema.internal.parser.ProtoFileElement;
import com.squareup.wire.schema.internal.parser.ProtoParser;
import io.apicurio.registry.resolver.DefaultSchemaResolver;
import io.apicurio.registry.resolver.SchemaParser;
import io.apicurio.registry.serde.protobuf.ProtobufSchemaParser;
import io.apicurio.registry.utils.protobuf.schema.FileDescriptorUtils;
import io.apicurio.registry.utils.protobuf.schema.ProtobufSchema;
import io.axual.ksml.data.notation.protobuf.ProtobufSchemaTexts;

import java.util.Map;

/**
 * Schema resolver of the Apicurio Protobuf serializer that keeps the custom options and {@code extend} blocks of the
 * {@code .proto} text KSML read, when it has one. Apicurio prints the schema from the descriptor, and its printer
 * leaves them out.
 */
class ApicurioProtobufTextSchemaResolver extends DefaultSchemaResolver<ProtobufSchema, Message> {
    @Override
    public void configure(Map<String, ?> configs, SchemaParser<ProtobufSchema, Message> schemaParser) {
        super.configure(configs, new TextSchemaParser());
    }

    static class TextSchemaParser extends ProtobufSchemaParser<Message> {
        @Override
        public ProtoFileElement toProtoFileElement(FileDescriptor fileDescriptor) {
            final var printed = super.toProtoFileElement(fileDescriptor);
            final var text = ProtobufSchemaTexts.find(fileDescriptor);
            if (text == null) return printed;
            return ProtobufCustomOptions.add(printed, ProtoParser.Companion.parse(FileDescriptorUtils.DEFAULT_LOCATION, text), fileDescriptor);
        }
    }
}
