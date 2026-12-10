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
import io.axual.ksml.data.notation.Notation;
import io.axual.ksml.data.schema.DataSchema;

import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Finds a Protobuf schema by its message name in the local schema directory, with a {@link ProtobufMessageIndex} of
 * all files of the directory. The index is built when the first name is looked up.
 *
 * <p>Each message is mapped once, so a message that the definition names in two ways (such as {@code Order} and
 * {@code shop.Order}) gets the same schema and descriptor. The caches hold only the messages that the definition names,
 * so they do not grow with the records.</p>
 */
public class ProtobufSchemaLookup implements Notation.SchemaLookup {
    private final ProtobufDescriptorSchemaMapper mapper = new ProtobufDescriptorSchemaMapper();
    private final Map<Path, ProtobufMessageIndex> indexes = new ConcurrentHashMap<>();
    private final Map<Descriptor, ProtobufStructSchema> schemas = new ConcurrentHashMap<>();

    @Override
    public DataSchema resolve(String schemaDirectory, String schemaName) {
        // Without a schema directory there are no local schemas
        if (schemaDirectory == null || schemaDirectory.isEmpty()) return null;
        final var index = indexes.computeIfAbsent(Path.of(schemaDirectory).toAbsolutePath().normalize(), ProtobufMessageIndex::build);
        final var message = index.find(schemaName);
        if (message == null) return null;
        ProtobufDescriptorIds.keep(message);
        return schemas.computeIfAbsent(message, mapper::toDataSchema);
    }
}
