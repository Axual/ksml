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
import com.google.protobuf.Descriptors.FileDescriptor;
import io.axual.ksml.data.exception.SchemaException;
import io.axual.ksml.data.notation.Notation;
import io.axual.ksml.data.schema.DataSchema;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Finds a Protobuf schema by name in the local schema directory. The file is {@code <name>.proto}; when that file does
 * not exist, the leading parts of a dotted name are dropped one by one, as for the other notations. In the file, the
 * schema is the top-level message with the last part of the name. A name of a nested message fails.
 *
 * <p>Each file is parsed once and each message is mapped once, so a message that the definition names in two ways
 * (such as {@code Order} and {@code shop.Order}) gets the same schema and descriptor. The caches hold only the files
 * and messages that the definition names, so they do not grow with the records.</p>
 */
public class ProtobufSchemaLookup implements Notation.SchemaLookup {
    private static final String FILE_EXTENSION = ".proto";
    private final ProtobufDescriptorSchemaMapper mapper = new ProtobufDescriptorSchemaMapper();
    private final Map<Path, FileDescriptor> files = new ConcurrentHashMap<>();
    private final Map<Descriptor, ProtobufStructSchema> schemas = new ConcurrentHashMap<>();

    @Override
    public DataSchema resolve(String schemaDirectory, String schemaName) {
        // An empty directory means the working directory
        final var directory = Path.of(schemaDirectory != null ? schemaDirectory : "");
        final var fileName = findFile(directory, schemaName);
        if (fileName == null) {
            failForNestedMessage(directory, schemaName);
            return null;
        }
        final var message = findMessage(parse(directory, fileName), fileName, schemaName);
        ProtobufDescriptorIds.keep(message);
        return schemas.computeIfAbsent(message, mapper::toDataSchema);
    }

    private FileDescriptor parse(Path directory, String fileName) {
        return files.computeIfAbsent(directory.resolve(fileName).toAbsolutePath().normalize(),
                path -> new ProtoFileParser(directory).parse(fileName));
    }

    // A name such as sensor_data.Reading, with no file of its own, can name a message inside a top-level message
    private void failForNestedMessage(Path directory, String schemaName) {
        final var parts = schemaName.split("\\.");
        for (var split = parts.length - 1; split > 0; split--) {
            final var outerName = String.join(".", Arrays.copyOfRange(parts, 0, split));
            final var fileName = findFile(directory, outerName);
            if (fileName == null) continue;
            var message = parse(directory, fileName).findMessageTypeByName(parts[split - 1]);
            for (var part = split; message != null && part < parts.length; part++) {
                message = message.findNestedTypeByName(parts[part]);
            }
            if (message != null) {
                throw new SchemaException("The Protobuf message '" + schemaName + "' (" + message.getFullName() + " in "
                        + fileName + ") is a nested message. A nested message can not be the type of a record yet, this"
                        + " comes in a later version of KSML. Use a top-level message");
            }
        }
    }

    private static String findFile(Path directory, String schemaName) {
        var name = schemaName;
        while (true) {
            final var fileName = name + FILE_EXTENSION;
            if (Files.isRegularFile(directory.resolve(fileName))) return fileName;
            final var dot = name.indexOf('.');
            if (dot < 0) return null;
            name = name.substring(dot + 1);
        }
    }

    private static Descriptor findMessage(FileDescriptor file, String fileName, String schemaName) {
        final var message = file.findMessageTypeByName(schemaName.substring(schemaName.lastIndexOf('.') + 1));
        if (message != null) return message;
        final var messages = file.getMessageTypes().stream().map(Descriptor::getFullName).toList();
        throw new SchemaException("Message '" + schemaName + "' not found in " + fileName + ". Messages in this file: " + String.join(", ", messages));
    }
}
