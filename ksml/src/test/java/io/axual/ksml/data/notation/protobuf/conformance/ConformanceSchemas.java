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

import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.DescriptorValidationException;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.util.JsonFormat;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The schema sets of the conformance suite in {@code src/test/resources/protobuf-conformance}. A set is a folder with
 * {@code .proto} files and the {@code descriptor.pb.base64} that {@code generate-descriptors.sh} made with
 * {@code protoc}, so every case checks KSML against the descriptors of {@code protoc}.
 */
final class ConformanceSchemas {
    static final String ROOT = "/protobuf-conformance";
    static final String DESCRIPTOR_FILE = "descriptor.pb.base64";
    private static final Map<String, Map<String, FileDescriptor>> FILES = new ConcurrentHashMap<>();

    private ConformanceSchemas() {
    }

    /**
     * @param set the folder of the set, relative to the root, such as {@code scalars3} or {@code evolution/added-field/writer}
     * @return the folder on disk, to use as the schema directory of KSML
     */
    static Path directory(String set) {
        try {
            final var url = Objects.requireNonNull(ConformanceSchemas.class.getResource(ROOT + "/" + set), "No schema set " + set);
            return Path.of(url.toURI());
        } catch (URISyntaxException e) {
            throw new IllegalStateException(e);
        }
    }

    /**
     * @param set  the folder of the set
     * @param name the full name of a message, such as {@code conformance.Scalars3}
     * @return the descriptor of the message, built from the descriptor set of {@code protoc}
     */
    static Descriptor message(String set, String name) {
        for (final var file : files(set).values()) {
            final var packageName = file.getPackage();
            final var localName = packageName.isEmpty() ? name : name.startsWith(packageName + ".") ? name.substring(packageName.length() + 1) : null;
            if (localName == null) continue;
            final var parts = localName.split("\\.");
            var message = file.findMessageTypeByName(parts[0]);
            for (var i = 1; message != null && i < parts.length; i++) message = message.findNestedTypeByName(parts[i]);
            if (message != null) return message;
        }
        throw new IllegalArgumentException("No message " + name + " in schema set " + set);
    }

    /**
     * @param set the folder of the set
     * @return a type registry with every message of the set, for JSON with {@code Any}
     */
    static JsonFormat.TypeRegistry typeRegistry(String set) {
        final var builder = JsonFormat.TypeRegistry.newBuilder();
        files(set).values().forEach(file -> file.getMessageTypes().forEach(builder::add));
        return builder.build();
    }

    /**
     * @param set  the folder of the set
     * @param file the path of a {@code .proto} file in the set
     * @return the text of the file
     */
    static String text(String set, String file) {
        try {
            return Files.readString(directory(set).resolve(file));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static Map<String, FileDescriptor> files(String set) {
        return FILES.computeIfAbsent(set, ConformanceSchemas::load);
    }

    private static Map<String, FileDescriptor> load(String set) {
        try {
            final var lines = Files.readAllLines(directory(set).resolve(DESCRIPTOR_FILE));
            final var text = String.join("", lines.stream().filter(line -> !line.startsWith("#")).toList());
            final var descriptorSet = FileDescriptorSet.parseFrom(Base64.getMimeDecoder().decode(text.strip()));
            final var protos = new HashMap<String, FileDescriptorProto>();
            descriptorSet.getFileList().forEach(file -> protos.put(file.getName(), file));
            final var built = new HashMap<String, FileDescriptor>();
            for (final var name : protos.keySet()) build(name, protos, built);
            return built;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    // protoc lists the imports of a file before the file, but a map keeps no order, so build the imports first
    private static FileDescriptor build(String name, Map<String, FileDescriptorProto> protos, Map<String, FileDescriptor> built) {
        final var done = built.get(name);
        if (done != null) return done;
        final var proto = protos.get(name);
        if (proto == null) throw new IllegalStateException("Import " + name + " is not in the descriptor set");
        final List<FileDescriptor> imports = proto.getDependencyList().stream().map(dependency -> build(dependency, protos, built)).toList();
        try {
            final var file = FileDescriptor.buildFrom(proto, imports.toArray(new FileDescriptor[0]));
            built.put(name, file);
            return file;
        } catch (DescriptorValidationException e) {
            throw new IllegalStateException("The protoc descriptor of " + name + " does not build", e);
        }
    }

    /**
     * Parses JSON into a message of a {@code protoc} descriptor.
     *
     * @param set     the folder of the set, for the type registry
     * @param message the descriptor
     * @param json    the JSON text, in the Protobuf JSON mapping
     * @return the message
     */
    static com.google.protobuf.DynamicMessage fromJson(String set, Descriptor message, String json) {
        final var builder = com.google.protobuf.DynamicMessage.newBuilder(message);
        try {
            JsonFormat.parser().usingTypeRegistry(typeRegistry(set)).merge(json, builder);
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalArgumentException("The JSON of the case does not fit " + message.getFullName() + ": " + e.getMessage(), e);
        }
        return builder.build();
    }
}
