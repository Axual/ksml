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

import com.google.protobuf.AnyProto;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.EnumDescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.Descriptors.DescriptorValidationException;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.DurationProto;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.EmptyProto;
import com.google.protobuf.ExtensionRegistry;
import com.google.protobuf.FieldMaskProto;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.StructProto;
import com.google.protobuf.TextFormat;
import com.google.protobuf.TimestampProto;
import com.google.protobuf.WrappersProto;
import com.squareup.wire.schema.Location;
import com.squareup.wire.schema.Schema;
import com.squareup.wire.schema.SchemaLoader;
import com.squareup.wire.schema.internal.SchemaEncoder;
import com.squareup.wire.schema.internal.parser.EnumElement;
import com.squareup.wire.schema.internal.parser.FieldElement;
import com.squareup.wire.schema.internal.parser.MessageElement;
import com.squareup.wire.schema.internal.parser.ReservedElement;
import com.squareup.wire.schema.internal.parser.TypeElement;
import io.axual.ksml.data.exception.SchemaException;
import kotlin.ranges.IntRange;
import lombok.extern.slf4j.Slf4j;
import okio.FileSystem;
import okio.ForwardingFileSystem;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

/**
 * Turns {@code .proto} text into a protobuf-java {@link FileDescriptor}, with Wire's {@link SchemaLoader} and
 * Wire's own {@link SchemaEncoder}. No Wire type leaves this class.
 *
 * <p>Imports are looked up in the schema directory and may not point outside it. The Google well-known types
 * are built in: they are the descriptors of protobuf-java itself. {@code SchemaEncoder} leaves out
 * {@code reserved} ranges and names and an explicit {@code json_name}, and does not escape a {@code bytes}
 * default. This class adds them back from Wire's model, so the result is the same as with {@code protoc}.</p>
 */
@Slf4j
public final class ProtoFileParser {
    private static final Map<String, FileDescriptor> BUILT_IN = Map.of(
            "google/protobuf/any.proto", AnyProto.getDescriptor(),
            "google/protobuf/descriptor.proto", DescriptorProtos.getDescriptor(),
            "google/protobuf/duration.proto", DurationProto.getDescriptor(),
            "google/protobuf/empty.proto", EmptyProto.getDescriptor(),
            "google/protobuf/field_mask.proto", FieldMaskProto.getDescriptor(),
            "google/protobuf/struct.proto", StructProto.getDescriptor(),
            "google/protobuf/timestamp.proto", TimestampProto.getDescriptor(),
            "google/protobuf/wrappers.proto", WrappersProto.getDescriptor());

    private static final String EDITIONS = "editions";

    /**
     * A {@code .proto} file uses a feature that KSML does not read from {@code .proto} text: a group or an Edition.
     */
    @SuppressWarnings("java:S110") // a SchemaException, so code that catches SchemaException still gets it
    public static final class UnsupportedFeatureException extends SchemaException {
        UnsupportedFeatureException(String message, Throwable cause) {
            super(message, cause);
        }
    }

    private final Path schemaDirectory;
    // Built files by path, shared by all parses, so a file that two files import is one descriptor
    private final Map<String, FileDescriptor> built = new HashMap<>();
    private final Map<String, FileDescriptorProto> fromDescriptorSets = new HashMap<>();

    /**
     * @param schemaDirectory the folder that holds the {@code .proto} files and their imports
     */
    public ProtoFileParser(Path schemaDirectory) {
        this.schemaDirectory = schemaDirectory.toAbsolutePath().normalize();
    }

    /**
     * Parses one file of the schema directory, with all its imports.
     *
     * @param fileName the path of the file, relative to the schema directory (for example {@code shop/order.proto})
     * @return the descriptor of the file, with its imports built
     * @throws SchemaException when the file or one of its imports can not be read or is not valid
     */
    public synchronized FileDescriptor parse(String fileName) {
        final var file = schemaDirectory.resolve(fileName).normalize();
        if (!file.startsWith(schemaDirectory)) {
            throw new SchemaException("Protobuf file '" + fileName + "' is outside the schema directory " + schemaDirectory);
        }
        if (built.containsKey(fileName)) return built.get(fileName);
        final Schema schema;
        try {
            final var loader = new SchemaLoader(new InsideDirectory(FileSystem.SYSTEM, schemaDirectory));
            // Without this, Wire keeps the imported message types but drops their fields
            loader.setLoadExhaustively(true);
            loader.initRoots(
                    List.of(Location.get(schemaDirectory.toString(), fileName)),
                    List.of(Location.get(schemaDirectory.toString())));
            schema = loader.loadSchema();
        } catch (SchemaException e) {
            throw e;
        } catch (Exception e) {
            // Wire is Kotlin code, so it can throw an IOException that it does not declare
            final var message = "Could not parse Protobuf file '" + fileName + "': " + e.getMessage();
            if (isUnsupportedFeature(e)) {
                throw new UnsupportedFeatureException(message + ". Use a descriptor set made by protoc instead", e);
            }
            throw new SchemaException(message, e);
        }
        try {
            return build(schema, new SchemaEncoder(schema), fileName, built);
        } catch (SchemaException e) {
            throw e;
        } catch (InvalidProtocolBufferException | DescriptorValidationException | RuntimeException e) {
            throw new SchemaException("Could not build a descriptor for Protobuf file '" + fileName + "': " + e.getMessage(), e);
        }
    }

    /**
     * Parses {@code .proto} texts that are not files in the schema directory, for example a schema from a schema
     * registry and the schemas it refers to. The texts are written to a temporary folder, which is deleted afterwards.
     *
     * @param files    the texts by their import path
     * @param fileName the path of the file to parse, a key of {@code files}
     * @return the descriptor of the file, with its imports built
     * @throws SchemaException when a text is not valid or an import is missing
     */
    public static FileDescriptor parse(Map<String, String> files, String fileName) {
        Path dir = null;
        try {
            dir = createPrivateTempDirectory();
            for (final var entry : files.entrySet()) {
                final var target = dir.resolve(entry.getKey()).normalize();
                if (!target.startsWith(dir)) {
                    throw new SchemaException("Protobuf file name '" + entry.getKey() + "' is not a relative path");
                }
                Files.createDirectories(target.getParent());
                Files.writeString(target, entry.getValue());
            }
            return new ProtoFileParser(dir).parse(fileName);
        } catch (IOException e) {
            throw new SchemaException("Could not write Protobuf texts to a temporary folder", e);
        } finally {
            if (dir != null) deleteQuietly(dir);
        }
    }

    /**
     * Reads a descriptor set, made by {@code protoc --descriptor_set_out=Name.desc --include_imports}. Its files need
     * no compiling. A later {@link #parse(String)} of a path that the set holds returns the file of the set.
     *
     * @param name  the name of the descriptor set, for errors
     * @param bytes the content of the descriptor set
     * @return the files of the set, in the order of the set
     * @throws SchemaException when the set can not be read, uses an Edition, misses an import, or holds a file
     *                         that an earlier set holds with other content
     */
    public synchronized List<FileDescriptor> parseDescriptorSet(String name, byte[] bytes) {
        final DescriptorProtos.FileDescriptorSet set;
        try {
            set = DescriptorProtos.FileDescriptorSet.parseFrom(bytes);
        } catch (InvalidProtocolBufferException e) {
            throw new SchemaException("Could not read Protobuf descriptor set '" + name + "': " + e.getMessage(), e);
        }
        final Map<String, FileDescriptorProto> files = new LinkedHashMap<>();
        for (final var file : set.getFileList()) {
            if (EDITIONS.equals(file.getSyntax())) {
                throw new UnsupportedFeatureException("Protobuf descriptor set '" + name + "': file '" + file.getName()
                        + "' uses an Edition, which KSML does not support. Use syntax proto2 or proto3", null);
            }
            final var earlier = fromDescriptorSets.get(file.getName());
            if (earlier != null && !earlier.equals(file)) {
                throw new SchemaException("Protobuf descriptor set '" + name + "' holds the file '" + file.getName()
                        + "' with other content than an earlier descriptor set");
            }
            files.put(file.getName(), file);
        }
        final List<FileDescriptor> result = new ArrayList<>();
        for (final var path : files.keySet()) {
            try {
                result.add(buildFromSet(name, path, files));
            } catch (DescriptorValidationException e) {
                throw new SchemaException("Could not build Protobuf file '" + path + "' of descriptor set '" + name + "': " + e.getMessage(), e);
            }
        }
        return result;
    }

    private FileDescriptor buildFromSet(String name, String path, Map<String, FileDescriptorProto> files) throws DescriptorValidationException {
        if (BUILT_IN.containsKey(path)) return BUILT_IN.get(path);
        if (fromDescriptorSets.containsKey(path)) return built.get(path);
        final var proto = files.get(path);
        if (proto == null) {
            throw new SchemaException("Protobuf descriptor set '" + name + "' misses the import '" + path
                    + "'. Make it with protoc --include_imports");
        }
        final List<FileDescriptor> dependencies = new ArrayList<>();
        for (final var dependency : proto.getDependencyList()) dependencies.add(buildFromSet(name, dependency, files));
        final FileDescriptor result;
        try {
            result = withCustomOptions(FileDescriptor.buildFrom(proto, dependencies.toArray(new FileDescriptor[0])));
        } catch (InvalidProtocolBufferException e) {
            throw new SchemaException("Could not read the options of Protobuf file '" + path + "' of descriptor set '" + name + "': " + e.getMessage(), e);
        }
        built.put(path, result);
        fromDescriptorSets.put(path, proto);
        return result;
    }

    // Wire reads groups and Editions, and then refuses them
    private static boolean isUnsupportedFeature(Exception e) {
        final var message = e.getMessage() != null ? e.getMessage() : "";
        return message.contains("'group' is not supported") || message.contains("edition is not currently supported");
    }

    private static FileDescriptor build(Schema schema, SchemaEncoder encoder, String path, Map<String, FileDescriptor> built)
            throws InvalidProtocolBufferException, DescriptorValidationException {
        if (BUILT_IN.containsKey(path)) return BUILT_IN.get(path);
        if (built.containsKey(path)) return built.get(path);
        final var protoFile = schema.protoFile(path);
        if (protoFile == null) throw new SchemaException("Protobuf import '" + path + "' was not found");
        var proto = FileDescriptorProto.parseFrom(encoder.encode(protoFile).toByteArray());
        proto = addReservedAndJsonNames(proto, protoFile.toElement().getTypes());
        final List<FileDescriptor> dependencies = new ArrayList<>();
        for (final var dependency : proto.getDependencyList()) {
            dependencies.add(build(schema, encoder, dependency, built));
        }
        final var result = withCustomOptions(FileDescriptor.buildFrom(proto, dependencies.toArray(new FileDescriptor[0])));
        keepText(result, protoFile.getLocation());
        built.put(path, result);
        return result;
    }

    /**
     * Reads the custom options of a file as extension fields. Without this they stay unknown fields of the options,
     * and the registry serializers leave them out of the schema text they register.
     */
    private static FileDescriptor withCustomOptions(FileDescriptor file) throws InvalidProtocolBufferException, DescriptorValidationException {
        final var registry = ExtensionRegistry.newInstance();
        if (!addExtensions(file, registry, new HashSet<>())) return file;
        final var proto = file.toProto();
        final var withOptions = FileDescriptorProto.parseFrom(proto.toByteString(), registry);
        if (withOptions.equals(proto)) return file;
        return FileDescriptor.buildFrom(withOptions, file.getDependencies().toArray(new FileDescriptor[0]));
    }

    private static boolean addExtensions(FileDescriptor file, ExtensionRegistry registry, Set<String> seen) {
        if (!seen.add(file.getName())) return false;
        var added = false;
        for (final var dependency : file.getDependencies()) added |= addExtensions(dependency, registry, seen);
        final var extensions = new ArrayList<>(file.getExtensions());
        final var messages = new ArrayDeque<>(file.getMessageTypes());
        while (!messages.isEmpty()) {
            final var message = messages.poll();
            extensions.addAll(message.getExtensions());
            messages.addAll(message.getNestedTypes());
        }
        for (final var extension : extensions) {
            if (extension.getJavaType() == FieldDescriptor.JavaType.MESSAGE) {
                registry.add(extension, DynamicMessage.getDefaultInstance(extension.getMessageType()));
            } else {
                registry.add(extension);
            }
            added = true;
        }
        return added;
    }

    // The text of the file itself, for the custom options that the Apicurio serializer leaves out
    private static void keepText(FileDescriptor file, Location location) {
        try {
            ProtobufSchemaTexts.keep(file, Files.readString(Path.of(location.getBase(), location.getPath())));
        } catch (IOException | RuntimeException e) {
            log.warn("Can not read {}, the schema that apicurio_protobuf registers leaves out its custom options: {}",
                    location.getPath(), e.getMessage());
        }
    }

    private static FileDescriptorProto addReservedAndJsonNames(FileDescriptorProto proto, List<TypeElement> elements) {
        final var builder = proto.toBuilder();
        for (int i = 0; i < builder.getExtensionCount(); i++) fixBytesDefault(builder.getExtensionBuilder(i));
        final var byName = byName(elements);
        for (int i = 0; i < builder.getMessageTypeCount(); i++) {
            if (byName.get(builder.getMessageType(i).getName()) instanceof MessageElement element) {
                fixMessage(builder.getMessageTypeBuilder(i), element);
            }
        }
        for (int i = 0; i < builder.getEnumTypeCount(); i++) {
            if (byName.get(builder.getEnumType(i).getName()) instanceof EnumElement element) {
                fixEnum(builder.getEnumTypeBuilder(i), element);
            }
        }
        return builder.build();
    }

    private static void fixMessage(DescriptorProto.Builder message, MessageElement element) {
        if (message.getReservedRangeCount() == 0 && message.getReservedNameCount() == 0) {
            for (final var value : reservedValues(element.getReserveds())) {
                if (value instanceof Integer n) message.addReservedRangeBuilder().setStart(n).setEnd(n + 1);
                if (value instanceof IntRange r) message.addReservedRangeBuilder().setStart(r.getFirst()).setEnd(r.getLast() + 1);
                if (value instanceof String s) message.addReservedName(s);
            }
        }
        final Map<String, String> jsonNames = new HashMap<>();
        final List<FieldElement> fields = new ArrayList<>(element.getFields());
        element.getOneOfs().forEach(o -> fields.addAll(o.getFields()));
        fields.stream().filter(f -> f.getJsonName() != null).forEach(f -> jsonNames.put(f.getName(), f.getJsonName()));
        for (int i = 0; i < message.getFieldCount(); i++) {
            final var jsonName = jsonNames.get(message.getField(i).getName());
            if (jsonName != null) message.getFieldBuilder(i).setJsonName(jsonName);
            fixBytesDefault(message.getFieldBuilder(i));
        }
        for (int i = 0; i < message.getExtensionCount(); i++) fixBytesDefault(message.getExtensionBuilder(i));
        final var nested = byName(element.getNestedTypes());
        for (int i = 0; i < message.getNestedTypeCount(); i++) {
            if (nested.get(message.getNestedType(i).getName()) instanceof MessageElement child) {
                fixMessage(message.getNestedTypeBuilder(i), child);
            }
        }
        for (int i = 0; i < message.getEnumTypeCount(); i++) {
            if (nested.get(message.getEnumType(i).getName()) instanceof EnumElement child) {
                fixEnum(message.getEnumTypeBuilder(i), child);
            }
        }
    }

    // Wire writes a bytes default as raw text, a descriptor holds it escaped as protoc writes it
    private static void fixBytesDefault(FieldDescriptorProto.Builder field) {
        if (field.getType() == FieldDescriptorProto.Type.TYPE_BYTES && field.hasDefaultValue()) {
            field.setDefaultValue(TextFormat.escapeBytes(ByteString.copyFrom(field.getDefaultValue(), StandardCharsets.ISO_8859_1)));
        }
    }

    private static void fixEnum(EnumDescriptorProto.Builder enumType, EnumElement element) {
        if (enumType.getReservedRangeCount() > 0 || enumType.getReservedNameCount() > 0) return;
        // Enum reserved ranges include their end, message reserved ranges do not
        for (final var value : reservedValues(element.getReserveds())) {
            if (value instanceof Integer n) enumType.addReservedRangeBuilder().setStart(n).setEnd(n);
            if (value instanceof IntRange r) enumType.addReservedRangeBuilder().setStart(r.getFirst()).setEnd(r.getLast());
            if (value instanceof String s) enumType.addReservedName(s);
        }
    }

    private static List<Object> reservedValues(List<ReservedElement> reserved) {
        return reserved.stream().flatMap(r -> r.getValues().stream()).toList();
    }

    private static Map<String, TypeElement> byName(List<TypeElement> elements) {
        final Map<String, TypeElement> result = new HashMap<>();
        elements.forEach(e -> result.put(e.getName(), e));
        return result;
    }

    // Only the owner may change the folder, so other users can not swap the texts
    private static Path createPrivateTempDirectory() throws IOException {
        if (FileSystems.getDefault().supportedFileAttributeViews().contains("posix")) {
            return Files.createTempDirectory("ksml-proto", PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------")));
        }
        // Without POSIX rights the home folder of the user is the place that other users can not write to
        return Files.createTempDirectory(Path.of(System.getProperty("user.home")), "ksml-proto");
    }

    private static void deleteQuietly(Path dir) {
        try (Stream<Path> paths = Files.walk(dir)) {
            for (final var path : paths.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(path);
            }
        } catch (IOException _) {
            // A temporary folder that stays behind is not an error
        }
    }

    // A file system view that refuses every path outside the schema directory, so an import can not leave it
    private static final class InsideDirectory extends ForwardingFileSystem {
        private final Path root;

        InsideDirectory(FileSystem delegate, Path root) {
            super(delegate);
            this.root = root;
        }

        @Override
        public okio.Path onPathParameter(okio.Path path, String functionName, String parameterName) {
            final var nio = path.toNioPath().toAbsolutePath().normalize();
            if (!nio.startsWith(root)) {
                throw new SchemaException("Protobuf import '" + path + "' points outside the schema directory " + root);
            }
            return path;
        }
    }
}
