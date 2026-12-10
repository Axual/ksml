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
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.nio.file.AccessDeniedException;
import java.nio.file.FileSystemLoopException;
import java.nio.file.FileVisitOption;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * All messages of the {@code .proto} files and descriptor sets of a schema directory, by their full name.
 *
 * <p>A schema name is found in two steps. First as a full name, when no other full name ends with it. Then as the
 * end of exactly one full name, cut at a dot. A name with a leading dot is a full name only. Messages of the package
 * {@code google.protobuf}, such as the well-known types, are not in the index.</p>
 *
 * <p>The directory is read with its sub-folders. Symbolic links are followed, names that start with a dot are
 * skipped, each real file is read once and a link loop is skipped. This is the layout of a Kubernetes ConfigMap
 * mount.</p>
 */
@Slf4j
public final class ProtobufMessageIndex {
    static final String PROTO_EXTENSION = ".proto";
    static final String DESCRIPTOR_SET_EXTENSION = ".desc";
    private static final String WELL_KNOWN_PACKAGE = "google.protobuf";

    private record Entry(Descriptor message, String file) {
    }

    private final Path directory;
    private final Map<String, Entry> messages = new TreeMap<>();
    private final Map<String, String> brokenFiles = new TreeMap<>();
    private final Set<String> fileNames = new HashSet<>();

    private ProtobufMessageIndex(Path directory) {
        this.directory = directory;
    }

    /**
     * Reads all files of a schema directory.
     *
     * @param directory the schema directory
     * @return the index
     * @throws SchemaException when a file uses a group or an Edition, or two files declare the same full name
     */
    public static ProtobufMessageIndex build(Path directory) {
        final var root = directory.toAbsolutePath().normalize();
        final var index = new ProtobufMessageIndex(root);
        final var files = findFiles(root);
        final var parser = new ProtoFileParser(root);
        final Map<String, String> setFiles = new HashMap<>();
        for (final var desc : files.descriptorSets()) {
            final byte[] bytes;
            try {
                bytes = Files.readAllBytes(root.resolve(desc));
            } catch (IOException e) {
                throw new SchemaException("Could not read Protobuf descriptor set '" + desc + "': " + e.getMessage(), e);
            }
            for (final var file : parser.parseDescriptorSet(desc, bytes)) {
                setFiles.putIfAbsent(file.getName(), desc);
                index.add(file, file.getName() + " in " + desc);
            }
        }
        for (final var proto : files.protoFiles()) {
            index.fileNames.add(baseName(proto));
            if (setFiles.containsKey(proto)) {
                log.info("Protobuf file '{}' is also in descriptor set '{}'. KSML uses the descriptor set", proto, setFiles.get(proto));
            } else {
                index.addProtoFile(parser, proto);
            }
        }
        files.descriptorSets().forEach(desc -> index.fileNames.add(baseName(desc)));
        log.info("Read {} Protobuf files with {} messages from schema directory {}",
                files.protoFiles().size() + files.descriptorSets().size(), index.messages.size(), root);
        return index;
    }

    private void add(FileDescriptor file, String label) {
        // The Google well-known types are built in, a copy in the schema directory does not count
        if (file.getPackage().equals(WELL_KNOWN_PACKAGE)) return;
        for (final var message : file.getMessageTypes()) add(message, label);
    }

    private void add(Descriptor message, String label) {
        final var earlier = messages.get(message.getFullName());
        if (earlier != null && earlier.message().getFile() != message.getFile()) {
            throw new SchemaException("Protobuf message " + message.getFullName() + " is declared in two files: " + earlier.file()
                    + " and " + label + ". A full name must be unique in the schema directory " + directory);
        }
        messages.put(message.getFullName(), new Entry(message, label));
        for (final var nested : message.getNestedTypes()) add(nested, label);
    }

    /**
     * Finds the message of a schema name.
     *
     * @param name the schema name, for example {@code shop.Order}, {@code Order} or {@code .shop.Order}
     * @return the message, or {@code null} when no message has this name
     * @throws SchemaException when the name fits more than one message, is a file name, or is a short name while
     *                         a file of the directory does not parse
     */
    public Descriptor find(String name) {
        if (name.startsWith(".")) {
            final var entry = messages.get(name.substring(1));
            if (entry == null) return notFound(name);
            warnForBrokenFiles(name);
            return entry.message();
        }
        final List<Entry> candidates = new ArrayList<>();
        for (final var entry : messages.entrySet()) {
            if (fits(entry.getKey(), name)) candidates.add(entry.getValue());
        }
        if (!messages.containsKey(name) && !brokenFiles.isEmpty()) {
            throw new SchemaException("Protobuf schema '" + name + "' is not the full name of a message, and these files do not parse: "
                    + brokenFileList() + ". KSML can not know which message the name means. Fix the files,"
                    + " or use the full name of the message");
        }
        if (candidates.size() > 1) throw ambiguous(name, candidates);
        if (candidates.isEmpty()) return notFound(name);
        warnForBrokenFiles(name);
        return candidates.getFirst().message();
    }

    private void addProtoFile(ProtoFileParser parser, String proto) {
        final FileDescriptor file;
        try {
            file = parser.parse(proto);
        } catch (ProtoFileParser.UnsupportedFeatureException e) {
            throw e;
        } catch (SchemaException e) {
            log.warn("Protobuf file '{}' is left out of the schema index, because it does not parse: {}", proto, e.getMessage());
            brokenFiles.put(proto, e.getMessage());
            return;
        }
        add(file, proto);
    }

    // A full name fits when it is the name, or ends with the name cut at a dot
    private static boolean fits(String fullName, String name) {
        return fullName.equals(name) || fullName.endsWith("." + name);
    }

    private Descriptor notFound(String name) {
        if (fileNames.contains(name)) {
            throw new SchemaException("Protobuf schema '" + name + "' is the name of a file. A Protobuf schema name is the name"
                    + " of a message, for example its full name 'package.Message'");
        }
        if (!brokenFiles.isEmpty()) {
            throw new SchemaException("Protobuf schema '" + name + "' was not found, and these files do not parse: "
                    + brokenFileList());
        }
        return null;
    }

    private String brokenFileList() {
        return String.join("; ", brokenFiles.entrySet().stream().map(e -> e.getKey() + " (" + e.getValue() + ")").toList());
    }

    private void warnForBrokenFiles(String name) {
        if (!brokenFiles.isEmpty()) {
            log.warn("Protobuf schema '{}' is a full name, so KSML uses it, although these files do not parse: {}",
                    name, String.join(", ", brokenFiles.keySet()));
        }
    }

    private SchemaException ambiguous(String name, List<Entry> candidates) {
        final var found = candidates.stream().map(c -> c.message().getFullName() + " (" + c.file() + ")").toList();
        final var longer = candidates.stream().map(c -> shortestUniqueName(c.message().getFullName())).toList();
        final var proposal = longer.size() == 1 ? "'" + longer.getFirst() + "'"
                : String.join(", ", longer.subList(0, longer.size() - 1).stream().map(l -> "'" + l + "'").toList())
                + " or '" + longer.getLast() + "'";
        return new SchemaException("Protobuf schema '" + name + "' is ambiguous: " + String.join(", ", found)
                + ". Use a longer name, for example " + proposal + ".");
    }

    // The shortest end of the full name that fits only this message; a leading dot when every end fits more
    private String shortestUniqueName(String fullName) {
        final var parts = fullName.split("\\.");
        for (int i = parts.length - 1; i >= 0; i--) {
            final var candidate = String.join(".", List.of(parts).subList(i, parts.length));
            if (messages.keySet().stream().filter(n -> fits(n, candidate)).count() == 1) return candidate;
        }
        return "." + fullName;
    }

    private static String baseName(String path) {
        final var fileName = Path.of(path).getFileName().toString();
        return fileName.substring(0, fileName.lastIndexOf('.'));
    }

    private record FoundFiles(List<String> protoFiles, List<String> descriptorSets) {
    }

    private static FoundFiles findFiles(Path root) {
        final var found = new TreeMap<String, Path>();
        try {
            Files.walkFileTree(root, EnumSet.of(FileVisitOption.FOLLOW_LINKS), Integer.MAX_VALUE, new SimpleFileVisitor<>() {
                @Override
                public FileVisitResult preVisitDirectory(Path dir, BasicFileAttributes attrs) {
                    return !dir.equals(root) && hidden(dir) ? FileVisitResult.SKIP_SUBTREE : FileVisitResult.CONTINUE;
                }

                @Override
                public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) {
                    final var name = file.getFileName().toString();
                    if (!hidden(file) && attrs.isRegularFile() && (name.endsWith(PROTO_EXTENSION) || name.endsWith(DESCRIPTOR_SET_EXTENSION))) {
                        found.put(root.relativize(file).toString().replace('\\', '/'), file);
                    }
                    return FileVisitResult.CONTINUE;
                }

                @Override
                public FileVisitResult visitFileFailed(Path file, IOException e) throws IOException {
                    if (e instanceof FileSystemLoopException) {
                        log.warn("Schema directory {}: skips {}, because it is a link loop", root, file);
                        return FileVisitResult.CONTINUE;
                    }
                    throw e;
                }
            });
        } catch (IOException e) {
            final var reason = e instanceof AccessDeniedException ? "no permission to read " + e.getMessage() : e.toString();
            throw new SchemaException("Could not read the schema directory " + root + ": " + reason, e);
        }
        final List<String> protoFiles = new ArrayList<>();
        final List<String> descriptorSets = new ArrayList<>();
        final Set<Path> realPaths = new HashSet<>();
        for (final var entry : found.entrySet()) {
            // A file that two links reach is read once
            if (!realPaths.add(realPath(entry.getValue()))) continue;
            (entry.getKey().endsWith(PROTO_EXTENSION) ? protoFiles : descriptorSets).add(entry.getKey());
        }
        return new FoundFiles(protoFiles, descriptorSets);
    }

    private static boolean hidden(Path path) {
        return path.getFileName() != null && path.getFileName().toString().startsWith(".");
    }

    private static Path realPath(Path path) {
        try {
            return path.toRealPath();
        } catch (IOException _) {
            return path.toAbsolutePath().normalize();
        }
    }
}
