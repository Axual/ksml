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

import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.DescriptorValidationException;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.InvalidProtocolBufferException;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Writes a message descriptor to bytes and reads it back, so KSML can keep the descriptors of its stores and internal
 * topics in a topic. The bytes are a format byte, the full name of the message, and the {@code .proto} files of the
 * message and of every file it imports, as a {@code FileDescriptorSet}.
 */
public final class ProtobufDescriptorBytes {
    private static final byte FORMAT = 1;

    private ProtobufDescriptorBytes() {
    }

    /**
     * @param descriptor a message descriptor
     * @return the descriptor as bytes
     */
    public static byte[] toBytes(Descriptor descriptor) {
        final var files = new LinkedHashMap<String, FileDescriptorProto>();
        addFile(descriptor.getFile(), files);
        final var set = FileDescriptorSet.newBuilder().addAllFile(files.values()).build();
        try (var bytes = new ByteArrayOutputStream(); var out = new DataOutputStream(bytes)) {
            out.writeByte(FORMAT);
            out.writeUTF(descriptor.getFullName());
            set.writeTo(out);
            out.flush();
            return bytes.toByteArray();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * @param bytes bytes that {@link #toBytes} wrote
     * @return the message descriptor
     * @throws IllegalArgumentException when the bytes do not hold a descriptor
     */
    public static Descriptor fromBytes(byte[] bytes) {
        if (bytes == null || bytes.length == 0) throw new IllegalArgumentException("no bytes");
        try (var in = new DataInputStream(new ByteArrayInputStream(bytes))) {
            final var format = in.readByte();
            if (format != FORMAT) throw new IllegalArgumentException("unknown format " + format);
            final var messageName = in.readUTF();
            final var set = FileDescriptorSet.parseFrom(in);
            final var protos = new HashMap<String, FileDescriptorProto>();
            set.getFileList().forEach(file -> protos.put(file.getName(), file));
            final var built = new HashMap<String, FileDescriptor>();
            for (final var file : set.getFileList()) build(file.getName(), protos, built, new ArrayList<>());
            return find(built.values(), messageName);
        } catch (InvalidProtocolBufferException | DescriptorValidationException e) {
            throw new IllegalArgumentException(e.getMessage(), e);
        } catch (IOException e) {
            throw new IllegalArgumentException("the bytes end too early", e);
        }
    }

    private static void addFile(FileDescriptor file, Map<String, FileDescriptorProto> files) {
        if (files.containsKey(file.getName())) return;
        // Imports first, so a reader can build the files in this order
        file.getDependencies().forEach(dependency -> addFile(dependency, files));
        files.put(file.getName(), file.toProto());
    }

    private static FileDescriptor build(String name, Map<String, FileDescriptorProto> protos, Map<String, FileDescriptor> built, List<String> path)
            throws DescriptorValidationException {
        final var done = built.get(name);
        if (done != null) return done;
        final var proto = protos.get(name);
        if (proto == null) throw new IllegalArgumentException("file " + name + " is missing");
        if (path.contains(name)) throw new IllegalArgumentException("file " + name + " imports itself");
        path.add(name);
        final var dependencies = new ArrayList<FileDescriptor>();
        for (final var dependency : proto.getDependencyList()) dependencies.add(build(dependency, protos, built, path));
        path.removeLast();
        final var result = FileDescriptor.buildFrom(proto, dependencies.toArray(new FileDescriptor[0]));
        built.put(name, result);
        return result;
    }

    private static Descriptor find(Iterable<FileDescriptor> files, String messageName) {
        for (final var file : files) {
            for (final var message : file.getMessageTypes()) {
                final var found = findNested(message, messageName);
                if (found != null) return found;
            }
        }
        throw new IllegalArgumentException("message " + messageName + " is not in the files");
    }

    private static Descriptor findNested(Descriptor message, String messageName) {
        if (message.getFullName().equals(messageName)) return message;
        for (final var nested : message.getNestedTypes()) {
            final var found = findNested(nested, messageName);
            if (found != null) return found;
        }
        return null;
    }
}
