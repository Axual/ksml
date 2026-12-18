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

import com.google.protobuf.Descriptors.FileDescriptor;

import java.util.Collections;
import java.util.Map;
import java.util.WeakHashMap;

/**
 * Keeps the {@code .proto} text of each file that {@link ProtoFileParser} built from text. A serializer that must
 * register a schema can use this text, instead of printing the descriptor again and losing parts of it, such as
 * custom options and {@code extend} blocks.
 */
public final class ProtobufSchemaTexts {
    // Weak keys: a descriptor that nobody uses any more takes its text with it
    private static final Map<FileDescriptor, String> TEXTS = Collections.synchronizedMap(new WeakHashMap<>());

    private ProtobufSchemaTexts() {
    }

    static void keep(FileDescriptor file, String text) {
        TEXTS.put(file, text);
    }

    /**
     * @param file a file descriptor
     * @return the {@code .proto} text the file was built from, or {@code null} when it was not built from text
     */
    public static String find(FileDescriptor file) {
        return TEXTS.get(file);
    }
}
