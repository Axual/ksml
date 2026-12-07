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

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Checks that the {@code descriptor.pb.base64} of every schema set was made from the {@code .proto} files of the
 * set as they are now. The cases decode with these descriptors, so a stale one makes a case test something else.
 */
class ConformanceDescriptorsTest {
    private static final String HASH_PREFIX = "# proto-sha256: ";

    static List<Path> schemaSets() throws IOException, URISyntaxException {
        final var root = Path.of(Objects.requireNonNull(ConformanceDescriptorsTest.class.getResource(ConformanceSchemas.ROOT)).toURI());
        try (var files = Files.walk(root)) {
            return files.filter(file -> file.getFileName().toString().equals(ConformanceSchemas.DESCRIPTOR_FILE))
                    .map(Path::getParent)
                    .sorted()
                    .toList();
        }
    }

    @ParameterizedTest
    @MethodSource("schemaSets")
    void descriptorMatchesTheProtoFiles(Path set) throws IOException, NoSuchAlgorithmException {
        final var firstLine = Files.readAllLines(set.resolve(ConformanceSchemas.DESCRIPTOR_FILE)).getFirst();
        assertThat(firstLine)
                .as("The .proto files of %s changed after its descriptor was made. Run generate-descriptors.sh.", set)
                .isEqualTo(HASH_PREFIX + hashOfProtoFiles(set));
    }

    // The same hash as generate-descriptors.sh: for each .proto file in path order, its path, a newline and its bytes
    private static String hashOfProtoFiles(Path set) throws IOException, NoSuchAlgorithmException {
        final List<String> paths;
        try (var files = Files.walk(set)) {
            paths = files.filter(file -> file.getFileName().toString().endsWith(".proto"))
                    .map(file -> set.relativize(file).toString().replace('\\', '/'))
                    .sorted()
                    .toList();
        }
        final var content = new ByteArrayOutputStream();
        for (var path : paths) {
            content.write((path + "\n").getBytes(StandardCharsets.UTF_8));
            content.write(Files.readAllBytes(set.resolve(path)));
        }
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(content.toByteArray()));
    }
}
