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

import org.apache.kafka.common.header.Header;
import org.graalvm.home.Version;
import org.junit.jupiter.api.condition.EnabledIf;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Fails when a library update (Wire, or the Apicurio or Confluent serde) changes the schema text that KSML registers
 * or the bytes around a record, because that can break other clients of the same topic. The schema has a
 * {@code map}, an import, a well-known type, a custom option and a {@code bytes} default.
 * <p>
 * To update the golden files after an expected change, see {@code developerdocs/protobuf-conformance.md}. The
 * registered text has no custom option today (AXPD-13015).
 */
@EnabledIf(value = "onGraalVM", disabledReason = "This test needs GraalVM to run")
class ProtobufSchemaPrintingGoldenTest {
    private static final String SET = "printing";
    private static final String DESCRIPTOR_PROTO = "google/protobuf/descriptor.proto";
    private static final String DEFINITION = """
            streams:
              input:
                topic: input
                keyType: string
                valueType: protobuf:Printed
              output:
                topic: output
                keyType: string
                valueType: protobuf:Printed
            pipelines:
              pass:
                from: input
                to: output
            """;
    private static final String RECORD = """
            {"id":"p1","counts":{"a":1,"b":2},"total":{"currency":"EUR","cents":"100"},"created":"2026-12-07T10:00:00Z","magic":"AP8="}""";

    @TempDir
    Path state;

    static boolean onGraalVM() {
        return Version.getCurrent().isRelease();
    }

    @ParameterizedTest
    @EnumSource(ConformanceFlavour.class)
    void registeredSchemaAndRecordBytesStayTheSame(ConformanceFlavour flavour) throws IOException {
        final String actual;
        try (var run = ConformanceRun.start(flavour, ConformanceSchemas.directory(SET), Map.of(), DEFINITION, state)) {
            run.produce("input", "k", ConformanceSchemas.fromJson(SET, ConformanceSchemas.message(SET, "conformance.Printed"), RECORD));
            actual = print(run);
        }

        final var name = "golden-" + flavour.notationType() + ".txt";
        if (Boolean.getBoolean("protobuf.golden.update")) {
            // The class path copy is still the old file, so compare in the next run
            Files.writeString(Path.of("src/test/resources/protobuf-conformance", SET, name), actual, StandardCharsets.UTF_8);
            return;
        }
        final var expected = Files.readString(ConformanceSchemas.directory(SET).resolve(name), StandardCharsets.UTF_8);
        assertThat(actual)
                .as("The registered schema or the record bytes changed. If this is expected, update the golden files as developerdocs/protobuf-conformance.md says.")
                .isEqualTo(expected);
    }

    private static String print(ConformanceRun run) {
        final var hex = HexFormat.of();
        final var result = new StringBuilder();
        for (var subject : run.registry().subjects()) {
            final var text = run.registry().latestSchema(subject).strip();
            result.append("== subject ").append(subject).append('\n')
                    .append("references: ").append(run.registry().latestReferences(subject)).append('\n')
                    // descriptor.proto has about 500 lines and comes from protobuf-java, so only its hash is kept
                    .append(subject.equals(DESCRIPTOR_PROTO) ? "sha256: " + sha256(text) : text).append('\n');
        }
        final var records = run.records("output");
        assertThat(records).hasSize(1);
        final var output = records.getFirst();
        result.append("== output record\n");
        for (Header header : output.headers()) {
            result.append("header ").append(header.key()).append(": ").append(hex.formatHex(header.value())).append('\n');
        }
        result.append("value: ").append(hex.formatHex(output.value())).append('\n');
        return result.toString();
    }

    private static String sha256(String text) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
