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

import org.graalvm.home.Version;
import org.junit.jupiter.api.condition.EnabledIf;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The Protobuf conformance suite: every construct of the feature table and every row of the schema-change table of
 * the Protobuf design, for {@code apicurio_protobuf} and {@code confluent_protobuf}. A case checks what Python sees,
 * the bytes that KSML writes (parsed with the descriptors of {@code protoc}) and the schema that KSML registers
 * (read back by the registry's own consumer).
 * <p>
 * A case that {@code main} does not pass yet has a gap with its ticket. Then the design check must fail and the
 * check of today's behaviour must pass, so the suite stays green and notices both a fix and an unplanned change.
 */
@EnabledIf(value = "onGraalVM", disabledReason = "This test needs GraalVM to run")
class ProtobufConformanceTest {
    @TempDir
    Path state;

    static boolean onGraalVM() {
        return Version.getCurrent().isRelease();
    }

    static Stream<Arguments> features() {
        return arguments(ConformanceCases.features());
    }

    static Stream<Arguments> schemaChanges() {
        return arguments(ConformanceCases.schemaChanges());
    }

    private static Stream<Arguments> arguments(List<ConformanceCase> cases) {
        return cases.stream().flatMap(testCase -> Stream.of(ConformanceFlavour.values()).map(flavour -> Arguments.of(testCase, flavour)));
    }

    @ParameterizedTest(name = "{0} [{1}]")
    @MethodSource("features")
    void feature(ConformanceCase testCase, ConformanceFlavour flavour) {
        check(testCase, flavour);
    }

    @ParameterizedTest(name = "{0} [{1}]")
    @MethodSource("schemaChanges")
    void schemaChange(ConformanceCase testCase, ConformanceFlavour flavour) {
        check(testCase, flavour);
    }

    private void check(ConformanceCase testCase, ConformanceFlavour flavour) {
        final var outcome = ConformanceOutcome.observe(testCase, flavour, state);
        final var design = testCase.design(flavour);
        final var gap = testCase.gap(flavour);
        final var designDifferences = outcome.differences(design);
        final var title = testCase.name + " [" + flavour + "] ";
        if (gap == null) {
            assertTrue(designDifferences.isEmpty(), () -> title + "not as the design says:\n" + String.join("\n", designDifferences) + "\nOutcome:\n" + outcome.describe());
            return;
        }
        assertFalse(designDifferences.isEmpty(), () -> title + gap.ticket() + ": case passes now, remove the marker");
        final var todayDifferences = outcome.differences(gap.today());
        assertTrue(todayDifferences.isEmpty(), () -> title + "behaviour of main changed (marker " + gap.ticket() + "):\n" + String.join("\n", todayDifferences) + "\nOutcome:\n" + outcome.describe());
    }
}
