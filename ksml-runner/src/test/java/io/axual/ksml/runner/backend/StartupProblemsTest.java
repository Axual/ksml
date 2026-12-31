package io.axual.ksml.runner.backend;

/*-
 * ========================LICENSE_START=================================
 * KSML Runner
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

import io.axual.ksml.exception.ExecutionException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StartupProblemsTest {
    @Test
    @DisplayName("throws nothing without problems")
    void throwsNothingWithoutProblems() {
        final var problems = new StartupProblems();
        problems.addNote("a note alone is no problem");

        assertThat(problems.isEmpty()).isTrue();
        assertThatCode(problems::throwIfAny).doesNotThrowAnyException();
    }

    @Test
    @DisplayName("joins the problems of all checks into one message, with the notes at the end")
    void joinsProblems() {
        final var problems = new StartupProblems();
        problems.add("- first");
        problems.addAll(List.of("- second", "- third"));
        problems.addNote("A way out.");
        problems.addNote("A way out.");

        assertThatThrownBy(problems::throwIfAny)
                .isInstanceOf(ExecutionException.class)
                .hasMessageEndingWith("""
                        KSML 1.x left state or records that this version would lose. Nothing was changed. Fix these and start again, \
                        see the guide 'Upgrading to 2.0.0':
                        - first
                        - second
                        - third
                        A way out.""");
    }

    @Test
    @DisplayName("puts a problem that needs a reset first, and says so in the header")
    void putsResetFirst() {
        final var problems = new StartupProblems();
        problems.add("- drain the lag");
        problems.addReset("- reset the application");

        assertThat(problems.message().lines().toList())
                .first().asString().contains("The application needs a reset: do that first");
        assertThat(problems.message().lines().skip(1).toList()).containsExactly("- reset the application", "- drain the lag");
    }
}
