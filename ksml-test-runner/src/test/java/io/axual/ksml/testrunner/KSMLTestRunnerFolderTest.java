package io.axual.ksml.testrunner;

/*-
 * ========================LICENSE_START=================================
 * KSML Test Runner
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

import org.junit.jupiter.api.Test;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;

class KSMLTestRunnerFolderTest {
    private static final Path WORKING_DIRECTORY = Path.of("").toAbsolutePath();

    @Test
    void bareFileNameIsInTheWorkingDirectory() {
        assertEquals(WORKING_DIRECTORY, KSMLTestRunner.folderOf(Path.of("my-test.yaml")));
    }

    @Test
    void relativePathKeepsItsFolder() {
        assertEquals(WORKING_DIRECTORY.resolve("tests"), KSMLTestRunner.folderOf(Path.of("tests", "my-test.yaml")));
    }

    @Test
    void absolutePathKeepsItsFolder() {
        final var folder = WORKING_DIRECTORY.resolve("tests");
        assertEquals(folder, KSMLTestRunner.folderOf(folder.resolve("my-test.yaml")));
    }
}
