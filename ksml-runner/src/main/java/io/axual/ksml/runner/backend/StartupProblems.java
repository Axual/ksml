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

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

/**
 * The problems that the startup checks found, joined into one message, so that the team sees all of them at once. A
 * problem that needs a reset of the application comes first, because the reset also removes the state and records
 * that most other problems are about, so the team does no work for nothing.
 */
final class StartupProblems {
    static final String HEADER = "KSML 1.x left state or records that this version would lose. Nothing was changed.";
    static final String GUIDE = "see the guide 'Upgrading to 2.0.0'";

    private final List<String> resets = new ArrayList<>();
    private final List<String> problems = new ArrayList<>();
    private final List<String> notes = new ArrayList<>();

    /** Adds a problem line, which starts with {@code "- "}. */
    void add(String problem) {
        problems.add(problem);
    }

    void addAll(Collection<String> problems) {
        this.problems.addAll(problems);
    }

    /** Adds a problem line that needs a reset of the application. */
    void addReset(String problem) {
        resets.add(problem);
    }

    /** Adds a line after the problems, without {@code "- "}, such as a way out for a case that is not 1.x state. */
    void addNote(String note) {
        if (!notes.contains(note)) notes.add(note);
    }

    boolean isEmpty() {
        return resets.isEmpty() && problems.isEmpty();
    }

    /** Throws the joined message when there are problems. */
    void throwIfAny() {
        if (!isEmpty()) throw new ExecutionException(message());
    }

    String message() {
        final var header = resets.isEmpty()
                ? HEADER + " Fix these and start again, " + GUIDE + ":"
                : HEADER + " The application needs a reset: do that first, because it also removes the state and records of most other"
                + " problems. Then fix the rest and start again, " + GUIDE + ":";
        final var lines = new ArrayList<String>();
        lines.add(header);
        lines.addAll(resets);
        lines.addAll(problems);
        lines.addAll(notes);
        return String.join("\n", lines);
    }
}
