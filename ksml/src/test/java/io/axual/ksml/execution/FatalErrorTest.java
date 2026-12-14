package io.axual.ksml.execution;

/*-
 * ========================LICENSE_START=================================
 * KSML
 * %%
 * Copyright (C) 2021 - 2024 Axual B.V.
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

import io.apicurio.registry.rest.client.models.ProblemDetails;
import io.axual.ksml.data.exception.BaseException;
import io.axual.ksml.exception.ExecutionException;
import io.axual.ksml.exception.TopologyException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static io.axual.ksml.testutil.LogCapture.stderrOf;
import static org.assertj.core.api.Assertions.assertThat;

class FatalErrorTest {

    @Test
    @DisplayName("report wraps a throwable into a runtime exception carrying its message")
    void reportReturnsRuntimeExceptionWithMessage() {
        final var reported = FatalError.report(new IllegalStateException("boom"));
        assertThat(reported).isInstanceOf(RuntimeException.class).hasMessage("boom");
    }

    @Test
    @DisplayName("report returns the top-level message and keeps the reported throwable as cause")
    void reportReturnsTopLevelMessageAndKeepsCause() {
        final var cause = new IllegalArgumentException("root cause");
        final var wrapper = new RuntimeException("wrapper", cause);
        final var reported = FatalError.report(wrapper);
        // report() logs the full cause chain and returns a fresh exception with the top-level message,
        // which keeps the reported throwable, so the root cause can still be found.
        assertThat(reported).hasMessage("wrapper").hasCause(wrapper).hasRootCause(cause);
    }

    @Test
    @DisplayName("report passes on an already reported error without wrapping it again")
    void reportPassesOnReportedError() {
        final var reported = FatalError.report(new IllegalStateException("boom"));
        assertThat(FatalError.report(reported)).isSameAs(reported);
    }

    @Test
    @DisplayName("report does not print a cause that was already reported")
    void reportDoesNotPrintReportedCauseAgain() throws Exception {
        final var reported = FatalError.report(new IllegalStateException("inner"));
        final var log = stderrOf(() -> FatalError.report(new RuntimeException("outer", reported)));
        assertThat(log).contains("Description: outer").doesNotContain("Description: inner");
    }

    @Test
    @DisplayName("report describes an Apicurio ProblemDetails by its status, title and detail, as its message is empty")
    void reportDescribesProblemDetails() throws Exception {
        final var problem = new ProblemDetails();
        problem.setTitle("Unauthorized");
        problem.setDetail("Invalid credentials");
        problem.setStatus(401);
        assertThat(stderrOf(() -> FatalError.report(problem))).contains("Description: HTTP 401, Unauthorized, Invalid credentials");
    }

    @Test
    @DisplayName("report describes a ProblemDetails that the registry client wrapped in an error that only names its class")
    void reportDescribesWrappedProblemDetails() throws Exception {
        final var problem = new ProblemDetails();
        problem.setTitle("Unauthorized");
        problem.setDetail("Invalid credentials");
        problem.setStatus(401);
        final var wrapper = new RuntimeException(problem);
        assertThat(stderrOf(() -> FatalError.report(wrapper))).contains("Description: HTTP 401, Unauthorized, Invalid credentials");
    }

    @Test
    @DisplayName("report prints a cause once when the outer message already holds its reason")
    void reportPrintsRepeatedCauseOnce() throws Exception {
        final var inner = new ExecutionException("Error in function f: NameError");
        final var outer = new TopologyException("Error in topology \"t\": " + BaseException.reasonOf(inner), inner);
        final var log = stderrOf(() -> FatalError.report(outer));
        assertThat(log)
                .contains("Description: KSML topology error: Error in topology \"t\": Error in function f: NameError")
                .doesNotContain("Above error caused")
                .containsOnlyOnce("Description:");
    }

    @Test
    @DisplayName("report still prints a cause with a reason of its own")
    void reportPrintsOtherCause() throws Exception {
        final var log = stderrOf(() -> FatalError.report(new RuntimeException("outer", new IllegalStateException("inner"))));
        assertThat(log).contains("Description: inner").contains("Above error caused: outer");
    }
}
