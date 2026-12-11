package io.axual.ksml.execution;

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

import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.streams.errors.ErrorHandlerContext;
import org.apache.kafka.streams.errors.ProcessingExceptionHandler;
import org.apache.kafka.streams.errors.StreamsException;
import org.apache.kafka.streams.processor.api.Record;
import org.graalvm.home.Version;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.PolyglotException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;

import java.net.UnknownHostException;

import static io.axual.ksml.execution.ErrorHandler.HandlerType.CONTINUE_ON_FAIL;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

/**
 * Checks the process handler with errors that pass through Python code. GraalVM wraps each Java error in the
 * cause chain in a {@link PolyglotException}, which prints like the Java error but is not an instance of it.
 */
@EnabledIf(value = "isRunningOnGraalVM", disabledReason = "This test needs GraalVM to work")
class ErrorHandlingPolyglotTest {
    private final ErrorHandling errorHandling = new ErrorHandling();
    private final ErrorHandlerContext context = mock(ErrorHandlerContext.class);

    static boolean isRunningOnGraalVM() {
        return Version.getCurrent().isRelease();
    }

    // Called from Python, like a store put whose serializer fails
    public static class Thrower {
        private final RuntimeException error;

        Thrower(RuntimeException error) {
            this.error = error;
        }

        public void put() {
            throw error;
        }
    }

    private static PolyglotException errorFromPython(RuntimeException error) {
        try (var context = Context.newBuilder("python").allowAllAccess(true).build()) {
            context.getBindings("python").putMember("store", new Thrower(error));
            context.eval("python", "store.put()");
        } catch (PolyglotException e) {
            return e;
        }
        throw new AssertionError("Python did not raise an error");
    }

    private ProcessingExceptionHandler.ProcessingHandlerResponse handle(Exception exception) {
        errorHandling.setProcessHandler(new ErrorHandler(true, "ProcessError", false, CONTINUE_ON_FAIL));
        return errorHandling.handle(context, new Record<>("key", "value", 0L), new RuntimeException("function failed", exception));
    }

    @Test
    @DisplayName("a schema registry error raised in Python code stops processing with continueOnFail")
    void registryErrorThroughPython() {
        final var error = errorFromPython(new IllegalStateException("could not serialize", new SerializationException(new UnknownHostException("registry"))));
        assertThat(error).isNotInstanceOf(IllegalStateException.class);
        assertThat(handle(error)).isEqualTo(ProcessingExceptionHandler.ProcessingHandlerResponse.FAIL);
    }

    @Test
    @DisplayName("a Kafka Streams error raised in Python code stops processing with continueOnFail")
    void streamsErrorThroughPython() {
        assertThat(handle(errorFromPython(new StreamsException("Error encountered sending record"))))
                .isEqualTo(ProcessingExceptionHandler.ProcessingHandlerResponse.FAIL);
    }

    @Test
    @DisplayName("any other error raised in Python code is skipped with continueOnFail")
    void otherErrorThroughPython() {
        assertThat(handle(errorFromPython(new IllegalArgumentException("bad value"))))
                .isEqualTo(ProcessingExceptionHandler.ProcessingHandlerResponse.CONTINUE);
    }
}
