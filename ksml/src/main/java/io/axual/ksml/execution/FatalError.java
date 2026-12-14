package io.axual.ksml.execution;

/*-
 * ========================LICENSE_START=================================
 * KSML
 * %%
 * Copyright (C) 2021 - 2023 Axual B.V.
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

import com.microsoft.kiota.ApiException;
import io.axual.ksml.data.exception.BaseException;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class FatalError {

    public static final String NEW_LINE = System.lineSeparator();
    public static final String LOG_ITEM_SEPARATOR = "===========" + NEW_LINE;

    private FatalError() {
    }

    public static RuntimeException report(Throwable t) {
        // An error that report() already logged is passed on without logging it again
        if (t instanceof ReportedError reported) return reported;
        var messageBuilder = new StringBuilder().append(NEW_LINE);
        messageBuilder.append("FatalError").append(NEW_LINE).append(LOG_ITEM_SEPARATOR);
        printExceptionDetails(messageBuilder, t);
        log.error(messageBuilder.toString());
        // Keep the cause, so callers and tests can still find the original error
        return new ReportedError(t.getMessage(), t);
    }

    private static void printExceptionDetails(StringBuilder messageBuilder, Throwable t) {
        // Skip causes whose text this message already holds, but keep the stack trace of the deepest one
        var traced = t;
        var cause = t.getCause();
        while (isPrintable(cause) && repeats(t, cause)) {
            traced = cause;
            cause = cause.getCause();
        }
        if (isPrintable(cause)) {
            printExceptionDetails(messageBuilder, cause);
            messageBuilder.append(LOG_ITEM_SEPARATOR).append(NEW_LINE);
            messageBuilder.append("Above error caused: ").append(t.getMessage()).append(NEW_LINE);
        } else {
            messageBuilder.append("Description: ").append(ErrorHandling.messageOf(t)).append(NEW_LINE);
        }
        messageBuilder.append("Stack trace: ").append(NEW_LINE);
        for (var ste : traced.getStackTrace()) {
            messageBuilder.append("  %s::%s @ %s:%s".formatted(ste.getClassName(), ste.getMethodName(), ste.getFileName(), ste.getLineNumber())).append(NEW_LINE);
        }
    }

    // A cause that report() already logged is not printed again
    private static boolean isPrintable(Throwable cause) {
        return cause != null && !(cause instanceof ReportedError);
    }

    // A registry client error has no message, so a wrapper that only names its class does not repeat it
    private static boolean repeats(Throwable t, Throwable cause) {
        final var reason = cause instanceof ApiException ? ErrorHandling.messageOf(cause) : BaseException.reasonOf(cause);
        return t.getMessage() != null && reason != null && t.getMessage().contains(reason);
    }

    private static final class ReportedError extends RuntimeException {
        private ReportedError(String message, Throwable cause) {
            super(message, cause);
        }
    }
}
