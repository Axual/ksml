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

/**
 * How KSML handles one type of error (consume, process or produce).
 *
 * @param log             whether the error is logged
 * @param loggerName      the name of the logger for the error
 * @param logPayload      whether the key and value of the record are logged
 * @param handlerType     whether KSML continues, stops or retries
 * @param deadLetterTopic the topic that gets the source record of a record that failed, or null for none
 */
public record ErrorHandler(boolean log, String loggerName, boolean logPayload, HandlerType handlerType, String deadLetterTopic) {
    public ErrorHandler(boolean log, String loggerName, boolean logPayload, HandlerType handlerType) {
        this(log, loggerName, logPayload, handlerType, null);
    }

    public enum HandlerType {
        CONTINUE_ON_FAIL,
        STOP_ON_FAIL,
        RETRY_ON_FAIL
    }
}
