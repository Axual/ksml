package io.axual.ksml.data.exception;

/*-
 * ========================LICENSE_START=================================
 * KSML Data Library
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

/**
 * The schema registry did not answer in time, refused the credentials or the TLS connection, or answered with a
 * server error. The problem is not in the record, so KSML stops instead of skipping the record, also with
 * {@code continueOnFail}.
 */
public class SchemaRegistryUnreachableException extends BaseException {
    private static final String ACTIVITY = "schema registry";
    private final String problem;
    private final String advice;

    /**
     * @param problem what went wrong, starting with the registry, for example "Schema registry https://sr did not
     *                answer within 10 seconds when KSML fetched schema id 42"
     * @param advice  what the user can check, as a full sentence
     * @param cause   the error of the registry client
     */
    public SchemaRegistryUnreachableException(String problem, String advice, Throwable cause) {
        super(ACTIVITY, problem + ". " + advice, cause);
        this.problem = problem;
        this.advice = advice;
    }

    /**
     * Returns the same error with the topic of the record in the first sentence.
     *
     * @param topic the topic of the record
     * @return a new exception, with this exception's cause
     */
    public SchemaRegistryUnreachableException forTopic(String topic) {
        return new SchemaRegistryUnreachableException(problem + " for topic '" + topic + "'", advice, getCause());
    }
}
