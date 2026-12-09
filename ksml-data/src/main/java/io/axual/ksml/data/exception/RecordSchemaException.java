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
 * The schema of one record is wrong: its header is bad, the registry does not know its schema id (HTTP 404), or its
 * writer's schema does not fit the schema of the stream. Other records can be fine, so the error handler decides
 * whether KSML skips the record or stops.
 */
@SuppressWarnings("java:S110") // a DataException, so code that catches DataException still gets it
public class RecordSchemaException extends DataException {
    /**
     * @param message what is wrong with the record
     */
    public RecordSchemaException(String message) {
        super(message);
    }

    /**
     * @param message what is wrong with the record
     * @param cause   the underlying error
     */
    public RecordSchemaException(String message, Throwable cause) {
        super(message, cause);
    }
}
