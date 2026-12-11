package io.axual.ksml.data.notation.protobuf;

/*-
 * ========================LICENSE_START=================================
 * KSML Data Library - PROTOBUF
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
 * The producer's schema can not be parsed, for example because it has a proto2 {@code group} or uses Protobuf
 * Editions.
 */
public class UnparsableSchemaException extends RuntimeException {
    /**
     * @param message what can not be parsed
     * @param cause   the error of the parser
     */
    public UnparsableSchemaException(String message, Throwable cause) {
        super(message, cause);
    }
}
