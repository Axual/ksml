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

import io.axual.ksml.data.exception.BaseException;

/**
 * The bytes of a record do not have the header that the reader expects. The message names the place and what was
 * found, never the values in the record.
 */
public class ProtobufHeaderException extends BaseException {
    private final String detail;

    public ProtobufHeaderException(String message) {
        super("data", message);
        this.detail = message;
    }

    /**
     * @return the message without the general prefix of KSML data errors
     */
    public String detail() {
        return detail;
    }
}
