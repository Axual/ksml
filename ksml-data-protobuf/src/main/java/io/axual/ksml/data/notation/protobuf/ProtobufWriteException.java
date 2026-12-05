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
 * KSML data does not fit the Protobuf message that it is written as. The message names the Protobuf message, the
 * field path and the reason.
 */
public class ProtobufWriteException extends BaseException {
    /**
     * A value does not fit its field.
     */
    public static final String REASON_VALUE = "value";
    /**
     * The data has a field that the message does not have.
     */
    public static final String REASON_EXTRA_FIELD = "extra-field";

    private final String reason;

    public ProtobufWriteException(String message, String reason) {
        super("data", message);
        this.reason = reason;
    }

    /**
     * @return {@link #REASON_VALUE} or {@link #REASON_EXTRA_FIELD}
     */
    public String reason() {
        return reason;
    }
}
