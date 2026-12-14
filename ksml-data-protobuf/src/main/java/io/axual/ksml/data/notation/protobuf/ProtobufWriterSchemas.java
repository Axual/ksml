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

import com.google.protobuf.Descriptors.Descriptor;

/**
 * Fetches the schema that a producer wrote a record with, by the schema id in the header of the record.
 */
public interface ProtobufWriterSchemas {
    /**
     * Returns the message of the producer's schema that the header names.
     *
     * @param header the header of the record, with a schema id
     * @param local  the full name of the stream's message, which wins when more messages have the name in the header
     * @return the message, or null when the schema has no message with the name or the indexes of the header
     * @throws UnparsableSchemaException when the schema can not be parsed
     * @throws RuntimeException          when the registry call fails
     */
    Descriptor message(ProtobufRecordHeader header, String local);

    /**
     * @return a hint for a schema id that the registry does not know, or whose schema has no matching message;
     * null when there is none
     */
    default String unknownIdHint() {
        return null;
    }
}
