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

import com.google.protobuf.CodedInputStream;

import java.util.List;
import java.util.UUID;

/**
 * What a {@link ProtobufHeaderReader} found in front of a Protobuf message.
 *
 * @param schemaId       the schema id (Apicurio content id or Confluent schema id), or {@code null} when the record
 *                       has a schema GUID
 * @param schemaGuid     the Confluent schema GUID, or {@code null}
 * @param messageName    the simple message name of the Apicurio wire format, or {@code null} when the record has none
 * @param messageIndexes the message indexes of the Confluent wire format, or {@code null} when the record has none
 * @param payloadOffset  the position of the first byte of the message
 * @param payloadLength  the number of bytes of the message; 0 is a message with only default values
 */
public record ProtobufRecordHeader(Long schemaId, UUID schemaGuid, String messageName, List<Integer> messageIndexes,
                                   int payloadOffset, int payloadLength) {
    /**
     * Returns a stream over the message, without a copy.
     *
     * @param data the same bytes that were given to the reader
     * @return a stream that starts at the first byte of the message
     */
    public CodedInputStream payloadInput(byte[] data) {
        return CodedInputStream.newInstance(data, payloadOffset, payloadLength);
    }
}
