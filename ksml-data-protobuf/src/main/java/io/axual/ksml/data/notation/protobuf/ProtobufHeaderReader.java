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

import org.apache.kafka.common.header.Headers;

/**
 * Reads the header that the Apicurio or Confluent serializer writes in front of a Protobuf message, so that KSML can
 * parse the message itself with the descriptor of the stream. A reader never decides the message type.
 */
public interface ProtobufHeaderReader {
    /**
     * Reads the header of one record.
     *
     * @param data    the record key or value as it is on the topic, never {@code null}
     * @param headers the Kafka record headers, may be {@code null}
     * @return what the header holds and where the message starts
     * @throws ProtobufHeaderException when the bytes do not have the expected header
     */
    ProtobufRecordHeader read(byte[] data, Headers headers);
}
