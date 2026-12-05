package io.axual.ksml.data.notation.protobuf;

/*-
 * ========================LICENSE_START=================================
 * KSML Data Library - JSON Schema
 * %%
 * Copyright (C) 2021 - 2025 Axual B.V.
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

import io.axual.ksml.data.serde.SerdeSupplier;

/**
 * Marker interface for vendor-backed Protobuf Serde suppliers.
 *
 * <p>Vendor modules (e.g., confluent/apicurio) implement this interface to provide
 * concrete Kafka Serde instances capable of handling Protobuf encoded data.</p>
 */
public interface ProtobufSerdeSupplier extends SerdeSupplier {
    /**
     * Returns the reader of the header that this supplier's serializer writes in front of a message.
     *
     * @param isKey whether the reader is for record keys
     * @return the header reader
     */
    ProtobufHeaderReader headerReader(boolean isKey);

    /**
     * Returns whether the header that the serializer writes can name a nested message.
     *
     * @return false when the header holds only the simple name of the message
     */
    default boolean writesNestedMessages() {
        return true;
    }
}
