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

import java.util.Map;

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

    /**
     * Returns the picker of the registered version to write, when the notation does not register schemas.
     *
     * @param entryName    the name of the notation entry, for messages
     * @param serdeConfigs the serde settings of the notation
     * @return the picker, or null when the serializer registers or picks the schema itself
     */
    default ProtobufVersionPinning versionPinner(String entryName, Map<String, ?> serdeConfigs) {
        return null;
    }

    /**
     * Returns the fetcher of the schemas that producers wrote records with, for the check of each schema id.
     *
     * @param serdeConfigs the serde settings of the notation
     * @return the fetcher, or null when the notation has no registry to ask
     */
    default ProtobufWriterSchemas writerSchemas(Map<String, ?> serdeConfigs) {
        return null;
    }
}
