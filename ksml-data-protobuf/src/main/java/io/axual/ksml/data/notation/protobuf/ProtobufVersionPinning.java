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
import io.axual.ksml.data.exception.RecordSchemaException;

/**
 * Picks the registered version that KSML writes to a topic that it does not own.
 */
public interface ProtobufVersionPinning {
    /**
     * Returns the version that KSML writes to a topic.
     *
     * @param topic the resolved name of the topic
     * @param isKey whether the record key is written
     * @param local the message of the local schema
     * @return the version and its serializer
     * @throws RecordSchemaException when no registered version has the shape of the local schema
     */
    ProtobufVersionPinner.Pin pin(String topic, boolean isKey, Descriptor local);
}
