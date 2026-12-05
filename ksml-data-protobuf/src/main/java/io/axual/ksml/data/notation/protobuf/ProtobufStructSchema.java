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
import io.axual.ksml.data.schema.StructSchema;
import lombok.EqualsAndHashCode;

import java.util.List;

/**
 * A KSML struct schema made from a Protobuf message descriptor. It keeps the descriptor, which stays the source of
 * truth for reading and writing the message.
 */
@EqualsAndHashCode(callSuper = true)
public class ProtobufStructSchema extends StructSchema {
    @EqualsAndHashCode.Exclude
    private final transient Descriptor descriptor;

    public ProtobufStructSchema(Descriptor descriptor, String namespace, String name, String doc, List<Field> fields, boolean additionalFieldsAllowed) {
        super(namespace, name, doc, fields, additionalFieldsAllowed);
        this.descriptor = descriptor;
    }

    public Descriptor descriptor() {
        return descriptor;
    }
}
