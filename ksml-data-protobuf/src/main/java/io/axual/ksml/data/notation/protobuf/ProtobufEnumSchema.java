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

import io.axual.ksml.data.schema.EnumSchema;
import lombok.EqualsAndHashCode;

import java.util.List;

/**
 * A KSML enum schema made from a Protobuf enum descriptor. A proto3 enum is open: a value may also be a number that
 * is not one of the symbols.
 */
@EqualsAndHashCode(callSuper = true)
public class ProtobufEnumSchema extends EnumSchema {
    private final boolean open;

    public ProtobufEnumSchema(String namespace, String name, List<Symbol> symbols, boolean open) {
        super(namespace, name, null, symbols, null);
        this.open = open;
    }

    @Override
    public boolean acceptsUnknownNumbers() {
        return open;
    }
}
