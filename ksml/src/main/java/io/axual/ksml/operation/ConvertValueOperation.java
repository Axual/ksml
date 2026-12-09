package io.axual.ksml.operation;

/*-
 * ========================LICENSE_START=================================
 * KSML
 * %%
 * Copyright (C) 2021 - 2023 Axual B.V.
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

import io.axual.ksml.generator.TopologyBuildContext;
import io.axual.ksml.stream.KStreamWrapper;
import io.axual.ksml.stream.StreamWrapper;
import io.axual.ksml.type.UserType;
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.kstream.ValueMapper;

import static io.axual.ksml.data.serde.TombstoneSerde.nullIfTombstone;

public class ConvertValueOperation extends BaseOperation {
    private final UserType targetValueType;

    public ConvertValueOperation(OperationConfig config, UserType targetValueType) {
        super(config);
        this.targetValueType = targetValueType;
    }

    @Override
    public StreamWrapper apply(KStreamWrapper input, TopologyBuildContext context) {
        final var k = input.keyType();
        final var v = input.valueType().flatten();
        final var vr = streamDataTypeOf(targetValueType, false).flatten();
        final var mapper = context.converter();

        // Set up the mapping function to convert the value
        ValueMapper<Object, Object> converter = value -> {
            // A tombstone must stay null, else Kafka Streams sees a value
            if (value == null) return null;
            final var valueAsData = flattenValue(value);
            // A converted empty value can be a typed null: make it null, like the serde does
            return nullIfTombstone(mapper.convert(v.userType().notation(), valueAsData, vr.userType()));
        };

        // Inject the mapper into the topology
        final var output = name != null
                ? input.stream.mapValues(converter, Named.as(name))
                : input.stream.mapValues(converter);
        // KSML 1.x used this Kafka Streams method too, so a repartition topic after it stayed behind it
        context.registerValueChange(name, true);

        return new KStreamWrapper(output, k, vr);
    }
}
