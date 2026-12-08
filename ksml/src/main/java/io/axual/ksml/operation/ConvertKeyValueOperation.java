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
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.kstream.KeyValueMapper;
import org.apache.kafka.streams.kstream.Named;

import static io.axual.ksml.data.serde.TombstoneSerde.nullIfTombstone;

public class ConvertKeyValueOperation extends BaseOperation {
    private final UserType targetKeyType;
    private final UserType targetValueType;

    public ConvertKeyValueOperation(OperationConfig config, UserType targetKeyType, UserType targetValueType) {
        super(config);
        this.targetKeyType = targetKeyType;
        this.targetValueType = targetValueType;
    }

    @Override
    public StreamWrapper apply(KStreamWrapper input, TopologyBuildContext context) {
        final var k = input.keyType().flatten();
        final var v = input.valueType().flatten();
        final var kr = streamDataTypeOf(targetKeyType, true).flatten();
        final var vr = streamDataTypeOf(targetValueType, false).flatten();
        final var mapper = context.converter();

        // Set up the mapping function to convert the key and value
        KeyValueMapper<Object, Object, KeyValue<Object, Object>> converter = (key, value) -> {
            // A null key or a tombstone must stay null, else Kafka Streams sees a key or a value
            var convertedKey = key != null
                    ? mapper.convert(k.userType().notation(), flattenValue(key), kr.userType())
                    : null;
            var convertedValue = value != null
                    ? mapper.convert(v.userType().notation(), flattenValue(value), vr.userType())
                    : null;

            // A converted empty key or value can be a typed null: make it null, like the serde does
            return new KeyValue<>(nullIfTombstone(convertedKey), nullIfTombstone(convertedValue));
        };

        // Inject the mapper into the topology
        final var output = name != null
                ? input.stream.map(converter, Named.as(name))
                : input.stream.map(converter);
        // KSML 1.x used this Kafka Streams method too, so the steps after it ran behind the repartition topic already
        context.registerKeyChange(name, true);

        return new KStreamWrapper(output, kr, vr);
    }
}
