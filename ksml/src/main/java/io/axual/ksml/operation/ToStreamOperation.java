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


import io.axual.ksml.definition.FunctionDefinition;
import io.axual.ksml.generator.TopologyBuildContext;
import io.axual.ksml.stream.KStreamWrapper;
import io.axual.ksml.stream.KTableWrapper;
import io.axual.ksml.stream.StreamWrapper;
import io.axual.ksml.user.UserKeyTransformer;
import org.apache.kafka.streams.kstream.KStream;

public class ToStreamOperation extends BaseOperation {
    private static final String MAPPER_NAME = "Mapper";
    private final FunctionDefinition mapper;

    /** Whether the step has a mapper, so it changes the key (AXPD-13074). */
    public boolean changesKey() {
        return mapper != null;
    }

    public ToStreamOperation(OperationConfig config, FunctionDefinition mapper) {
        super(config);
        this.mapper = mapper;
    }

    @Override
    public StreamWrapper apply(KTableWrapper input, TopologyBuildContext context) {
        // As in Kafka Streams, where the mapper of toStream has no access to stores
        if (mapper != null && !mapper.storeNames().isEmpty()) {
            throw topologyError("The mapper of toStream step '" + stepName() + "' can not use state stores, but it uses " + String.join(", ", mapper.storeNames())
                    + ". Use toStream without a mapper, followed by mapKey with the stores");
        }

        final var k = input.keyType();
        final var v = input.valueType();
        // The mapper gets a windowed key as a struct. Without a mapper the key stays windowed.
        final var mapperKey = k.flatten();
        final var kr = mapper != null ? streamDataTypeOf(firstSpecificType(mapper, mapperKey), true) : k;
        final var map = mapper != null ? userFunctionOf(context, MAPPER_NAME, mapper, kr, superOf(mapperKey), superOf(v)) : null;
        final var userMap = map != null ? new UserKeyTransformer(map, tags) : null;
        final var named = namedOf();
        final KStream<Object, Object> stream = named != null
                ? input.table.toStream(named)
                : input.table.toStream();
        if (userMap == null) return new KStreamWrapper(stream, kr, v);

        // The same steps as KTable.toStream(mapper), with room for the header step before the key change
        final var output = withoutSchemaIdHeadersBeforeKeyChange(stream, kr, v, context).selectKey(userMap);
        return new KStreamWrapper(output, kr, v);
    }
}
