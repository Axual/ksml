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
import io.axual.ksml.operation.processor.OperationProcessorSupplier;
import io.axual.ksml.operation.processor.TransformKeyProcessor;
import io.axual.ksml.stream.KStreamWrapper;
import io.axual.ksml.stream.StreamWrapper;
import io.axual.ksml.user.UserKeyTransformer;
import org.apache.kafka.streams.kstream.KStream;

public class TransformKeyOperation extends BaseOperation {
    private static final String MAPPER_NAME = "Mapper";
    private final FunctionDefinition mapper;

    /** Whether the function of the step uses stores, which changes how KSML builds the step (AXPD-13074). */
    public boolean usesStores() {
        return !mapper.storeNames().isEmpty();
    }

    public TransformKeyOperation(OperationConfig config, FunctionDefinition mapper) {
        super(config);
        this.mapper = mapper;
    }

    @Override
    public StreamWrapper apply(KStreamWrapper input, TopologyBuildContext context) {
        /*    Kafka Streams method signatures:
         *    <KR> KStream<KR, V> selectKey(
         *          final KeyValueMapper<? super K, ? super V, ? extends KR> mapper,
         *          final Named named)
         *    <KOut, VOut> KStream<KOut, VOut> process(
         *          final ProcessorSupplier<? super K, ? super V, KOut, VOut> processorSupplier,
         *          final Named named,
         *          final String... stateStoreNames)
         */

        checkNotNull(mapper, MAPPER_NAME.toLowerCase());
        final var k = input.keyType().flatten();
        final var v = input.valueType();
        final var kr = streamDataTypeOf(firstSpecificType(mapper, k), true);
        final var map = userFunctionOf(context, MAPPER_NAME, mapper, kr, superOf(k), superOf(v.flatten()));
        final var userMap = new UserKeyTransformer(map, tags);
        final var named = namedOf();
        final var stream = withoutSchemaIdHeadersBeforeKeyChange(input.stream, kr, v, context);

        // Without stores, use selectKey, so the optimizer sees the key change (see BaseOperation.markKeyChange)
        if (mapper.storeNames().isEmpty()) {
            final KStream<Object, Object> output = named != null
                    ? stream.selectKey(userMap, named)
                    : stream.selectKey(userMap);
            return new KStreamWrapper(output, kr, v);
        }

        final var storeNames = mapper.storeNames().toArray(String[]::new);
        final var supplier = new OperationProcessorSupplier<>(
                name,
                TransformKeyProcessor::new,
                (stores, rec) -> userMap.apply(stores, flattenValue(rec.key()), flattenValue(rec.value())),
                storeNames,
                storeDefinitions(context, storeNames));
        final KStream<Object, Object> output = markKeyChange(named != null
                ? stream.process(supplier, named, storeNames)
                : stream.process(supplier, storeNames), context);
        return new KStreamWrapper(output, kr, v);
    }
}
