package io.axual.ksml.operation.processor;

/*-
 * ========================LICENSE_START=================================
 * KSML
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

import io.axual.ksml.data.notation.SchemaIdHeaders;
import org.apache.kafka.streams.processor.api.FixedKeyProcessor;
import org.apache.kafka.streams.processor.api.FixedKeyProcessorContext;
import org.apache.kafka.streams.processor.api.FixedKeyRecord;

/**
 * Forwards each record with its own copy of the headers, without the schema id headers that Kafka Streams copied
 * from the input record. Placed just before KSML writes a stream to an output topic, a repartition topic or a store,
 * so the serializer adds the only schema id header. The copy also keeps headers that the serializer adds away from
 * other branches of the stream.
 * The headers of a side that is written as {@code bytes} stay, because those bytes are written as they came in.
 */
public class RemoveSchemaIdHeadersProcessor implements FixedKeyProcessor<Object, Object, Object> {
    private final SchemaIdHeaders schemaIdHeaders;
    private final boolean removeKey;
    private final boolean removeValue;
    private FixedKeyProcessorContext<Object, Object> context;

    public RemoveSchemaIdHeadersProcessor(SchemaIdHeaders schemaIdHeaders, boolean removeKey, boolean removeValue) {
        this.schemaIdHeaders = schemaIdHeaders;
        this.removeKey = removeKey;
        this.removeValue = removeValue;
    }

    @Override
    public void init(FixedKeyProcessorContext<Object, Object> context) {
        this.context = context;
    }

    @Override
    public void process(FixedKeyRecord<Object, Object> rec) {
        context.forward(rec.withHeaders(schemaIdHeaders.without(rec.headers(), removeKey, removeValue)));
    }
}
