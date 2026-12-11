package io.axual.ksml.runner.producer;

/*-
 * ========================LICENSE_START=================================
 * KSML Runner
 * %%
 * Copyright (C) 2021 - 2024 Axual B.V.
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

import io.axual.ksml.data.notation.binary.BinaryNotation;
import io.axual.ksml.data.notation.json.JsonNotation;
import io.axual.ksml.data.object.DataList;
import io.axual.ksml.data.object.DataObject;
import io.axual.ksml.data.object.DataString;
import io.axual.ksml.data.object.DataTuple;
import io.axual.ksml.definition.ParameterDefinition;
import io.axual.ksml.definition.ProducerDefinition;
import io.axual.ksml.execution.ErrorHandler;
import io.axual.ksml.execution.ExecutionContext;
import io.axual.ksml.metric.MetricTags;
import io.axual.ksml.store.StateStores;
import io.axual.ksml.type.UserType;
import io.axual.ksml.user.UserFunction;
import io.axual.ksml.user.UserGenerator;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.Serializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests how {@link ExecutableProducer} handles a message that can not be serialized. The generator is
 * stubbed, so no Python runtime is needed.
 */
class ExecutableProducerTest {

    private static final UserType STRING_TYPE = new UserType(DataString.DATATYPE);
    private static final String TOPIC = "output-topic";

    @BeforeEach
    void registerNotations() {
        // The type conversions of the producer read the default notation from the ExecutionContext
        final var jsonNotation = new JsonNotation();
        ExecutionContext.INSTANCE.notationLibrary().register(JsonNotation.NOTATION_NAME, jsonNotation);
        ExecutionContext.INSTANCE.notationLibrary().register(UserType.DEFAULT_NOTATION, new BinaryNotation(jsonNotation::serde));
    }

    @AfterEach
    void restoreProduceHandler() {
        setProduceHandler(ErrorHandler.HandlerType.CONTINUE_ON_FAIL);
    }

    /** A generator whose {@code call} returns a fixed value, so no Python runtime is needed. */
    private static UserFunction generatorReturning(DataObject result) {
        return new UserFunction("ns", "gen", new ParameterDefinition[0], new UserType(UserGenerator.EXPECTED_RESULT_TYPE), (String[]) null) {
            @Override
            public DataObject call(StateStores stores, DataObject... parameters) {
                return result;
            }
        };
    }

    private static Serializer<Object> passthroughSerializer() {
        return (topic, data) -> new byte[]{1, 2, 3};
    }

    private static ExecutableProducer producer(DataObject generated, Serializer<Object> valueSerializer, long count, long batchSize) {
        final var tags = new MetricTags();
        final var strategy = new ProducerStrategy(null, "ns", "gen", tags, new ProducerDefinition(null, null, null, null, count, batchSize, null));
        return new ExecutableProducer(generatorReturning(generated), strategy, tags, TOPIC, STRING_TYPE, STRING_TYPE, null, passthroughSerializer(), valueSerializer);
    }

    /** A producer whose generator returns good1, bad and good2; the value serializer fails for "bad". */
    private static ExecutableProducer producerWithUnserializableMessage() {
        final var messages = new DataList();
        messages.add(new DataTuple(new DataString("k1"), new DataString("good1")));
        messages.add(new DataTuple(new DataString("k2"), new DataString("bad")));
        messages.add(new DataTuple(new DataString("k3"), new DataString("good2")));
        final Serializer<Object> failingSerializer = (topic, data) -> {
            if (new DataString("bad").equals(data)) throw new IllegalArgumentException("value does not match the schema");
            return data.toString().getBytes(StandardCharsets.UTF_8);
        };
        // count: 3 and batchSize: 3, so one call handles all three messages
        return producer(messages, failingSerializer, 3L, 3L);
    }

    private static void setProduceHandler(ErrorHandler.HandlerType type) {
        ExecutionContext.INSTANCE.errorHandling().setProduceHandler(new ErrorHandler(true, "ProduceError", false, type));
    }

    @Test
    @DisplayName("produceMessages skips a message that can not be serialized when the produce handler is continueOnFail")
    void produceMessagesSkipsUnserializableMessageOnContinue() {
        setProduceHandler(ErrorHandler.HandlerType.CONTINUE_ON_FAIL);
        final var producer = producerWithUnserializableMessage();
        final var mockProducer = new MockProducer<>(true, null, new ByteArraySerializer(), new ByteArraySerializer());

        producer.produceMessages(mockProducer);

        assertThat(mockProducer.history())
                .extracting(r -> new String(r.value(), StandardCharsets.UTF_8))
                .containsExactly(new DataString("good1").toString(), new DataString("good2").toString());
        // The skipped message counts for count: 3, so the producer is done
        assertThat(producer.shouldReschedule()).isFalse();
    }

    @Test
    @DisplayName("a producer with a count ends when all its messages can not be serialized")
    void producerWithOnlyUnserializableMessagesEnds() {
        setProduceHandler(ErrorHandler.HandlerType.CONTINUE_ON_FAIL);
        final Serializer<Object> alwaysFailing = (topic, data) -> {
            throw new IllegalArgumentException("value does not match the schema");
        };
        final var producer = producer(new DataTuple(new DataString("key"), new DataString("value")), alwaysFailing, 3L, 1L);
        final var mockProducer = new MockProducer<>(true, null, new ByteArraySerializer(), new ByteArraySerializer());

        var runs = 0;
        do {
            producer.produceMessages(mockProducer);
            runs++;
        } while (producer.shouldReschedule() && runs < 10);

        assertThat(runs).isEqualTo(3);
        assertThat(mockProducer.history()).isEmpty();
    }

    @Test
    @DisplayName("produceMessages throws for a message that can not be serialized when the produce handler is stopOnFail")
    void produceMessagesThrowsForUnserializableMessageOnStop() {
        setProduceHandler(ErrorHandler.HandlerType.STOP_ON_FAIL);
        final var producer = producerWithUnserializableMessage();
        final var mockProducer = new MockProducer<>(true, null, new ByteArraySerializer(), new ByteArraySerializer());

        assertThatThrownBy(() -> producer.produceMessages(mockProducer))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("value does not match the schema");
        assertThat(mockProducer.history()).isEmpty();
    }
}
