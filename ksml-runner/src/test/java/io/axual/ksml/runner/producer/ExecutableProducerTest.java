package io.axual.ksml.runner.producer;

/*-
 * ========================LICENSE_START=================================
 * KSML Runner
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

import io.axual.ksml.data.notation.Notation;
import io.axual.ksml.data.notation.NotationContext;
import io.axual.ksml.data.notation.binary.BinaryNotation;
import io.axual.ksml.data.notation.avro.AvroNotation;
import io.axual.ksml.data.notation.avro.confluent.ConfluentAvroNotationProvider;
import io.axual.ksml.data.notation.json.JsonNotation;
import io.axual.ksml.data.notation.jsonschema.JsonSchemaNotation;
import io.axual.ksml.data.notation.jsonschema.confluent.ConfluentJsonSchemaNotationProvider;
import io.axual.ksml.data.notation.protobuf.ProtoFileParser;
import io.axual.ksml.data.notation.protobuf.ProtobufDescriptorSchemaMapper;
import io.axual.ksml.data.notation.protobuf.ProtobufMessageMapper;
import io.axual.ksml.data.notation.protobuf.ProtobufNotation;
import io.axual.ksml.data.notation.protobuf.ProtobufWriteException;
import io.axual.ksml.data.object.DataInteger;
import io.axual.ksml.data.object.DataObject;
import io.axual.ksml.data.object.DataList;
import io.axual.ksml.data.object.DataNull;
import io.axual.ksml.data.object.DataString;
import io.axual.ksml.data.object.DataStruct;
import io.axual.ksml.data.object.DataTuple;
import io.axual.ksml.data.schema.DataSchema;
import io.axual.ksml.data.schema.StructSchema;
import io.axual.ksml.data.type.StructType;
import io.axual.ksml.definition.DefinitionConstants;
import io.axual.ksml.definition.FunctionDefinition;
import io.axual.ksml.definition.ParameterDefinition;
import io.axual.ksml.definition.ProducerDefinition;
import io.axual.ksml.definition.PythonSource;
import io.axual.ksml.execution.ErrorHandler;
import io.axual.ksml.execution.ExecutionContext;
import io.axual.ksml.metric.MetricTags;
import io.axual.ksml.type.UserType;
import io.axual.ksml.user.UserFunction;
import io.axual.ksml.user.UserGenerator;
import io.axual.ksml.user.UserStreamPartitioner;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit tests for the message-shaping logic of {@link ExecutableProducer} ({@code extractMessages} and
 * {@code shapeMessage}), which is the pure, Python-free part of the producer. The end-to-end producing
 * path (generator execution, serialization, Kafka send) is covered by {@code KafkaProducerRunnerTest}
 * on GraalVM.
 */
class ExecutableProducerTest {

    private static final UserType STRING_TYPE = new UserType(DataString.DATATYPE);
    private static final String TOPIC = "output-topic";
    private static final StructSchema ORDER_SCHEMA = new StructSchema("io.axual.test", "Order", null,
            List.of(new StructSchema.Field("amount", DataSchema.INTEGER_SCHEMA)));
    private static final UserType ORDER_TYPE_JSON_SCHEMA = new UserType(JsonSchemaNotation.NOTATION_NAME, new StructType(ORDER_SCHEMA));

    private Notation previousJsonSchema;
    private Notation previousAvro;

    @BeforeEach
    void registerNotations() {
        previousJsonSchema = ExecutionContext.INSTANCE.notationLibrary().getIfExists(JsonSchemaNotation.NOTATION_NAME);
        previousAvro = ExecutionContext.INSTANCE.notationLibrary().getIfExists(AvroNotation.NOTATION_NAME);

        // DataObjectConverter.convert resolves notations from the ExecutionContext, so the default
        // notation must be registered for the type conversions inside shapeMessage to work.
        final var jsonNotation = new JsonNotation();
        ExecutionContext.INSTANCE.notationLibrary().register(JsonNotation.NOTATION_NAME, jsonNotation);
        final var binaryNotation = new BinaryNotation(jsonNotation::serde);
        ExecutionContext.INSTANCE.notationLibrary().register(UserType.DEFAULT_NOTATION, binaryNotation);
    }

    @AfterEach
    void restoreVendorNotations() {
        restore(JsonSchemaNotation.NOTATION_NAME, previousJsonSchema);
        restore(AvroNotation.NOTATION_NAME, previousAvro);
    }

    private static void restore(String name, Notation previous) {
        if (previous != null) {
            ExecutionContext.INSTANCE.notationLibrary().register(name, previous);
        } else {
            ExecutionContext.INSTANCE.notationLibrary().unregister(name);
        }
    }

    private static ProducerStrategy acceptingStrategy() {
        final var strategy = mock(ProducerStrategy.class);
        when(strategy.validateMessage(any(), any())).thenReturn(true);
        return strategy;
    }

    @Test
    @DisplayName("A valid (key, value) tuple is shaped into a single message")
    void shapesSingleTuple() {
        final var tuple = new DataTuple(new DataString("key-1"), new DataString("value-1"));

        final var messages = ExecutableProducer.extractMessages(tuple, STRING_TYPE, STRING_TYPE, acceptingStrategy());

        assertThat(messages).hasSize(1);
        assertThat(messages.get(0).left()).isEqualTo(new DataString("key-1"));
        assertThat(messages.get(0).right()).isEqualTo(new DataString("value-1"));
    }

    @Test
    @DisplayName("A list of tuples yields one message per valid element and skips invalid ones")
    void shapesListSkippingInvalidElements() {
        final var list = new DataList(); // DataType.UNKNOWN accepts mixed element types
        list.add(new DataTuple(new DataString("k1"), new DataString("v1")));
        list.add(new DataString("not-a-tuple"));                              // skipped
        list.add(new DataTuple(new DataString("k2"), new DataString("v2")));

        final var messages = ExecutableProducer.extractMessages(list, STRING_TYPE, STRING_TYPE, acceptingStrategy());

        assertThat(messages).hasSize(2);
    }

    @Test
    @DisplayName("A tuple that does not have exactly two elements produces no message")
    void ignoresTupleWithWrongArity() {
        final var tuple = new DataTuple(new DataString("only-one"));

        final var messages = ExecutableProducer.extractMessages(tuple, STRING_TYPE, STRING_TYPE, acceptingStrategy());

        assertThat(messages).isEmpty();
    }

    @Test
    @DisplayName("A generated object that is neither a tuple nor a list yields no messages")
    void ignoresUnsupportedGeneratedType() {
        final var messages = ExecutableProducer.extractMessages(new DataString("scalar"), STRING_TYPE, STRING_TYPE, acceptingStrategy());

        assertThat(messages).isEmpty();
    }

    @Test
    @DisplayName("A list element that is a tuple with the wrong arity is skipped")
    void skipsListElementWithWrongArity() {
        final var list = new DataList();
        list.add(new DataTuple(new DataString("k1"), new DataString("v1"))); // valid
        list.add(new DataTuple(new DataString("only-one")));                 // wrong arity, skipped

        final var messages = ExecutableProducer.extractMessages(list, STRING_TYPE, STRING_TYPE, acceptingStrategy());

        assertThat(messages).hasSize(1);
    }

    @Test
    @DisplayName("A message rejected by the producer strategy is not collected")
    void rejectedMessageIsNotCollected() {
        final var rejectingStrategy = mock(ProducerStrategy.class);
        when(rejectingStrategy.validateMessage(any(), any())).thenReturn(false);
        final var tuple = new DataTuple(new DataString("k"), new DataString("v"));

        // extractMessages -> addShapedMessage -> shapeMessage returns null for a rejected tuple, so
        // nothing is added to the result. This drives both the shapeMessage rejection path and the
        // null-guard in addShapedMessage.
        assertThat(ExecutableProducer.extractMessages(tuple, STRING_TYPE, STRING_TYPE, rejectingStrategy)).isEmpty();
    }

    @Test
    @DisplayName("A validated tuple is converted to the configured key/value types")
    void shapeMessageConvertsToTargetTypes() {
        final var tuple = new DataTuple(new DataString("k"), new DataString("v"));

        final var shaped = ExecutableProducer.shapeMessage(tuple, STRING_TYPE, STRING_TYPE, acceptingStrategy());

        assertThat(shaped).isNotNull();
        assertThat(shaped.left()).isEqualTo(new DataString("k"));
        assertThat(shaped.right()).isEqualTo(new DataString("v"));
    }

    @Test
    @DisplayName("A None key or value stays null, so it is written as a tombstone")
    void shapeMessageKeepsNoneNull() {
        final var tuple = new DataTuple(DataNull.INSTANCE, DataNull.INSTANCE);

        final var shaped = ExecutableProducer.shapeMessage(tuple, STRING_TYPE, ORDER_TYPE_JSON_SCHEMA, acceptingStrategy());

        assertThat(shaped).isNotNull();
        assertThat(shaped.left()).isNull();
        assertThat(shaped.right()).isNull();
    }

    static Stream<UserType> structTypes() {
        return Stream.of(
                new UserType(JsonNotation.NOTATION_NAME, new StructType()),
                new UserType(AvroNotation.NOTATION_NAME, new StructType(ORDER_SCHEMA)),
                ORDER_TYPE_JSON_SCHEMA);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("structTypes")
    @DisplayName("The producer serializer writes a typed null as a tombstone, for every notation")
    void typedNullValueIsTombstone(UserType valueType) {
        registerVendorNotations();
        final var serializer = ExecutableProducer.serializerFor(valueType, false, Map.of());

        assertThat(serializer.serialize(TOPIC, new RecordHeaders(), new DataStruct(null, true))).isNull();
    }

    @Test
    @DisplayName("A None key is written as a null key")
    void noneKeyIsNullKey() {
        registerVendorNotations();
        final var serializer = ExecutableProducer.serializerFor(ORDER_TYPE_JSON_SCHEMA, true, Map.of());

        assertThat(serializer.serialize(TOPIC, new RecordHeaders(), null)).isNull();
    }

    @Test
    @DisplayName("The producer checks the write against the topic name on the cluster")
    @SuppressWarnings("unchecked")
    void checksTheWriteWithTheResolvedTopicName() {
        final var notation = mock(Notation.class);
        final Serde<Object> serde = mock(Serde.class);
        when(notation.serde(any(), anyBoolean())).thenReturn(serde);
        ExecutionContext.INSTANCE.notationLibrary().register("recording", notation);
        try {
            final var type = new UserType("recording", new StructType(ORDER_SCHEMA));
            ExecutableProducer.serializerFor(type, false, Map.of("axual.topic.pattern", "{tenant}-{topic}", "tenant", "tenant"), "orders");

            verify(notation).checkWrite(type.dataType(), false, "tenant-orders");
        } finally {
            ExecutionContext.INSTANCE.notationLibrary().unregister("recording");
        }
    }

    private static void registerVendorNotations() {
        final var context = new NotationContext(Map.of("schema.registry.url", "mock://executable-producer-test", "auto.register.schemas", "true"));
        ExecutionContext.INSTANCE.notationLibrary().register(JsonSchemaNotation.NOTATION_NAME,
                new ConfluentJsonSchemaNotationProvider().createNotation(context));
        ExecutionContext.INSTANCE.notationLibrary().register(AvroNotation.NOTATION_NAME,
                new ConfluentAvroNotationProvider().createNotation(context));
    }

    // ---- instance-level produce tests (stubbed generator, no Python/GraalVM) -------------------

    /** A function definition ns.name without code, for functions whose call is overridden. */
    private static FunctionDefinition definition(String name, ParameterDefinition[] params, UserType resultType) {
        return FunctionDefinition.as("generic", "ns", name, params, PythonSource.of(null, null, (String) null), resultType, null, List.of());
    }

    /** A generator UserFunction whose {@code call} returns a fixed value, avoiding the Python runtime. */
    private static UserFunction generatorReturning(DataObject result) {
        // A generator must declare the tuple/list-of-tuples result type expected by UserGenerator.
        final var generatorResultType = new UserType(UserGenerator.EXPECTED_RESULT_TYPE);
        return new UserFunction(definition("gen", new ParameterDefinition[0], generatorResultType)) {
            @Override
            public DataObject call(Map<String, Object> injections, DataObject... parameters) {
                return result;
            }
        };
    }

    /** A valid (key, value) tuple used by the produce-path tests. */
    private static DataTuple sampleTuple() {
        return new DataTuple(new DataString("key"), new DataString("value"));
    }

    /** A "produce once" strategy (no interval/count/until), so no Python predicates are needed. */
    private static ProducerStrategy onceStrategy(MetricTags tags) {
        final var definition = new ProducerDefinition(null, null, null, null, null, null, null);
        return new ProducerStrategy(null, "gen", tags, definition);
    }

    private static Serializer<Object> passthroughSerializer() {
        return (topic, data) -> new byte[]{1, 2, 3};
    }

    private static ExecutableProducer executableProducerFor(DataObject generated) {
        return executableProducerFor(generated, null);
    }

    private static ExecutableProducer executableProducerFor(DataObject generated, UserFunction partitioner) {
        final var tags = new MetricTags();
        final var target = new ExecutableProducer.ProducerTarget(
                TOPIC, STRING_TYPE, STRING_TYPE, passthroughSerializer(), passthroughSerializer());
        return new ExecutableProducer(
                generatorReturning(generated),
                onceStrategy(tags),
                tags,
                partitioner,
                target);
    }

    /**
     * A partitioner UserFunction that returns a fixed value, avoiding the Python runtime. The value is
     * interpreted by {@link UserStreamPartitioner}: a {@link DataInteger} selects a single partition, a
     * {@link DataList} of integers selects several, anything else selects none.
     */
    private static UserFunction partitionerReturning(DataObject result) {
        final var resultType = new UserType(UserStreamPartitioner.EXPECTED_RESULT_TYPE);
        final var params = new ParameterDefinition[]{
                new ParameterDefinition("topic", DataString.DATATYPE),
                new ParameterDefinition("key", DataString.DATATYPE),
                new ParameterDefinition("value", DataString.DATATYPE),
                new ParameterDefinition("numPartitions", DataInteger.DATATYPE)
        };
        return new UserFunction(definition("partitioner", params, resultType)) {
            @Override
            public DataObject call(Map<String, Object> injections, DataObject... parameters) {
                return result;
            }
        };
    }

    @Test
    @DisplayName("produceMessages sends one record to the single partition chosen by the partitioner")
    void produceMessagesSendsToPartitionerSelectedPartition() {
        final var producer = executableProducerFor(
                sampleTuple(),
                partitionerReturning(new DataInteger(3)));
        final var mockProducer = new MockProducer<>(true, null, new ByteArraySerializer(), new ByteArraySerializer());

        producer.produceMessages(mockProducer);

        assertThat(mockProducer.history()).hasSize(1);
        assertThat(mockProducer.history().get(0).partition()).isEqualTo(3);
    }

    @Test
    @DisplayName("produceMessages sends one record per partition for a multi-partition partitioner")
    void produceMessagesSendsToEveryPartition() {
        final var partitions = new DataList(DataInteger.DATATYPE);
        partitions.add(new DataInteger(0));
        partitions.add(new DataInteger(2));
        final var producer = executableProducerFor(
                sampleTuple(),
                partitionerReturning(partitions));
        final var mockProducer = new MockProducer<>(true, null, new ByteArraySerializer(), new ByteArraySerializer());

        producer.produceMessages(mockProducer);

        assertThat(mockProducer.history())
                .hasSize(2)
                .extracting(ProducerRecord::partition)
                .containsExactlyInAnyOrder(0, 2);
    }

    @Test
    @DisplayName("produceMessages passes the record headers to a partitioner that declares them")
    void produceMessagesPassesHeadersToPartitioner() {
        final var seenHeaders = new AtomicReference<DataObject>();
        final var params = new ParameterDefinition[]{
                new ParameterDefinition("topic", DataString.DATATYPE),
                new ParameterDefinition("key", DataString.DATATYPE),
                new ParameterDefinition("value", DataString.DATATYPE),
                new ParameterDefinition(DefinitionConstants.PARAM_HEADERS, DefinitionConstants.HEADERS_TYPE),
                new ParameterDefinition("numPartitions", DataInteger.DATATYPE)
        };
        final var partitioner = new UserFunction(definition("partitioner", params, new UserType(UserStreamPartitioner.EXPECTED_RESULT_TYPE))) {
            @Override
            public DataObject call(Map<String, Object> injections, DataObject... parameters) {
                seenHeaders.set(parameters[3]);
                return new DataInteger(1);
            }
        };
        // Like a schema registry serializer that writes the schema id into a header
        final Serializer<Object> headerWritingSerializer = new Serializer<>() {
            @Override
            public byte[] serialize(String topic, Object data) {
                return new byte[]{1, 2, 3};
            }

            @Override
            public byte[] serialize(String topic, Headers headers, Object data) {
                headers.add("schemaId", "42".getBytes(StandardCharsets.UTF_8));
                return serialize(topic, data);
            }
        };
        final var tags = new MetricTags();
        final var target = new ExecutableProducer.ProducerTarget(
                TOPIC, STRING_TYPE, STRING_TYPE, passthroughSerializer(), headerWritingSerializer);
        final var producer = new ExecutableProducer(generatorReturning(sampleTuple()), onceStrategy(tags), tags, partitioner, target);
        final var mockProducer = new MockProducer<>(true, null, new ByteArraySerializer(), new ByteArraySerializer());

        producer.produceMessages(mockProducer);

        assertThat(mockProducer.history()).hasSize(1);
        final var headers = (DataList) seenHeaders.get();
        assertThat(headers.size()).isEqualTo(1);
        assertThat(((DataStruct) headers.get(0)).get("key")).isEqualTo(new DataString("schemaId"));
        assertThat(((DataStruct) headers.get(0)).get("value")).isEqualTo(new DataString("42"));
    }

    @Test
    @DisplayName("produceMessages sends nothing when the partitioner selects no partition")
    void produceMessagesSendsNothingWhenNoPartitionSelected() {
        final var producer = executableProducerFor(
                sampleTuple(),
                partitionerReturning(new DataString("not-a-partition")));
        final var mockProducer = new MockProducer<>(true, null, new ByteArraySerializer(), new ByteArraySerializer());

        producer.produceMessages(mockProducer);

        assertThat(mockProducer.history()).isEmpty();
    }

    @Test
    @DisplayName("produceMessages wraps a failed send in an ExecutionException")
    void produceMessagesWrapsSendFailure() {
        final var executableProducer = executableProducerFor(new DataTuple(new DataString("k"), new DataString("v")));
        final Producer<byte[], byte[]> producer = mock();
        when(producer.send(any())).thenReturn(CompletableFuture.failedFuture(new RuntimeException("send failed")));

        assertThatThrownBy(() -> executableProducer.produceMessages(producer))
                .isInstanceOf(io.axual.ksml.exception.ExecutionException.class)
                .hasMessageContaining("Could not produce to topic");
    }

    @Test
    @DisplayName("produceMessages does not count a message whose metadata has no offset")
    void produceMessagesDoesNotCountMessageWithoutOffset() {
        final var tags = new MetricTags();
        final var strategy = onceStrategy(tags);
        final var target = new ExecutableProducer.ProducerTarget(
                TOPIC, STRING_TYPE, STRING_TYPE, passthroughSerializer(), passthroughSerializer());
        final var executableProducer = new ExecutableProducer(
                generatorReturning(new DataTuple(new DataString("k"), new DataString("v"))),
                strategy, tags, null, target);

        final Producer<byte[], byte[]> producer = mock();
        final var metadata = mock(RecordMetadata.class);
        when(metadata.hasOffset()).thenReturn(false);
        when(producer.send(any())).thenReturn(CompletableFuture.completedFuture(metadata));

        executableProducer.produceMessages(producer);

        // The metadata has no offset, so the message is logged as an error and not counted as produced.
        assertThat(strategy.messagesProduced()).isZero();
    }

    @Test
    @DisplayName("produceMessages does not count a message whose metadata is null")
    void produceMessagesDoesNotCountNullMetadata() {
        final var tags = new MetricTags();
        final var strategy = onceStrategy(tags);
        final var target = new ExecutableProducer.ProducerTarget(
                TOPIC, STRING_TYPE, STRING_TYPE, passthroughSerializer(), passthroughSerializer());
        final var executableProducer = new ExecutableProducer(
                generatorReturning(new DataTuple(new DataString("k"), new DataString("v"))),
                strategy, tags, null, target);

        final Producer<byte[], byte[]> producer = mock();
        when(producer.send(any())).thenReturn(CompletableFuture.completedFuture(null));

        executableProducer.produceMessages(producer);

        // Null metadata is treated as an error (logged), not counted, and must not throw.
        assertThat(strategy.messagesProduced()).isZero();
    }

    @Test
    @DisplayName("produceMessages generates, serializes and sends one record for a single-shot producer")
    void produceMessagesSendsRecord() {
        final var producer = executableProducerFor(sampleTuple());
        final var mockProducer = new MockProducer<>(true, null, new ByteArraySerializer(), new ByteArraySerializer());

        producer.produceMessages(mockProducer);

        assertThat(mockProducer.history()).hasSize(1);
        assertThat(mockProducer.history().get(0).topic()).isEqualTo(TOPIC);
        // A single-shot producer should not ask to be rescheduled.
        assertThat(producer.shouldReschedule()).isFalse();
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
        final var tags = new MetricTags();
        final var target = new ExecutableProducer.ProducerTarget(
                TOPIC, STRING_TYPE, STRING_TYPE, passthroughSerializer(), failingSerializer);
        // count: 3 and batchSize: 3, so one call handles all three messages
        final var strategy = new ProducerStrategy(null, "gen", tags, new ProducerDefinition(null, null, null, null, 3L, 3L, null));
        return new ExecutableProducer(generatorReturning(messages), strategy, tags, null, target);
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
        final var tags = new MetricTags();
        final var target = new ExecutableProducer.ProducerTarget(TOPIC, STRING_TYPE, STRING_TYPE, passthroughSerializer(), alwaysFailing);
        final var strategy = new ProducerStrategy(null, "gen", tags, new ProducerDefinition(null, null, null, null, 3L, 1L, null));
        final var producer = new ExecutableProducer(generatorReturning(sampleTuple()), strategy, tags, null, target);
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
        try {
            final var producer = producerWithUnserializableMessage();
            final var mockProducer = new MockProducer<>(true, null, new ByteArraySerializer(), new ByteArraySerializer());

            assertThatThrownBy(() -> producer.produceMessages(mockProducer))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("value does not match the schema");
            assertThat(mockProducer.history()).isEmpty();
        } finally {
            setProduceHandler(ErrorHandler.HandlerType.CONTINUE_ON_FAIL);
        }
    }

    /** A producer whose generator returns Protobuf orders with amount 1, "abc" and 2; the real write check runs in the serializer. */
    private static ExecutableProducer producerWithWrongProtobufField() {
        final var descriptor = ProtoFileParser.parse(Map.of("order.proto", """
                syntax = "proto3";
                package shop;
                message Order { int32 amount = 1; }
                """), "order.proto").findMessageTypeByName("Order");
        final var valueType = new UserType(ProtobufNotation.NOTATION_NAME, new StructType(new ProtobufDescriptorSchemaMapper().toDataSchema(descriptor)));
        final var messages = new DataList();
        messages.add(new DataTuple(new DataString("k1"), order(new DataInteger(1))));
        messages.add(new DataTuple(new DataString("k2"), order(new DataString("abc"))));
        messages.add(new DataTuple(new DataString("k3"), order(new DataInteger(2))));
        final Serializer<Object> protobufSerializer = (topic, data) -> new ProtobufMessageMapper().toMessage((DataObject) data, descriptor).toByteArray();
        final var tags = new MetricTags();
        final var target = new ExecutableProducer.ProducerTarget(TOPIC, STRING_TYPE, valueType, passthroughSerializer(), protobufSerializer);
        final var strategy = new ProducerStrategy(null, "gen", tags, new ProducerDefinition(null, null, null, null, 3L, 3L, null));
        return new ExecutableProducer(generatorReturning(messages), strategy, tags, null, target);
    }

    private static DataStruct order(DataObject amount) {
        final var result = new DataStruct();
        result.put("amount", amount);
        return result;
    }

    @Test
    @DisplayName("produceMessages skips a Protobuf message with a wrong field value when the produce handler is continueOnFail")
    void produceMessagesSkipsWrongProtobufFieldOnContinue() {
        setProduceHandler(ErrorHandler.HandlerType.CONTINUE_ON_FAIL);
        final var producer = producerWithWrongProtobufField();
        final var mockProducer = new MockProducer<>(true, null, new ByteArraySerializer(), new ByteArraySerializer());

        producer.produceMessages(mockProducer);

        // Only the orders with amount 1 and amount 2 are sent
        assertThat(mockProducer.history()).extracting(ProducerRecord::value)
                .containsExactly(new byte[]{8, 1}, new byte[]{8, 2});
        assertThat(producer.shouldReschedule()).isFalse();
    }

    @Test
    @DisplayName("produceMessages names the Protobuf field, not the value, when the produce handler is stopOnFail")
    void produceMessagesThrowsForWrongProtobufFieldOnStop() {
        setProduceHandler(ErrorHandler.HandlerType.STOP_ON_FAIL);
        try {
            final var producer = producerWithWrongProtobufField();
            final var mockProducer = new MockProducer<>(true, null, new ByteArraySerializer(), new ByteArraySerializer());

            assertThatThrownBy(() -> producer.produceMessages(mockProducer))
                    .isInstanceOf(ProtobufWriteException.class)
                    .hasMessageContaining("Protobuf message shop.Order, field 'amount'")
                    .message().doesNotContain("abc");
            assertThat(mockProducer.history()).isEmpty();
        } finally {
            setProduceHandler(ErrorHandler.HandlerType.CONTINUE_ON_FAIL);
        }
    }

    @Test
    @DisplayName("produceMessages sends nothing when the generator never yields a valid message")
    void produceMessagesSkipsWhenNoValidMessage() {
        // A scalar (non-tuple) generated value is never a valid message, so after the retries nothing is sent.
        final var producer = executableProducerFor(new DataString("not-a-tuple"));
        final var mockProducer = new MockProducer<>(true, null, new ByteArraySerializer(), new ByteArraySerializer());

        producer.produceMessages(mockProducer);

        assertThat(mockProducer.history()).isEmpty();
    }
}
