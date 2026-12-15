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

import io.axual.ksml.data.compare.Assignable;
import io.axual.ksml.data.exception.BaseException;
import io.axual.ksml.data.exception.DataException;
import io.axual.ksml.data.mapper.DataObjectFlattener;
import io.axual.ksml.data.object.DataBytes;
import io.axual.ksml.data.object.DataInteger;
import io.axual.ksml.data.object.DataObject;
import io.axual.ksml.data.object.DataString;
import io.axual.ksml.data.type.DataType;
import io.axual.ksml.data.type.TupleType;
import io.axual.ksml.data.type.WindowedType;
import io.axual.ksml.definition.FunctionDefinition;
import io.axual.ksml.definition.KeyValueStateStoreDefinition;
import io.axual.ksml.definition.ParameterDefinition;
import io.axual.ksml.definition.SessionStateStoreDefinition;
import io.axual.ksml.definition.StateStoreDefinition;
import io.axual.ksml.definition.StreamDefinition;
import io.axual.ksml.definition.TableDefinition;
import io.axual.ksml.definition.TopologyResource;
import io.axual.ksml.definition.WindowStateStoreDefinition;
import io.axual.ksml.dsl.KSMLDSL;
import io.axual.ksml.exception.ExecutionException;
import io.axual.ksml.exception.TopologyException;
import io.axual.ksml.execution.ExecutionContext;
import io.axual.ksml.generator.StreamDataType;
import io.axual.ksml.generator.TopologyBuildContext;
import io.axual.ksml.generator.TopologyResources;
import io.axual.ksml.metric.MetricTags;
import io.axual.ksml.operation.processor.RemoveSchemaIdHeadersProcessor;
import io.axual.ksml.store.StoreUtil;
import io.axual.ksml.stream.KStreamWrapper;
import io.axual.ksml.stream.KTableWrapper;
import io.axual.ksml.stream.StreamWrapper;
import io.axual.ksml.type.UserType;
import io.axual.ksml.user.UserFunction;
import io.axual.ksml.user.UserStreamPartitioner;
import io.axual.ksml.user.UserValueJoiner;
import io.axual.ksml.util.KafkaNames;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.JoinWindows;
import org.apache.kafka.streams.kstream.Joined;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KeyValueMapper;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.kstream.Printed;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.Repartitioned;
import org.apache.kafka.streams.kstream.StreamJoined;
import org.apache.kafka.streams.kstream.TableJoined;
import org.apache.kafka.streams.kstream.ValueJoiner;
import org.apache.kafka.streams.kstream.ValueJoinerWithKey;
import org.apache.kafka.streams.kstream.ValueJoinerWithStreamAndMappedKey;
import org.apache.kafka.streams.processor.StreamPartitioner;
import org.apache.kafka.streams.processor.api.FixedKeyProcessorSupplier;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.SessionStore;
import org.apache.kafka.streams.state.WindowStore;

import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;

import static io.axual.ksml.definition.DefinitionConstants.HEADERS_TYPE;

@Slf4j
public abstract class BaseOperation implements StreamOperation {
    private static final String ERROR_IN_TOPOLOGY = "Error in topology";
    private static final String PARTITIONER_NAME = "Partitioner";
    private static final int MAX_NAME_LENGTH = 249;
    private static final String REMOVE_SCHEMA_ID_HEADERS_SUFFIX = "-remove-schema-id-headers";
    private static final String KEY_CHANGE_SUFFIX = "-key";

    private static final DataObjectFlattener DATA_OBJECT_FLATTENER = new DataObjectFlattener();
    protected final String name;
    // The name as written in the definition, or null when it was generated
    private final String definedName;
    protected final MetricTags tags;

    protected BaseOperation(OperationConfig config) {
        // The name is also the name of the processor, and of the stores and internal topics that are named after it
        final var error = KafkaNames.validationError(config.name());
        if (error != null) {
            throw new TopologyException("Operation name \"" + config.name() + "\" is not valid: " + error + (error.endsWith(".") ? "" : ".") + " Change the pipeline name, or set a valid name: on the step");
        }
        name = config.name();
        definedName = config.definedName();
        tags = config.tags().append("operation-name", name);
    }

    /** The name as written in the definition, or null when the definition gives none. */
    public String definedName() {
        return definedName;
    }

    /** The name for error messages: the name as written in the definition, or else the generated name. */
    public String stepName() {
        return definedName != null ? definedName : name;
    }

    @Override
    public String toString() {
        var operation = getClass().getSimpleName();
        if (operation.toLowerCase().endsWith("operation")) {
            operation = operation.substring(0, operation.length() - 9);
        }
        return (name == null ? "Unnamed" : name) + " operation " + operation;
    }

    protected DataObject flattenValue(Object value) {
        return DATA_OBJECT_FLATTENER.toDataObject(value);
    }

    protected void checkNotNull(Object object, String description) {
        if (object == null) {
            throw new TopologyException(ERROR_IN_TOPOLOGY + ": " + description + " not defined");
        }
    }

    protected interface TypeCompatibilityChecker {
        Assignable isAssignableFrom(DataType type);
    }

    protected record TypeComparator(DataType type, TypeCompatibilityChecker checker, String faultDescription) {
    }

    protected TopologyException topologyError(String message) {
        return new TopologyException(ERROR_IN_TOPOLOGY + ": " + message);
    }

    // The stream saved with "as: name" by an earlier pipeline, or null
    protected StreamWrapper findSavedStream(TopologyBuildContext context, String name) {
        return context.hasStreamWrapper(name) ? context.getStreamWrapper(name, null) : null;
    }

    protected <W extends StreamWrapper> W requireSavedStream(StreamWrapper wrapper, Class<W> expectedClass, String label, String expectedKind, String notFoundHint) {
        if (expectedClass.isInstance(wrapper)) return expectedClass.cast(wrapper);
        if (wrapper == null) throw topologyError(label + " not found. " + notFoundHint);
        throw topologyError(label + " must be " + expectedKind + ", but found " + wrapper);
    }

    // A defined stream (by topic) or an "as" name
    protected KStreamWrapper lookupStream(TopologyBuildContext context, TopologyResource<StreamDefinition> target, String label) {
        if (target.definition() != null) return context.getStreamWrapper(target.definition());
        return lookupSavedTarget(context, target.name(), KStreamWrapper.class, label, "a stream", KSMLDSL.STREAMS);
    }

    // A defined table (by topic) or an "as" name
    protected KTableWrapper lookupTable(TopologyBuildContext context, TopologyResource<TableDefinition> target, String label) {
        if (target.definition() != null) return context.getStreamWrapper(target.definition());
        return lookupSavedTarget(context, target.name(), KTableWrapper.class, label, "a table", KSMLDSL.TABLES);
    }

    private <W extends StreamWrapper> W lookupSavedTarget(TopologyBuildContext context, String name, Class<W> expectedClass, String label, String expectedKind, String section) {
        return requireSavedStream(findSavedStream(context, name), expectedClass, label + " \"" + name + "\"", expectedKind,
                "Define it under \"" + section + "\", or save " + expectedKind + " with \"as: " + name + "\" " + TopologyResources.SAVED_EARLIER);
    }

    private UserType[] arrayFrom(UserType element, UserType[] elements) {
        final var result = new UserType[elements.length + 1];
        result[0] = element;
        System.arraycopy(elements, 0, result, 1, elements.length);
        return result;
    }

    /**
     * The definitions of the given state stores, looked up now, so that the processors do not keep the whole build
     * context in memory while the application runs.
     */
    protected static Function<String, StateStoreDefinition> storeDefinitions(TopologyBuildContext context, String[] storeNames) {
        final var definitions = new HashMap<String, StateStoreDefinition>();
        for (final var storeName : storeNames) {
            final var definition = context.stateStore(storeName);
            if (definition != null) definitions.put(storeName, definition);
        }
        return definitions::get;
    }

    private UserType[] toUserTypes(StreamDataType[] streamDataTypes) {
        return Arrays.stream(streamDataTypes).map(StreamDataType::userType).toArray(UserType[]::new);
    }

    // Returns the first specific function result type in the sequence of functions, starting from the left. When
    // reaching the end of the list of functions, UNKNOWN is returned.
    protected UserType firstSpecificType(FunctionDefinition func1, FunctionDefinition func2, FunctionDefinition func3) {
        return firstSpecificType(func1, func2, func3, UserType.UNKNOWN);
    }

    // Returns the first specific function result type in the sequence of functions, starting from the left. When
    // reaching the end of the list of functions, sequence is continued with the list of stream data types.
    protected UserType firstSpecificType(FunctionDefinition func1, FunctionDefinition func2, FunctionDefinition func3, StreamDataType... streamDataTypes) {
        return firstSpecificType(func1, func2, func3, toUserTypes(streamDataTypes));
    }

    // Returns the first specific function result type in the sequence of functions, starting from the left. When
    // reaching the end of the list of functions, UNKNOWN is returned.
    protected UserType firstSpecificType(FunctionDefinition func1, FunctionDefinition func2) {
        return firstSpecificType(func1, func2, UserType.UNKNOWN);
    }

    // Returns the first specific function result type in the sequence of functions, starting from the left. When
    // reaching the end of the list of functions, sequence is continued with the list of user types.
    protected UserType firstSpecificType(FunctionDefinition func1, FunctionDefinition func2, FunctionDefinition func3, UserType... userTypes) {
        return firstSpecificType(func1, func2, arrayFrom(func3.resultType(), userTypes));
    }

    // Returns the first specific function result type in the sequence of functions, starting from the left. When
    // reaching the end of the list of functions, sequence is continued with the list of stream data types.
    protected UserType firstSpecificType(FunctionDefinition func1, FunctionDefinition func2, StreamDataType... streamDataTypes) {
        return firstSpecificType(func1, func2, toUserTypes(streamDataTypes));
    }

    protected UserType firstSpecificType(FunctionDefinition func1, FunctionDefinition func2, UserType... userTypes) {
        return firstSpecificType(func1, arrayFrom(func2.resultType(), userTypes));
    }

    // Returns the first specific function result type in the sequence of functions, starting from the left. When
    // reaching the end of the list of functions, sequence is continued with the list of stream data types.
    protected UserType firstSpecificType(FunctionDefinition function, StreamDataType... streamDataTypes) {
        return firstSpecificType(function, toUserTypes(streamDataTypes));
    }

    protected UserType firstSpecificType(FunctionDefinition function, UserType... userTypes) {
        return firstSpecificType(arrayFrom(function.resultType(), userTypes));
    }

    // Returns the most specific type in the sequence by traversing the array and checking for DataType.UNKNOWNs. The
    // result is the first non-UNKNOWN, or otherwise the last entry in the array.
    protected UserType firstSpecificType(UserType... types) {
        for (int index = 0; index < types.length - 1; index++) {
            if (types[index] != null && types[index].dataType() != DataType.UNKNOWN) return types[index];
        }
        return types[types.length - 1];
    }

    protected TypeComparator equalTo(StreamDataType compareType) {
        return equalTo(compareType.userType());
    }

    protected TypeComparator equalTo(UserType compareType) {
        return equalTo(compareType.dataType());
    }

    protected TypeComparator equalTo(DataType compareType) {
        return new TypeComparator(
                compareType,
                myDataType -> {
                    final var assignable = compareType.isAssignableFrom(myDataType);
                    if (assignable.isNotAssignable()) return assignable;
                    return myDataType.isAssignableFrom(compareType);
                },
                "of type " + compareType);
    }

    protected TypeComparator assignableTo(StreamDataType compareType) {
        return assignableTo(compareType.userType());
    }

    protected TypeComparator assignableTo(UserType compareType) {
        return assignableTo(compareType.dataType());
    }

    protected TypeComparator assignableTo(DataType compareType) {
        return new TypeComparator(compareType, compareType::isAssignableFrom, "assignable to " + compareType);
    }

    protected TypeComparator superOf(StreamDataType compareType) {
        return superOf(compareType.userType());
    }

    protected TypeComparator superOf(UserType compareType) {
        return superOf(compareType.dataType());
    }

    protected TypeComparator superOf(DataType compareType) {
        return new TypeComparator(compareType,
                myDataType -> myDataType.isAssignableFrom(compareType),
                "(superclass of) type " + compareType);
    }

    protected TypeComparator subOf(StreamDataType compareType) {
        return subOf(compareType.userType());
    }

    protected TypeComparator subOf(UserType compareType) {
        return subOf(compareType.dataType());
    }

    protected TypeComparator subOf(DataType compareType) {
        return new TypeComparator(compareType, compareType::isAssignableFrom, "(subclass of) type " + compareType);
    }

    protected void checkType(String subject, StreamDataType type, TypeComparator comparator) {
        checkType(subject, type.userType(), comparator);
    }

    protected void checkType(String subject, UserType type, TypeComparator comparator) {
        checkType(subject, type.dataType(), comparator);
    }

    protected void checkType(String subject, DataType type, TypeComparator comparator) {
        final var assignable = comparator.checker.isAssignableFrom(type);
        if (assignable.isNotAssignable()) {
            // Use the full explanation chain, not just the top message. Without the causes, a nested
            // mismatch reads as "Reading is not assignable from Reading" with no way to tell why.
            throw topologyError(subject + " is expected to be " + comparator.faultDescription + ", but found " + type.name() + " (" + assignable + ")");
        }
    }

    protected UserStreamPartitioner userStreamPartitionerOf(TopologyBuildContext context, FunctionDefinition partitioner, StreamDataType k, StreamDataType v) {
        if (partitioner == null) return null;
        // Kafka 4.4 order: topic, key, value, headers, numPartitions. A generic function may still have no headers.
        final var function = UserStreamPartitioner.takesHeaders(partitioner.parameters())
                ? userFunctionOf(context, PARTITIONER_NAME, partitioner, UserStreamPartitioner.EXPECTED_RESULT_TYPE, equalTo(DataString.DATATYPE), superOf(k), superOf(v), equalTo(HEADERS_TYPE), equalTo(DataInteger.DATATYPE))
                : userFunctionOf(context, PARTITIONER_NAME, partitioner, UserStreamPartitioner.EXPECTED_RESULT_TYPE, equalTo(DataString.DATATYPE), superOf(k), superOf(v), equalTo(DataInteger.DATATYPE));
        return new UserStreamPartitioner(function, tags);
    }

    protected UserFunction userFunctionOf(TopologyBuildContext context, String functionType, FunctionDefinition function, StreamDataType expectedResultType, TypeComparator... parameters) {
        return userFunctionOf(context, functionType, function, expectedResultType.userType(), parameters);
    }

    protected UserFunction userFunctionOf(TopologyBuildContext context, String functionType, FunctionDefinition function, UserType expectedResultType, TypeComparator... parameters) {
        return userFunctionOf(context, functionType, function, expectedResultType.dataType(), parameters);
    }

    protected UserFunction userFunctionOf(TopologyBuildContext context, String functionType, FunctionDefinition function, DataType expectedResultType, TypeComparator... parameters) {
        // Check if the function is defined
        if (function == null) return null;

        // Check if the resultType of the function can be assigned to the expectedResult
        final var functionResultType = function.resultType() != null ? function.resultType() : new UserType(expectedResultType);
        checkType(functionType + " resultType", functionResultType, assignableTo(expectedResultType));

        // Check if the number of parameters is as expected
        int fixedParamCount = Arrays.stream(function.parameters()).map(p -> p.isOptional() ? 0 : 1).reduce(Integer::sum).orElse(0);
        if (fixedParamCount > parameters.length) {
            throw topologyError(functionType + " is expected to take at least " + fixedParamCount + " parameters");
        }
        if (function.parameters().length < parameters.length) {
            throw topologyError(functionType + " is expected to take at most " + function.parameters().length + " parameters");
        }

        // Check if all parameters are of expected type
        for (int index = 0; index < parameters.length; index++) {
            checkType(functionType + " parameter " + (index + 1) + " (\"" + function.parameters()[index].name() + "\")", function.parameters()[index].type(), superOf(parameters[index].type()));
        }

        // Here we replace the parameter types of the function with the (more specific) given types from the stream.
        // This allows user function wrappers to check incoming data types more strictly against expected types.
        final var newParams = new ParameterDefinition[function.parameters().length];
        // Replace the fixed parameters in the array
        for (int index = 0; index < parameters.length; index++) {
            final var param = function.parameters()[index];
            newParams[index] = new ParameterDefinition(param.name(), parameters[index].type(), param.isOptional(), param.defaultValue());
        }
        // Copy the remainder of the parameters into the new array
        System.arraycopy(function.parameters(), parameters.length, newParams, parameters.length, function.parameters().length - parameters.length);
        // Update the function with its new parameter types
        return context.createUserFunction(function.withResultType(functionResultType).withParameters(newParams));
    }

    protected void checkTuple(String faultDescription, UserType type, DataType... elements) {
        checkTuple(faultDescription, type.dataType(), elements);
    }

    protected void checkTuple(String faultDescription, DataType type, DataType... elements) {
        if (!(type instanceof TupleType tupleType)) {
            throw new TopologyException(ERROR_IN_TOPOLOGY + ": " + faultDescription + " is expected to be a tuple");
        }
        if (tupleType.subTypeCount() != elements.length) {
            throw new TopologyException(ERROR_IN_TOPOLOGY + ": " + faultDescription + " is expected to be a tuple with " + elements.length + " elements");
        }
        for (int index = 0; index < elements.length; index++) {
            if (elements[index].isAssignableFrom(tupleType.subType(index)).isNotAssignable()) {
                throw new TopologyException(ERROR_IN_TOPOLOGY + ": " + faultDescription + " tuple element " + index + " is expected to be (subclass) of type " + elements[index]);
            }
        }
    }

    protected StreamDataType streamDataTypeOf(DataType dataType, boolean isKey) {
        return streamDataTypeOf(new UserType(dataType), isKey);
    }

    protected StreamDataType streamDataTypeOf(String notationName, DataType dataType, boolean isKey) {
        return streamDataTypeOf(new UserType(notationName, dataType), isKey);
    }

    protected StreamDataType streamDataTypeOf(UserType userType, boolean isKey) {
        return new StreamDataType(userType, isKey);
    }

    protected StreamDataType windowed(StreamDataType keyType) {
        return streamDataTypeOf(windowed(keyType.userType()), true);
    }

    protected UserType windowed(UserType keyType) {
        var windowedType = new WindowedType(keyType.dataType());
        return new UserType(keyType.notation(), windowedType);
    }

    protected Named namedOf() {
        return name != null ? Named.as(name) : null;
    }

    /**
     * Marks a key change made in a {@code process} step, which a key operation uses when its function uses state
     * stores. Kafka Streams doesn't see a key change in {@code process} (KAFKA-19668), so with optimization 'all' it
     * would put the repartition topic before the step, partitioned by an older key, or fail to build the topology. The
     * marker is a {@code selectKey} that keeps the key, so the repartition topic comes after the step. Without that
     * optimization each repartition topic comes after its own key change already, so there is no marker.
     */
    protected KStream<Object, Object> markKeyChange(KStream<Object, Object> stream, TopologyBuildContext context) {
        if (!context.mergesRepartitionTopics()) return stream;
        // The parser names every operation
        return stream.selectKey((key, value) -> key, Named.as(keyChangeStepName(name)));
    }

    protected Grouped<Object, Object> groupedOf(StreamDataType k, StreamDataType v, KeyValueStateStoreDefinition store) {
        var grouped = Grouped.with(k.serde(), v.serde());
        if (name != null) grouped = grouped.withName(name);
        if (store != null) grouped = grouped.withName(store.name());
        return grouped;
    }

    protected Produced<Object, Object> producedOf(StreamDataType k, StreamDataType v, StreamPartitioner<Object, Object> partitioner) {
        return producedOf(k, v, partitioner, null);
    }

    /**
     * @param k           the key type that is written
     * @param v           the value type that is written
     * @param partitioner the partitioner, or null
     * @param topic       the name of the topic as in the definition, or null when a topic name extractor picks it
     * @return the produced of the write
     */
    protected Produced<Object, Object> producedOf(StreamDataType k, StreamDataType v, StreamPartitioner<Object, Object> partitioner, String topic) {
        final var resolvedTopic = topic != null ? ExecutionContext.INSTANCE.resolveTopicName(topic) : null;
        checkWrite(k, resolvedTopic);
        checkWrite(v, resolvedTopic);
        var produced = Produced.with(k.serde(), v.serde());
        if (partitioner != null) produced = produced.withStreamPartitioner(partitioner);
        if (name != null) produced = produced.withName(name);
        return produced;
    }

    /**
     * Adds a step that removes the schema id headers that Kafka Streams copied from the input record, before a write
     * to an output topic, a repartition topic or a store.
     *
     * @param stream    the stream that is written
     * @param keyType   the type of the key that is written
     * @param valueType the type of the value that is written
     * @return the stream without the copied schema id headers
     */
    protected KStream<Object, Object> withoutSchemaIdHeaders(KStream<Object, Object> stream, StreamDataType keyType, StreamDataType valueType) {
        return withoutSchemaIdHeaders(stream, keyType, valueType, name);
    }

    /**
     * Same as {@link #withoutSchemaIdHeaders(KStream, StreamDataType, StreamDataType)}, for a step that changes the
     * key, before the key change. With optimization 'all', Kafka Streams moves the steps between a key change and its
     * repartition topic behind the topic, also the step that removes the headers before a {@code groupByKey} or a
     * join. It does not move a step before the key change. Without that optimization there is no step.
     *
     * @param stream    the stream before the key change
     * @param keyType   the type of the new key
     * @param valueType the type of the value after the key change
     * @param context   the context of the topology
     * @return the stream without the copied schema id headers, or the same stream
     */
    protected KStream<Object, Object> withoutSchemaIdHeadersBeforeKeyChange(KStream<Object, Object> stream, StreamDataType keyType, StreamDataType valueType, TopologyBuildContext context) {
        if (!context.mergesRepartitionTopics()) return stream;
        return withoutSchemaIdHeaders(stream, keyType, valueType);
    }

    /**
     * Same as {@link #withoutSchemaIdHeaders(KStream, StreamDataType, StreamDataType)}, for the other stream of a
     * join, which needs a step name of its own. A join of a stream with itself gets the cleaned input stream, so the
     * join keeps one parent and {@code topology.optimization: all} can still use one store for it.
     *
     * @param other        the other stream of the join
     * @param input        the input stream of the join
     * @param cleanedInput the input stream without the copied schema id headers
     * @return the other stream without the copied schema id headers
     */
    protected KStream<Object, Object> withoutSchemaIdHeadersOfOtherStream(KStreamWrapper other, KStreamWrapper input, KStream<Object, Object> cleanedInput) {
        if (other.stream == input.stream) return cleanedInput;
        return withoutSchemaIdHeaders(other.stream, other.keyType(), other.valueType(), name != null ? name + "-other" : null);
    }

    private static KStream<Object, Object> withoutSchemaIdHeaders(KStream<Object, Object> stream, StreamDataType keyType, StreamDataType valueType, String stepName) {
        final var schemaIdHeaders = ExecutionContext.INSTANCE.notationLibrary().schemaIdHeaders();
        final var removeKey = !isBytes(keyType);
        final var removeValue = !isBytes(valueType);
        final FixedKeyProcessorSupplier<Object, Object, Object> supplier = () -> new RemoveSchemaIdHeadersProcessor(schemaIdHeaders, removeKey, removeValue);
        if (stepName == null) return stream.processValues(supplier);
        return stream.processValues(supplier, Named.as(removeSchemaIdHeadersStepName(stepName)));
    }

    // Kafka Streams allows names of at most 249 characters. A cut name gets a hash of the full name, so two long
    // names that start the same still give two step names.
    private static String derivedStepName(String name, String suffix) {
        if (name.length() + suffix.length() <= MAX_NAME_LENGTH) return name + suffix;
        final var hash = "-" + String.format("%08x", name.hashCode());
        return name.substring(0, MAX_NAME_LENGTH - suffix.length() - hash.length()) + hash + suffix;
    }

    static String removeSchemaIdHeadersStepName(String name) {
        return derivedStepName(name, REMOVE_SCHEMA_ID_HEADERS_SUFFIX);
    }

    static String keyChangeStepName(String name) {
        return derivedStepName(name, KEY_CHANGE_SUFFIX);
    }

    private static boolean isBytes(StreamDataType type) {
        return type != null && type.userType().dataType() == DataBytes.DATATYPE;
    }

    private void checkWrite(StreamDataType type, String topic) {
        final var notation = ExecutionContext.INSTANCE.notationLibrary().getIfExists(type.userType().notation());
        if (notation == null) return;
        try {
            notation.checkWrite(type.userType().dataType(), type.isKey(), topic);
        } catch (DataException e) {
            throw topologyError(BaseException.reasonOf(e));
        }
    }

    /**
     * Checks at startup that the notation of the target type can write data of the source type.
     *
     * @param target the type that is written
     * @param source the type of the data that comes in
     */
    protected void checkWriteFrom(StreamDataType target, StreamDataType source) {
        final var notation = ExecutionContext.INSTANCE.notationLibrary().getIfExists(target.userType().notation());
        if (notation == null) return;
        try {
            notation.checkWriteFrom(target.userType().dataType(), source.userType().dataType());
        } catch (DataException e) {
            throw topologyError(BaseException.reasonOf(e));
        }
    }

    protected <V> Materialized<Object, V, KeyValueStore<Bytes, byte[]>> materializedOf(TopologyBuildContext context, KeyValueStateStoreDefinition store) {
        if (store != null) {
            return context.materialize(store);
        }
        return null;
    }

    protected <V> Materialized<Object, V, SessionStore<Bytes, byte[]>> materializedOf(TopologyBuildContext context, SessionStateStoreDefinition store) {
        if (store != null) {
            return context.materialize(store);
        }
        return null;
    }

    protected <V> Materialized<Object, V, WindowStore<Bytes, byte[]>> materializedOf(TopologyBuildContext context, WindowStateStoreDefinition store) {
        if (store != null) {
            return context.materialize(store);
        }
        return null;
    }

    // Always given, so that Kafka Streams names the repartition topic after the operation and doesn't generate its name
    protected Repartitioned<Object, Object> repartitionedOf(StreamDataType k, StreamDataType v, Integer numberOfPartitions, StreamPartitioner<Object, Object> partitioner) {
        var repartitioned = Repartitioned.with(k.serde(), v.serde());
        if (numberOfPartitions != null) repartitioned = repartitioned.withNumberOfPartitions(numberOfPartitions);
        if (partitioner != null) repartitioned = repartitioned.withStreamPartitioner(partitioner);
        if (name != null) repartitioned = repartitioned.withName(name);
        return repartitioned;
    }

    protected Printed<Object, Object> printedOf(String filename, String label, KeyValueMapper<Object, Object, String> mapper) {
        var printed = filename != null ? Printed.toFile(filename) : Printed.toSysOut();
        if (label != null) printed = printed.withLabel(label);
        if (mapper != null) printed = printed.withKeyValueMapper(mapper);
        if (name != null) printed = printed.withName(name);
        return printed;
    }

    protected Joined<Object, Object, Object> joinedOf(StreamDataType k, StreamDataType v, StreamDataType vo, Duration gracePeriod) {
        var result = Joined.with(k.serde(), v.serde(), vo.serde());
        if (name != null) result = result.withName(name);
        if (gracePeriod != null) result = result.withGracePeriod(gracePeriod);
        return result;
    }

    /**
     * @param hasSharedStore whether the join has a shared store for records without a match: {@code true} for a left
     *                       or outer join, {@code false} for an inner join
     */
    protected StreamJoined<Object, Object, Object> streamJoinedOf(TopologyBuildContext context, WindowStateStoreDefinition thisStore, WindowStateStoreDefinition otherStore, KStreamWrapper thisStream, KStreamWrapper otherStream, JoinWindows joinWindows, boolean hasSharedStore) {
        var result = StreamJoined.with(thisStream.keyType().serde(), thisStream.valueType().serde(), otherStream.valueType().serde());
        if (name != null) result = result.withName(name);
        result = streamJoinedLogging(thisStore, otherStore, hasSharedStore) ? result.withLoggingEnabled(new HashMap<>()) : result.withLoggingDisabled();
        if (thisStore != null) {
            if (thisStore.name() != null) result = result.withStoreName(thisStore.name());
            result = result.withThisStoreSupplier(StoreUtil.validatedWindowStore(thisStore, joinWindows, context.headersStoreFormat()));
        }
        if (otherStore != null) {
            result = result.withOtherStoreSupplier(StoreUtil.validatedWindowStore(otherStore, joinWindows, context.headersStoreFormat()));
        }
        return result;
    }

    /**
     * Kafka Streams always logs join stores built from given suppliers, and applies the {@link StreamJoined} logging
     * only to the shared store of a left or outer join. That store is logged unless both join stores turn logging off.
     */
    private static boolean streamJoinedLogging(WindowStateStoreDefinition thisStore, WindowStateStoreDefinition otherStore, boolean hasSharedStore) {
        final var thisOff = loggingDisabled(thisStore);
        final var otherOff = loggingDisabled(otherStore);
        if (hasSharedStore && thisOff && otherOff) {
            // What the state store reference says to do, so not a warning
            log.info("Join stores '{}' and '{}' set 'logging: false': the shared store of the join has no changelog topic, and Kafka Streams keeps the changelog topics of the join stores",
                    thisStore.name(), otherStore.name());
        } else {
            if (thisOff) warnJoinStoreLoggingWithoutEffect(thisStore, otherStore, hasSharedStore);
            if (otherOff) warnJoinStoreLoggingWithoutEffect(otherStore, thisStore, hasSharedStore);
        }
        return !(thisOff && otherOff);
    }

    private static boolean loggingDisabled(WindowStateStoreDefinition store) {
        return store != null && !store.logging();
    }

    private static void warnJoinStoreLoggingWithoutEffect(WindowStateStoreDefinition store, WindowStateStoreDefinition otherStore, boolean hasSharedStore) {
        if (hasSharedStore) {
            final var other = otherStore != null ? "'" + otherStore.name() + "'" : "the other join store";
            log.warn("Join store '{}' sets 'logging: false', which has no effect unless {} sets it too: Kafka Streams always gives join stores a changelog topic, and only then turns off the one of the shared store (see 'For Stream-Stream Joins' in the state store reference)",
                    store.name(), other);
        } else {
            log.warn("Join store '{}' sets 'logging: false', which has no effect: Kafka Streams always gives join stores a changelog topic (see 'For Stream-Stream Joins' in the state store reference)",
                    store.name());
        }
    }

    private record WrapPartitioner(
            StreamPartitioner<Object, Object> partitioner) implements StreamPartitioner<Object, Void> {
        @Override
        public Optional<Set<Integer>> partitions(String topic, Object key, Void value, Headers headers, int numPartitions) {
            return partitioner.partitions(topic, key, value, headers, numPartitions);
        }

        // Still abstract in Kafka 4.4; Kafka 5.0 removes it.
        @Override
        @SuppressWarnings("removal")
        public Optional<Set<Integer>> partitions(String topic, Object key, Void value, int numPartitions) {
            return partitions(topic, key, value, new RecordHeaders(), numPartitions);
        }
    }

    protected TableJoined<Object, Object> tableJoinedOf(StreamPartitioner<Object, Object> partitioner, StreamPartitioner<Object, Object> otherPartitioner) {
        final var part = partitioner != null ? new WrapPartitioner(partitioner) : null;
        final var otherPart = otherPartitioner != null ? new WrapPartitioner(otherPartitioner) : null;
        return TableJoined.with(part, otherPart).withName(name);
    }

    protected JoinWindows joinWindowsOf(Duration timeDifference, Duration gracePeriod) {
        if (gracePeriod != null) {
            return JoinWindows.ofTimeDifferenceAndGrace(timeDifference, gracePeriod);
        }
        return JoinWindows.ofTimeDifferenceWithNoGrace(timeDifference);
    }

    protected ValueJoiner<Object, Object, Object> valueJoiner(UserFunction function, MetricTags tags) {
        return new UserValueJoiner(function, tags);
    }

    protected ValueJoinerWithKey<Object, Object, Object, Object> valueJoinerWithKey(UserFunction function, MetricTags tags) {
        return new UserValueJoiner(function, tags);
    }

    protected ValueJoinerWithStreamAndMappedKey<Object, Object, Object, Object, Object> valueJoinerWithStreamAndMappedKey(UserFunction function, MetricTags tags) {
        return new UserValueJoiner(function, tags);
    }

    protected KeyValueStateStoreDefinition validateKeyValueStore(StateStoreDefinition store, StreamDataType keyType, StreamDataType valueType) {
        return validateKeyValueStore(store, keyType.userType(), valueType.userType());
    }

    protected KeyValueStateStoreDefinition validateKeyValueStore(StateStoreDefinition store, UserType keyType, UserType valueType) {
        if (store == null) return null;
        if (store instanceof KeyValueStateStoreDefinition keyValueStore) {
            validateStore(store, keyType, valueType);
            final var storeKeyType = keyValueStore.keyType() != null ? keyValueStore.keyType() : keyType;
            final var storeValueType = keyValueStore.valueType() != null ? keyValueStore.valueType() : valueType;
            return new KeyValueStateStoreDefinition(
                    keyValueStore.name(),
                    keyValueStore.persistent(),
                    keyValueStore.declaredTimestamped(),
                    keyValueStore.versioned(),
                    keyValueStore.historyRetention(),
                    keyValueStore.segmentInterval(),
                    storeKeyType,
                    storeValueType,
                    keyValueStore.caching(),
                    keyValueStore.declaredLogging(),
                    keyValueStore.generatedName(),
                    keyValueStore.ksml1Name());
        }
        throw new ExecutionException(this + " requires a  state store of type 'keyValue'");
    }

    protected SessionStateStoreDefinition validateSessionStore(StateStoreDefinition store, StreamDataType keyType, StreamDataType valueType) {
        return validateSessionStore(store, keyType.userType(), valueType.userType());
    }

    protected SessionStateStoreDefinition validateSessionStore(StateStoreDefinition store, UserType keyType, UserType valueType) {
        if (store == null) return null;
        if (store instanceof SessionStateStoreDefinition sessionStore) {
            validateStore(store, keyType, valueType);
            final var storeKeyType = keyType != null ? keyType : sessionStore.keyType();
            final var storeValueType = valueType != null ? valueType : sessionStore.valueType();
            return new SessionStateStoreDefinition(
                    sessionStore.name(),
                    sessionStore.persistent(),
                    sessionStore.declaredTimestamped(),
                    sessionStore.retention(),
                    storeKeyType,
                    storeValueType,
                    sessionStore.caching(),
                    sessionStore.declaredLogging(),
                    sessionStore.generatedName(),
                    sessionStore.ksml1Name());
        }
        throw new ExecutionException(this + " requires a  state store of type 'session'");
    }

    protected WindowStateStoreDefinition validateWindowStore(StateStoreDefinition store, StreamDataType keyType, StreamDataType valueType) {
        return validateWindowStore(store, keyType.userType(), valueType.userType());
    }

    protected WindowStateStoreDefinition validateWindowStore(StateStoreDefinition store, UserType keyType, UserType valueType) {
        if (store == null) return null;
        if (store instanceof WindowStateStoreDefinition windowStore) {
            validateStore(store, keyType, valueType);
            final var storeKeyType = keyType != null ? keyType : windowStore.keyType();
            final var storeValueType = valueType != null ? valueType : windowStore.valueType();
            return new WindowStateStoreDefinition(
                    windowStore.name(),
                    windowStore.persistent(),
                    windowStore.declaredTimestamped(),
                    windowStore.retention(),
                    windowStore.windowSize(),
                    windowStore.retainDuplicates(),
                    storeKeyType,
                    storeValueType,
                    windowStore.caching(),
                    windowStore.declaredLogging(),
                    windowStore.generatedName(),
                    windowStore.ksml1Name());
        }
        throw new ExecutionException(this + " requires a  state store of type 'window'");
    }

    private static void validateStore(StateStoreDefinition store, UserType keyType, UserType valueType) {
        validateStoreTypeWithStreamType(store, "key", store.keyType(), keyType);
        validateStoreTypeWithStreamType(store, "value", store.valueType(), valueType);
    }

    private static void validateStoreTypeWithStreamType(StateStoreDefinition store, String keyOrValue, UserType storeKeyOrValueType, UserType streamKeyOrValueType) {
        if (streamKeyOrValueType == null) {
            if (storeKeyOrValueType == null) {
                throw new ExecutionException("State store '" + store.name() + "' does not have a defined " + keyOrValue + " type");
            }
            return;
        }

        if (storeKeyOrValueType != null && storeKeyOrValueType.dataType().isAssignableFrom(streamKeyOrValueType.dataType()).isNotAssignable()) {
            throw new ExecutionException("Incompatible " + keyOrValue + " types for state store '" + store.name() + "': " + storeKeyOrValueType + " and " + streamKeyOrValueType);
        }
    }
}
