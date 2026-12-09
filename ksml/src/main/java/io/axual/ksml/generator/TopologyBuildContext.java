package io.axual.ksml.generator;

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

import io.axual.ksml.data.mapper.DataObjectConverter;
import io.axual.ksml.definition.FunctionDefinition;
import io.axual.ksml.definition.GlobalTableDefinition;
import io.axual.ksml.definition.KeyValueStateStoreDefinition;
import io.axual.ksml.definition.SessionStateStoreDefinition;
import io.axual.ksml.definition.StateStoreDefinition;
import io.axual.ksml.definition.StreamDefinition;
import io.axual.ksml.definition.TableDefinition;
import io.axual.ksml.definition.TopicDefinition;
import io.axual.ksml.definition.TopologyResource;
import io.axual.ksml.definition.WindowStateStoreDefinition;
import io.axual.ksml.exception.TopologyException;
import io.axual.ksml.metric.MetricTags;
import io.axual.ksml.python.PythonContext;
import io.axual.ksml.python.PythonContextConfig;
import io.axual.ksml.python.PythonFunction;
import io.axual.ksml.store.StoreUtil;
import io.axual.ksml.stream.BaseStreamWrapper;
import io.axual.ksml.stream.GlobalKTableWrapper;
import io.axual.ksml.stream.KStreamWrapper;
import io.axual.ksml.stream.KTableWrapper;
import io.axual.ksml.stream.StreamWrapper;
import io.axual.ksml.type.UserType;
import io.axual.ksml.user.UserFunction;
import io.axual.ksml.user.UserTimestampExtractor;
import lombok.Getter;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.AutoOffsetReset;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.SessionStore;
import org.apache.kafka.streams.state.WindowStore;

import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

// This is a supporting class during topology building/generation. It contains the main reference to Kafka Streams'
// StreamsBuilder and serves as the lookup point for topology resources. It also contains the Python context in which
// all topology definitions will get loaded. By convention, every KSML definition file is built separately and its
// all its functions are loaded into a private Python context. The topology calls the functions in that context, so
// close this context only when the topology is not used anymore.
public class TopologyBuildContext implements AutoCloseable {
    private final StreamsBuilder builder;
    private final TopologyResources resources;
    private final PythonContext pythonContext;
    // Whether stores are built in the headers-aware format, set with the Kafka Streams dsl.store.format config
    @Getter
    private final boolean headersStoreFormat;
    // Whether a key operation with stores gets a marker after it, needed only when the optimization merges repartition topics
    private final boolean markKeyChanges;
    @Getter
    private final DataObjectConverter converter = new DataObjectConverter();

    // All wrapped KStreams, KTables and KGlobalTables
    private final Map<String, StreamWrapper> streamWrappersByName = new HashMap<>();
    private final Map<String, StreamWrapper> streamWrappersByTopic = new HashMap<>();
    // The stores of the tables and global tables, with whether they are logged. A global table is never logged
    private final Map<String, Boolean> tableStores = new HashMap<>();
    // The stores of steps that declare none. Kafka Streams chooses their type and format, as on main
    private final Set<String> generatedStores = new HashSet<>();
    // The names of the repartition steps, which name their repartition topics
    private final Set<String> repartitionStepNames = new HashSet<>();
    // The steps that Kafka Streams sees change the key or the value, with whether it saw that in KSML 1.x too
    private final Map<String, MovedStores.Change> changeSteps = new HashMap<>();
    // The topics that the definitions read. Their names can end with -repartition too
    private final Set<String> sourceTopics = new HashSet<>();
    private final ProtobufKeyChecks protobufKeyChecks;

    public TopologyBuildContext(StreamsBuilder builder,
                                TopologyResources resources,
                                PythonContextConfig pcConfig,
                                boolean headersStoreFormat) {
        this(builder, resources, pcConfig, headersStoreFormat, false);
    }

    public TopologyBuildContext(StreamsBuilder builder,
                                TopologyResources resources,
                                PythonContextConfig pcConfig,
                                boolean headersStoreFormat,
                                boolean markKeyChanges) {
        this.builder = builder;
        this.resources = resources;
        this.protobufKeyChecks = new ProtobufKeyChecks(resources);
        this.pythonContext = new PythonContext(pcConfig);
        this.headersStoreFormat = headersStoreFormat;
        this.markKeyChanges = markKeyChanges;
    }

    // Closes the Python context. Without this, the GraalVM context stays in memory after the topology is gone.
    @Override
    public void close() {
        pythonContext.close();
    }

    public void registerRepartitionStep(String name) {
        repartitionStepNames.add(name);
    }

    public Set<String> repartitionStepNames() {
        return Set.copyOf(repartitionStepNames);
    }

    public boolean markKeyChanges() {
        return markKeyChanges;
    }

    public void registerKeyChange(String name, boolean seenInKsml1) {
        if (name != null) changeSteps.put(name, new MovedStores.Change(true, seenInKsml1));
    }

    public void registerValueChange(String name, boolean seenInKsml1) {
        if (name != null) changeSteps.put(name, new MovedStores.Change(false, seenInKsml1));
    }

    public Map<String, MovedStores.Change> changeSteps() {
        return Map.copyOf(changeSteps);
    }

    public Set<String> sourceTopics() {
        return Set.copyOf(sourceTopics);
    }

    public String namespace() {
        return resources.namespace();
    }

    public boolean hasStreamWrapper(String name) {
        return streamWrappersByName.containsKey(name);
    }

    public ProtobufKeyChecks protobufKeyChecks() {
        return protobufKeyChecks;
    }

    /** The stream wrapper of a resource when it is built already, or null. Builds nothing. */
    public StreamWrapper builtStreamWrapper(TopologyResource<? extends TopicDefinition> resource) {
        if (resource.name() != null && streamWrappersByName.containsKey(resource.name())) return streamWrappersByName.get(resource.name());
        return resource.definition() != null ? streamWrappersByTopic.get(resource.definition().topic()) : null;
    }

    /**
     * The stores of the tables and global tables built so far, with whether Kafka Streams gives them a changelog
     * topic when it doesn't reuse the table's topic. A global table restores from its topic, so it has none.
     */
    public Map<String, Boolean> tableStores() {
        return Map.copyOf(tableStores);
    }

    /** The definition of a state store, or {@code null} when there is none with this name. */
    public StateStoreDefinition stateStore(String name) {
        return resources.stateStore(name);
    }

    public boolean isTopicDefinition(String name) {
        return resources.topic(name) != null;
    }

    // A store without a name gets the name of its operation. The operation name already follows the pipeline, the
    // branch and the type, or the step's name:, and BaseOperation checked it. A processor and a store may share a name.
    public String generatedStoreName(String operationName) {
        if (operationName == null) {
            throw new TopologyException("Can not generate a state store name for an operation without a name. Set a store name");
        }
        return operationName;
    }

    // A store for an operation that declares none: only the name and the types. Kafka Streams builds it from the name
    // and the serdes (StoreUtil.materializeGenerated), so its type, format, caching and logging are as on main
    public KeyValueStateStoreDefinition generatedKeyValueStore(String operationName, UserType keyType, UserType valueType) {
        final var store = new KeyValueStateStoreDefinition(generatedStoreName(operationName), null, null, null, null, null, keyType, valueType, null, null, true, null);
        registerGeneratedStore(store);
        return store;
    }

    // A window store for an operation in time windows that declares none. It has no window size and retention:
    // Kafka Streams sets them itself when it builds the store
    public WindowStateStoreDefinition generatedWindowStore(String operationName, UserType keyType, UserType valueType) {
        final var store = new WindowStateStoreDefinition(generatedStoreName(operationName), null, null, null, null, false, keyType, valueType, null, null, true, null);
        registerGeneratedStore(store);
        return store;
    }

    // A session store for an operation in session windows that declares none. It has no retention: Kafka Streams
    // sets it itself when it builds the store
    public SessionStateStoreDefinition generatedSessionStore(String operationName, UserType keyType, UserType valueType) {
        final var store = new SessionStateStoreDefinition(generatedStoreName(operationName), null, null, null, keyType, valueType, null, null, true, null);
        registerGeneratedStore(store);
        return store;
    }

    private void registerGeneratedStore(StateStoreDefinition store) {
        resources.registerGenerated(store);
        generatedStores.add(store.name());
    }

    public <V> Materialized<Object, V, KeyValueStore<Bytes, byte[]>> materialize(KeyValueStateStoreDefinition store) {
        register(store);
        if (generatedStores.contains(store.name())) return StoreUtil.materializeGenerated(store);
        return StoreUtil.<V>materialize(store, headersStoreFormat).materialized();
    }

    public <V> Materialized<Object, V, SessionStore<Bytes, byte[]>> materialize(SessionStateStoreDefinition store) {
        return materialize(store, store);
    }

    // Registers the store as declared, and builds it with the defaults of its windows (StoreOperation.materializedOf)
    public <V> Materialized<Object, V, SessionStore<Bytes, byte[]>> materialize(SessionStateStoreDefinition declared, SessionStateStoreDefinition store) {
        register(declared);
        if (generatedStores.contains(declared.name())) return StoreUtil.materializeGenerated(store);
        return StoreUtil.<V>materialize(store, headersStoreFormat).materialized();
    }

    public <V> Materialized<Object, V, WindowStore<Bytes, byte[]>> materialize(WindowStateStoreDefinition store) {
        return materialize(store, store);
    }

    public <V> Materialized<Object, V, WindowStore<Bytes, byte[]>> materialize(WindowStateStoreDefinition declared, WindowStateStoreDefinition store) {
        register(declared);
        if (generatedStores.contains(declared.name())) return StoreUtil.materializeGenerated(store);
        return StoreUtil.<V>materialize(store, headersStoreFormat).materialized();
    }

    // A store with a generated name may not collide with any other store (TopologyBaseResources.registerGenerated)
    private void register(StateStoreDefinition store) {
        if (store.generatedName()) {
            resources.registerGenerated(store);
        } else {
            resources.register(store.name(), store);
        }
    }

    public void createUserStateStore(StateStoreDefinition store) {
        final var storeBuilder = StoreUtil.getStoreBuilder(store, headersStoreFormat);
        builder.addStateStore(storeBuilder);
    }

    public StreamWrapper getStreamWrapper(TopologyResource<TopicDefinition> resource) {
        return getStreamWrapper(resource.name(), resource.definition());
    }

    public StreamWrapper getStreamWrapper(final String name, final TopicDefinition topicDefinition) {
        final var byName = lookupStreamWrapperByName(name, topicDefinition);
        if (byName != null) return byName;

        if (topicDefinition != null) return lookupStreamWrapperByTopic(name, topicDefinition);

        throw new TopologyException("Failed to lookup nameless stream for nameless topic");
    }

    /**
     * Looks up a stream wrapper by its registered name.
     *
     * @return the wrapper if {@code name} is registered; {@code null} if it is not and a topic-based
     * lookup should be tried instead
     * @throws TopologyException if {@code name} is not registered and no topic definition was given to fall back on
     */
    private StreamWrapper lookupStreamWrapperByName(String name, TopicDefinition topicDefinition) {
        if (name == null) return null;
        if (streamWrappersByName.containsKey(name)) {
            final var expectedResultClass = getStreamWrapperClass(topicDefinition, BaseStreamWrapper.class);
            return validateStreamWrapper(streamWrappersByName.get(name), topicDefinition, expectedResultClass);
        }
        if (topicDefinition == null) {
            throw new TopologyException("Stream '" + name + "' not found");
        }
        return null;
    }

    /**
     * Looks up a stream wrapper by its topic, building and registering one if none is cached yet.
     *
     * @throws TopologyException if {@code topicDefinition} has no topic name
     */
    private StreamWrapper lookupStreamWrapperByTopic(String name, TopicDefinition topicDefinition) {
        if (topicDefinition.topic() == null) {
            throw new TopologyException("Topic definition does not contain a topic name");
        }

        // Get the wrapper from the lookup table, or by creating a new instance
        final Class<? extends BaseStreamWrapper> expectedResultClass;
        final StreamWrapper result;
        if (streamWrappersByTopic.containsKey(topicDefinition.topic())) {
            expectedResultClass = getStreamWrapperClass(topicDefinition, BaseStreamWrapper.class);
            result = streamWrappersByTopic.get(topicDefinition.topic());
        } else {
            expectedResultClass = getStreamWrapperClass(topicDefinition, KStreamWrapper.class);
            result = buildOrWrapStreamWrapper(topicDefinition);
        }

        // If the name was not yet registered, do that here
        if (name != null) streamWrappersByName.put(name, result);
        return validateStreamWrapper(result, topicDefinition, expectedResultClass);
    }

    /**
     * Builds a new stream wrapper for a topic definition that was not found in the topic cache.
     */
    private StreamWrapper buildOrWrapStreamWrapper(TopicDefinition topicDefinition) {
        if (topicDefinition instanceof StreamDefinition || topicDefinition instanceof TableDefinition || topicDefinition instanceof GlobalTableDefinition) {
            return getStreamWrapper(topicDefinition, getStreamWrapperClass(topicDefinition, null));
        }
        return getStreamWrapper(new StreamDefinition(topicDefinition.topic(), topicDefinition.keyType(), topicDefinition.valueType(), topicDefinition.resetPolicy(), topicDefinition.tsExtractor(), topicDefinition.partitioner()));
    }

    private static Class<? extends BaseStreamWrapper> getStreamWrapperClass(TopicDefinition topicDefinition, Class<? extends BaseStreamWrapper> defaultClass) {
        // Anonymous topics are assumed to be Streams, so treat as if the topic was a stream definition
        Class<? extends BaseStreamWrapper> resultClass = defaultClass;
        // Other types are explicitly assigned
        if (topicDefinition instanceof StreamDefinition) resultClass = KStreamWrapper.class;
        if (topicDefinition instanceof TableDefinition) resultClass = KTableWrapper.class;
        if (topicDefinition instanceof GlobalTableDefinition) resultClass = GlobalKTableWrapper.class;
        return resultClass;
    }

    public KStreamWrapper getStreamWrapper(StreamDefinition stream) {
        return (KStreamWrapper) getStreamWrapper(stream, KStreamWrapper.class);
    }

    public KTableWrapper getStreamWrapper(TableDefinition table) {
        return (KTableWrapper) getStreamWrapper(table, KTableWrapper.class);
    }

    public GlobalKTableWrapper getStreamWrapper(GlobalTableDefinition globalTable) {
        return (GlobalKTableWrapper) getStreamWrapper(globalTable, GlobalKTableWrapper.class);
    }

    public StreamWrapper getStreamWrapper(TopicDefinition definition, Class<? extends BaseStreamWrapper> resultClass) {
        // We do not know the name of the StreamWrapper here, only its definition (which may be inlined in KSML), so we
        // perform a lookup based on the topic name. If we find it, we return that StreamWrapper. If not, we create it,
        // register it and return it here.
        var result = streamWrappersByTopic.get(definition.topic());
        if (result == null) {
            result = buildWrapper(definition.topic(), definition);
            streamWrappersByTopic.put(definition.topic(), result);
            protobufKeyChecks.source(definition, result);
        }
        if (!resultClass.isInstance(result)) {
            throw new TopologyException("Stream is of incorrect dataType " + result.getClass().getSimpleName() + " where " + resultClass.getSimpleName() + " expected");
        }
        return result;
    }

    private <K, V> Consumed<K, V> consumedOf(String name, Serde<K> keySerde, Serde<V> valueSerde, FunctionDefinition tsExtractor, AutoOffsetReset resetPolicy) {
        var result = Consumed.<K, V>as(name);
        if (keySerde != null) result = result.withKeySerde(keySerde);
        if (valueSerde != null) result = result.withValueSerde(valueSerde);
        if (tsExtractor != null) {
            final var tags = defaultMetricTags();
            result = result.withTimestampExtractor(new UserTimestampExtractor(createUserFunction(tsExtractor), tags.append("topic", name)));
        }
        if (resetPolicy != null) result = result.withOffsetResetPolicy(resetPolicy);
        return result;
    }

    private StreamWrapper buildWrapper(String name, TopicDefinition def) {
        sourceTopics.add(def.topic());
        if (def instanceof StreamDefinition streamDefinition) {
            final var streamKey = new StreamDataType(streamDefinition.keyType(), true);
            final var streamValue = new StreamDataType(streamDefinition.valueType(), false);
            final var consumed = consumedOf(name, streamKey.serde(), streamValue.serde(), def.tsExtractor(), def.resetPolicy());
            return new KStreamWrapper(builder.stream(streamDefinition.topic(), consumed), streamKey, streamValue);
        }

        if (def instanceof TableDefinition tableDefinition) {
            final var streamKey = new StreamDataType(tableDefinition.keyType(), true);
            final var streamValue = new StreamDataType(tableDefinition.valueType(), false);
            // Like Kafka Streams, materialize a source table only when it has a store (parity F16, case C18)
            if (tableDefinition.store() != null) {
                final var store = tableDefinition.store().with(tableDefinition.keyType(), tableDefinition.valueType());
                final var mat = StoreUtil.materialize(store, headersStoreFormat);
                tableStores.put(store.name(), store.logging());
                final var consumed = consumedOf(name, mat.keySerde(), mat.valueSerde(), def.tsExtractor(), def.resetPolicy());
                return new KTableWrapper(builder.table(tableDefinition.topic(), consumed, mat.materialized()), streamKey, streamValue);
            }
            final var consumed = consumedOf(name, streamKey.serde(), streamValue.serde(), def.tsExtractor(), def.resetPolicy());
            return new KTableWrapper(builder.table(tableDefinition.topic(), consumed), streamKey, streamValue);
        }

        if (def instanceof GlobalTableDefinition globalTableDefinition) {
            final var streamKey = new StreamDataType(globalTableDefinition.keyType(), true);
            final var streamValue = new StreamDataType(globalTableDefinition.valueType(), false);
            final var store = globalTableDefinition.store() != null
                    ? globalTableDefinition.store().with(globalTableDefinition.keyType(), globalTableDefinition.valueType())
                    // Set up a store for globalTables, mapping to the topic itself, so we don't require an extra state store topic
                    : new KeyValueStateStoreDefinition(globalTableDefinition.topic(), false, false, false, Duration.ofSeconds(900), Duration.ofSeconds(60), streamKey.userType(), streamValue.userType(), false, false);
            final var mat = StoreUtil.materialize(store, headersStoreFormat);
            tableStores.put(store.name(), false);
            final var consumed = consumedOf(name, mat.keySerde(), mat.valueSerde(), def.tsExtractor(), def.resetPolicy());
            return new GlobalKTableWrapper(builder.globalTable(globalTableDefinition.topic(), consumed, mat.materialized()), streamKey, streamValue);
        }

        throw new TopologyException("Unknown stream type: " + def.getClass().getSimpleName());
    }

    private StreamWrapper validateStreamWrapper(StreamWrapper wrapper, TopicDefinition definition, Class<? extends BaseStreamWrapper> resultType) {
        if (definition != null) {
            final var topic = definition.topic() != null ? definition.topic() : "unknown topic";
            final var defKeyType = definition.keyType();
            final var wrapperKeyType = wrapper.keyType().userType();
            if (defKeyType != null && defKeyType.dataType().isAssignableFrom(wrapperKeyType.dataType()).isNotAssignable()) {
                throw new TopologyException("Expected keyType " + defKeyType + " for topic " + definition.topic() + " differs from real keyType " + wrapperKeyType);
            }
            final var defValueType = definition.valueType();
            final var wrapperValueType = wrapper.valueType().userType();
            if (defValueType != null && defValueType.dataType().isAssignableFrom(wrapperValueType.dataType()).isNotAssignable()) {
                throw new TopologyException("Expected valueType " + defValueType + " for topic '" + topic + "' differs from real valueType " + wrapperValueType);
            }
        }

        if (!resultType.isInstance(wrapper)) {
            throw new TopologyException("Incorrect stream type referenced: expected=" + resultType + ", found=" + wrapper.toString());
        }

        return wrapper;
    }

    // Results of pipelines can be registered in this build context for later use (see AsOperation). This is the entry
    // point for that operation to register pipeline outcomes as independent stream wrappers.
    public void registerStreamWrapper(String name, StreamWrapper wrapper) {
        if (name == null) {
            throw new TopologyException("Can not register " + wrapper.toString() + " without a name");
        }
        if (streamWrappersByName.containsKey(name)) {
            throw new TopologyException("Can not register " + wrapper.toString() + " as " + name + ": name must be unique");
        }
        streamWrappersByName.put(name, wrapper);
    }

    public MetricTags defaultMetricTags() {
        return new MetricTags().append("namespace", namespace());
    }

    // Create a new function in the Python context, using the definition in the parameter
    public UserFunction createUserFunction(FunctionDefinition definition) {
        protobufKeyChecks.checkStores(definition);
        return PythonFunction.forFunction(pythonContext, definition.withNamespaceIfNotSet(resources.namespace()));
    }
}
