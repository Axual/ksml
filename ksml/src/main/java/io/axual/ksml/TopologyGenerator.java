package io.axual.ksml;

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


import io.axual.ksml.data.exception.BaseException;
import io.axual.ksml.definition.GlobalTableDefinition;
import io.axual.ksml.definition.StateStoreDefinition;
import io.axual.ksml.definition.TableDefinition;
import io.axual.ksml.exception.TopologyException;
import io.axual.ksml.generator.GeneratedNames;
import io.axual.ksml.generator.InternalTopics;
import io.axual.ksml.generator.MigrationPlacement;
import io.axual.ksml.generator.ProtobufInternalTopics;
import io.axual.ksml.generator.RepartitionPlacement;
import io.axual.ksml.generator.StoreOperationIndex;
import io.axual.ksml.generator.TopologyAnalyzer;
import io.axual.ksml.generator.TopologyBuildContext;
import io.axual.ksml.generator.TopologyDefinition;
import io.axual.ksml.metric.ProcessorNodeLabels;
import io.axual.ksml.operation.DualStoreOperation;
import io.axual.ksml.operation.LeftJoinWithStreamOperation;
import io.axual.ksml.operation.OuterJoinWithStreamOperation;
import io.axual.ksml.operation.StoreOperation;
import io.axual.ksml.operation.OperationChain;
import io.axual.ksml.python.PythonContextConfig;
import io.axual.ksml.store.StoreUpgrade;
import io.axual.ksml.store.StoreUpgrade.SharedJoinStore;
import io.axual.ksml.stream.StreamWrapper;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.TopologyDescription;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Collectors;

/**
 * Generates a Kafka Streams topology from KSML definitions. Each definition gets its own Python context, which the
 * topology uses while it runs. Close the generator when the topology is not used anymore, to free these contexts.
 */
@Slf4j
public class TopologyGenerator implements AutoCloseable {
    private static final String UNDEFINED = "undefined";
    private final String applicationId;
    private final Properties optimization;
    private final PythonContextConfig pythonContextConfig;
    private final boolean headersStoreFormat;
    private final List<StateStoreDefinition> userStateStores = new ArrayList<>();
    private final List<StateStoreDefinition> upgradeCheckedStores = new ArrayList<>();
    private final List<SharedJoinStore> sharedJoinStores = new ArrayList<>();
    private final List<GeneratedTableStore> generatedTableStores = new ArrayList<>();
    // All stores of the last created topology, also those that Kafka Streams creates itself
    private Set<String> storeNames = Set.of();
    // The internal topics of the last created topology, for the name length check of the runner
    private List<InternalTopics.Topic> internalTopics = List.of();
    // The internal topics with Protobuf data of the last created topology, for the KSML 1.x state check of the runner
    private List<ProtobufInternalTopics.Topic> protobufInternalTopics = List.of();
    private List<ProtobufInternalTopics.State> protobufState = List.of();
    // The names of the last created topology for the upgrade check of the runner
    private StoreUpgrade.TopologyNames upgradeTopologyNames = new StoreUpgrade.TopologyNames(Set.of(), Set.of(), Set.of());
    // Internal topics with generated names, which 1.x never used: offsets on them mean 2.0 already ran (AXPD-13074)
    private Set<String> generatedTopics = Set.of();
    // The stores and repartition topics of the steps that moved to the other side of a repartition topic since KSML 1.x
    private MigrationPlacement migrationPlacement = MigrationPlacement.NONE;
    // The namespace and pipeline of the processor nodes of the last created topology, for the labels of their metrics
    private ProcessorNodeLabels processorNodeLabels = ProcessorNodeLabels.EMPTY;
    // The contexts of all topologies that this generator created, closed by close()
    private final List<TopologyBuildContext> buildContexts = new ArrayList<>();

    public TopologyGenerator(String applicationId) {
        this(applicationId, null, PythonContextConfig.builder().build());
    }

    public TopologyGenerator(String applicationId, String optimization, PythonContextConfig pythonContextConfig) {
        this(applicationId, optimization, pythonContextConfig, false);
    }

    /**
     * @param headersStoreFormat whether declared stores are built in the headers-aware format, as the Kafka Streams
     *                           {@code dsl.store.format: HEADERS} config asks for
     */
    public TopologyGenerator(String applicationId, String optimization, PythonContextConfig pythonContextConfig, boolean headersStoreFormat) {
        // Parse configuration
        this.applicationId = applicationId;
        this.optimization = new Properties();
        if (optimization != null) {
            this.optimization.put(StreamsConfig.TOPOLOGY_OPTIMIZATION_CONFIG, optimization);
        }
        this.pythonContextConfig = pythonContextConfig != null
                ? pythonContextConfig
                : PythonContextConfig.builder().build();
        this.headersStoreFormat = headersStoreFormat;
    }

    /** The stores that the last {@link #create} built for Python functions, rather than for DSL operations. */
    public List<StateStoreDefinition> userStateStores() {
        return List.copyOf(userStateStores);
    }

    /**
     * The declared stores that the last {@link #create} built, without the stores whose KSML 1.x local state has a
     * changelog whatever {@code logging} says: Kafka Streams always logged the window stores of stream-stream joins,
     * and a table restores from its input topic with topology optimization, as a global table always does. Stores
     * with a generated name are left out too: the name is new in 2.0, so KSML 1.x has no state under it. A store
     * declared in an operation without a name stays in, with the name KSML 1.x gave it
     * ({@link StateStoreDefinition#ksml1Name()}).
     */
    public List<StateStoreDefinition> upgradeCheckedStores() {
        return List.copyOf(upgradeCheckedStores);
    }

    /**
     * The shared stores of the stream-stream left and outer joins that the last {@link #create} built. Kafka Streams
     * creates them itself, so they are not declared stores, but their logging depends on the join stores.
     */
    public List<SharedJoinStore> sharedJoinStores() {
        return List.copyOf(sharedJoinStores);
    }

    /**
     * A store that Kafka Streams made for a table without a {@code store}, because an operation such as a join or a
     * {@code groupBy} needs the table's data.
     *
     * @param topic the input topic of the table
     * @param store the generated name of the store, {@code <topic>-STATE-STORE-<counter>}
     */
    public record GeneratedTableStore(String topic, String store) {
    }

    /**
     * The stores that Kafka Streams made for tables without a {@code store} in the last {@link #create}, when
     * {@code topology.optimization} does not reuse table input topics. Such a store has its own changelog, and its
     * generated name moves when a table is added, so the table can lose its state. Empty when the stores restore from
     * their input topic.
     */
    public List<GeneratedTableStore> generatedTableStores() {
        return List.copyOf(generatedTableStores);
    }

    /**
     * The names of all stores of the last {@link #create}, also the stores that Kafka Streams creates itself, such as
     * the shared stores of joins. The upgrade check uses them to find KSML 1.x state that no store uses any more.
     */
    public Set<String> storeNames() {
        return storeNames;
    }

    /**
     * The names of the last {@link #create} that the upgrade check compares with the state that KSML 1.x left: the
     * stores, every internal topic that Kafka Streams may create for the topology, and the namespaces of the
     * definitions, which KSML 1.x put at the start of the names it gave.
     */
    public StoreUpgrade.TopologyNames upgradeTopologyNames() {
        return upgradeTopologyNames;
    }

    /**
     * The repartition and foreign-key join topics of the last {@link #create} that KSML named after a generated operation
     * name, with the application id: the topics of {@link GeneratedNames}. KSML 1.x never gave these names, so only a
     * 2.0 instance commits offsets on them. The topics of steps with {@code name:} and changelog topics are not among
     * them.
     */
    public Set<String> generatedTopics() {
        return generatedTopics;
    }

    /**
     * The stores and repartition topics of the last {@link #create} whose steps run on the other side of a repartition
     * topic than in KSML 1.x, for the migration checks of the runner. Nothing moves without
     * {@code merge.repartition.topics}.
     */
    public MigrationPlacement migrationPlacement() {
        return migrationPlacement;
    }

    /** Closes the Python contexts of the topologies that this generator created. */
    @Override
    public void close() {
        buildContexts.forEach(TopologyBuildContext::close);
        buildContexts.clear();
    }

    /** The internal topics of the last created topology, for the name length check of the runner. */
    public List<InternalTopics.Topic> internalTopics() {
        return internalTopics;
    }

    /** The internal topics of the last created topology whose keys or values are Protobuf. */
    public List<ProtobufInternalTopics.Topic> protobufInternalTopics() {
        return protobufInternalTopics;
    }

    /** The stores and repartition topics of the last created topology that keep Protobuf data between starts. */
    public List<ProtobufInternalTopics.State> protobufState() {
        return protobufState;
    }

    /** The namespace and pipeline of the processor nodes of the last created topology, for the labels of their metrics. */
    public ProcessorNodeLabels processorNodeLabels() {
        return processorNodeLabels;
    }

    public Topology create(StreamsBuilder streamsBuilder, Map<String, TopologyDefinition> definitions) {
        userStateStores.clear();
        upgradeCheckedStores.clear();
        sharedJoinStores.clear();
        generatedTableStores.clear();
        storeNames = Set.of();
        internalTopics = List.of();
        protobufInternalTopics = List.of();
        protobufState = List.of();
        upgradeTopologyNames = new StoreUpgrade.TopologyNames(Set.of(), Set.of(), Set.of());
        generatedTopics = Set.of();
        migrationPlacement = MigrationPlacement.NONE;
        processorNodeLabels = ProcessorNodeLabels.EMPTY;
        if (definitions.isEmpty()) return null;
        checkOperationNames(definitions);

        final var stores = new TreeMap<String, StateStoreDefinition>();
        final var storesWithoutChangelog = new HashSet<String>();
        final var localOnlyStores = new TreeSet<String>();
        final var protobufTopics = new ProtobufInternalTopics();

        definitions.forEach((_, definition) -> {
            // Log the start of the processor
            log.info("Starting processor definition: name={}, version={}, namespace={}",
                    definition.name() != null ? definition.name() : UNDEFINED,
                    definition.version() != null ? definition.version() : UNDEFINED,
                    definition.namespace() != null ? definition.namespace() : UNDEFINED);

            final var context = new TopologyBuildContext(streamsBuilder, definition, pythonContextConfig, headersStoreFormat, mergesRepartitionTopics());
            buildContexts.add(context);
            generate(definition, context);
            protobufTopics.addAll(context.protobufInternalTopics());
            stores.putAll(definition.stateStores());
            // Stores whose KSML 1.x state has a changelog whatever logging says, so the upgrade check leaves them out
            final var restorableStores = new HashSet<String>();
            collectStreamJoinStores(definition, restorableStores);
            collectSourceTopicStores(definition, restorableStores);
            definition.stateStores().forEach((name, store) -> {
                // A store with a generated name is new in 2.0, so it has no KSML 1.x state, unless it was
                // declared without a name: KSML 1.x named it after the step, and the check looks for state under that name
                if (!restorableStores.contains(name) && (!store.generatedName() || store.ksml1Name() != null)) upgradeCheckedStores.add(store);
            });
            collectSharedJoinStores(definition, sharedJoinStores);
            collectStoresWithoutChangelog(definition, context, storesWithoutChangelog);
            collectLocalOnlyStores(definition, context, localOnlyStores);
        });

        final var topology = build(streamsBuilder);
        final var tableStores = new ArrayList<GeneratedTableStore>();
        collectGeneratedTableStores(topology, tableStores);
        if (reusesTableSourceTopics()) {
            // Kafka Streams restores these stores from the table's input topic, so they have no changelog topic
            tableStores.forEach(store -> storesWithoutChangelog.add(store.store()));
        } else {
            generatedTableStores.addAll(tableStores);
        }
        final var analysis = TopologyAnalyzer.analyze(topology, applicationId);

        final var description = topology.describe();
        StringBuilder summary = new StringBuilder("\n\n");
        summary.append(description);
        summary.append("\n");

        appendTopics(summary, "Input topics", analysis.inputTopics());
        appendTopics(summary, "Intermediate topics", analysis.intermediateTopics());
        appendTopics(summary, "Output topics", analysis.outputTopics());
        appendTopics(summary, "Internal topics", analysis.internalTopics());

        appendStores(summary, "Registered state stores", stores);

        log.info("\n{}", summary);
        final var index = StoreOperationIndex.of(definitions.values());
        final var generatedNames = GeneratedNames.of(description, applicationId, index);
        GeneratedNames.log(generatedNames, applicationId);
        generatedTopics = generatedNames.stream().flatMap(operation -> operation.topics().stream()).collect(Collectors.toUnmodifiableSet());
        if (mergesRepartitionTopics()) {
            final var operations = definitions.values().stream().flatMap(definition -> definition.operationNames().stream()).collect(Collectors.toSet());
            migrationPlacement = MigrationPlacement.of(RepartitionPlacement.of(definitions.values()), description, applicationId, operations);
        }
        GeneratedNames.checkOrderDependent(generatedNames);
        GeneratedNames.checkUnnamedTableStores(description, index, stores.keySet());
        internalTopics = InternalTopics.of(description, applicationId, index, storesWithoutChangelog);
        protobufState = protobufTopics.state(internalTopics, applicationId, stores, index, localOnlyStores);
        protobufInternalTopics = ProtobufInternalTopics.topicsOf(protobufState);
        storeNames = storeNamesOf(description);
        final var namespaces = definitions.values().stream().map(TopologyDefinition::namespace).filter(Objects::nonNull).collect(Collectors.toSet());
        upgradeTopologyNames = new StoreUpgrade.TopologyNames(storeNames, InternalTopics.namesOf(description, applicationId), namespaces);
        final var operationLabels = new HashMap<String, ProcessorNodeLabels.Labels>();
        definitions.values().forEach(definition -> operationLabels.putAll(definition.operationLabels()));
        // A generated name of an operation with a store has the pipeline in it, so its metrics get the type as operation name
        final var operationTypes = index.operations().stream()
                .filter(StoreOperationIndex.Operation::generated)
                .collect(Collectors.toMap(StoreOperationIndex.Operation::name, StoreOperationIndex.Operation::type));
        processorNodeLabels = ProcessorNodeLabels.of(description, operationLabels, operationTypes);

        return topology;
    }

    // Each definition checks its own operation names, but two definitions can still make the same name, because the
    // namespace and the pipeline are joined with "_": definition "a" with pipeline "b_c" and definition "a_b" with
    // pipeline "c" both name their count "a_b_c_count". Kafka Streams would only say that the processor is already added.
    private static void checkOperationNames(Map<String, TopologyDefinition> definitions) {
        final var definitionOf = new HashMap<String, String>();
        definitions.forEach((name, definition) -> definition.operationNames().forEach(operation -> {
            final var other = definitionOf.putIfAbsent(operation, name);
            if (other != null) {
                throw new TopologyException("Operation name \"" + operation + "\" is used in definition \"" + other + "\" and in definition \"" + name + "\"."
                        + " Kafka Streams names processors, stores and internal topics after it, so the definitions can't run together."
                        + " Set a different name: on the operation in one of them, or rename its pipeline.");
            }
        }));
    }

    private static Set<String> storeNamesOf(TopologyDescription description) {
        final var result = new HashSet<String>();
        description.subtopologies().forEach(subtopology -> subtopology.nodes().forEach(node -> {
            if (node instanceof TopologyDescription.Processor processor) result.addAll(processor.stores());
        }));
        description.globalStores().forEach(globalStore -> result.addAll(globalStore.processor().stores()));
        return Set.copyOf(result);
    }

    private Topology build(StreamsBuilder streamsBuilder) {
        try {
            return streamsBuilder.build(optimization);
        } catch (org.apache.kafka.streams.errors.TopologyException e) {
            // Without optimization, each cogroup adds its own repartition, which clashes with other uses
            if (e.getMessage() != null && e.getMessage().contains("-repartition-filter is already added")) {
                throw new TopologyException("A grouped stream that needs a repartition, for example after groupBy, can not be used in a cogroup and also in another operation when topology.optimization is not all. Use a separate groupBy for each. " + e.getMessage());
            }
            // KSML checks the step names, but not the names that it or Kafka Streams derives from them. Kafka Streams
            // also says "Source store ... is already added", which a step name does not cause
            if (e.getMessage() != null && e.getMessage().contains("Processor ") && e.getMessage().contains("is already added")) {
                throw new TopologyException("A step has the same name as a step that KSML or Kafka Streams adds after another step, with a suffix such as \"-key\", \"-next\" or \"-repartition\"."
                        + " The name in the Kafka Streams message at the end starts with the namespace of the definition, its key under \"definitions\" in the runner configuration, for example \"processor_\"."
                        + " Rename the step. " + e.getMessage());
            }
            throw e;
        }
    }

    public void appendTopics(StringBuilder builder, String description, Set<String> topics) {
        if (!topics.isEmpty()) {
            builder.append(description).append(":\n  ");
            builder.append(String.join("\n  ", topics));
            builder.append("\n");
        }
    }

    public void appendStores(StringBuilder builder, String description, Map<String, StateStoreDefinition> stores) {
        if (!stores.isEmpty()) {
            builder.append(description).append(":\n");
        }
        for (final var storeEntry : stores.entrySet()) {
            builder
                    .append("  ")
                    .append(storeEntry.getKey())
                    .append(" (")
                    .append(storeEntry.getValue().type())
                    .append("): key=")
                    .append(storeEntry.getValue().keyType())
                    .append(", value=")
                    .append(storeEntry.getValue().valueType())
                    .append(", url_path=/state/")
                    .append(switch (storeEntry.getValue().type()) {
                        case KEYVALUE_STORE -> "keyValue";
                        case SESSION_STORE -> "session";
                        case WINDOW_STORE -> "window";
                    })
                    .append("/")
                    .append(storeEntry.getKey())
                    .append("/")
                    .append("\n");
        }
    }

    private void generate(TopologyDefinition definition, TopologyBuildContext context) {
        // Preload the function into the Python context
        definition.functions().forEach((_, func) -> context.createUserFunction(func));

        // Figure out which state stores to create manually. Mechanism:
        // 1. run through all pipelines and scan for StoreOperations, don't create the stores referenced
        // 2. run through all stores and create the remaining ones manually
        final var kafkaStreamsCreatedStores = new HashSet<String>();

        // Ensure that local state store in tables are registered with the StreamBuilder
        registerFrameworkManagedStores(definition, context, kafkaStreamsCreatedStores);

        // Filter out all state stores that Kafka Streams will set up later as part of the topology
        collectPipelineManagedStores(definition, kafkaStreamsCreatedStores);

        // Create all not-automatically-created stores
        definition.stateStores().forEach((name, store) -> {
            if (!kafkaStreamsCreatedStores.contains(name)) {
                context.createUserStateStore(store);
                userStateStores.add(store);
            }
        });

        // For each pipeline, generate the topology
        definition.pipelines().forEach((name, pipeline) -> {
            try {
                StringBuilder tsBuilder = new StringBuilder();
                // Use a cursor to keep track of where we are in the topology
                StreamWrapper cursor = context.getStreamWrapper(pipeline.source());
                tsBuilder.append("%n  %s".formatted(cursor));
                // For each operation, advance the cursor by applying the operation
                cursor = OperationChain.apply(cursor, pipeline.chain(), context, (operation, result) -> {
                    tsBuilder.append("%n    ==> %s".formatted(operation));
                    tsBuilder.append("%n  %s".formatted(result));
                });
                // Finally, at the end, apply the sink operation
                if (pipeline.sink() != null) {
                    tsBuilder.append("%n    ==> %s".formatted(pipeline.sink()));
                    cursor.apply(pipeline.sink(), context);
                }
                log.info("""
                        Generating Kafka Streams topology for pipeline {}:
                        {}
                        """, name, tsBuilder);

            } catch (Exception e) {
                throw new TopologyException("Error in topology \"" + name + "\": " + BaseException.reasonOf(e), e);
            }
        });
    }

    /**
     * Registers the state store backing any {@link TableDefinition} or {@link GlobalTableDefinition}
     * in {@code definition}'s topics with {@code definition} itself, and adds its name to
     * {@code kafkaStreamsCreatedStores} since Kafka Streams creates it automatically as part of the
     * table/globalTable, rather than KSML having to create it manually.
     */
    private void registerFrameworkManagedStores(TopologyDefinition definition, TopologyBuildContext context, Set<String> kafkaStreamsCreatedStores) {
        definition.topics().forEach((_, def) -> {
            if (def instanceof TableDefinition tableDef) {
                context.getStreamWrapper(tableDef);
                if (tableDef.store() != null) {
                    // Register the state store and mark as already created (by Kafka Streams framework, not by user)
                    definition.register(tableDef.store().name(), tableDef.store());
                    kafkaStreamsCreatedStores.add(tableDef.store().name());
                }
            }
            if (def instanceof GlobalTableDefinition globalTableDef) {
                context.getStreamWrapper(globalTableDef);
                if (globalTableDef.store() != null) {
                    // Register the state store and mark as already created (by Kafka Streams framework, not by user)
                    definition.register(globalTableDef.store().name(), globalTableDef.store());
                    kafkaStreamsCreatedStores.add(globalTableDef.store().name());
                }
            }
        });
    }

    /**
     * Adds the name of any state store referenced by a {@link StoreOperation} or
     * {@link DualStoreOperation} in any of {@code definition}'s pipeline operation chains to
     * {@code kafkaStreamsCreatedStores}, since Kafka Streams sets those up itself as part of
     * building the topology, rather than KSML having to create them manually.
     */
    private void collectPipelineManagedStores(TopologyDefinition definition, Set<String> kafkaStreamsCreatedStores) {
        definition.pipelines().forEach((_, pipeline) -> pipeline.chain().forEach(operation -> {
            if (operation instanceof StoreOperation storeOperation && storeOperation.store() != null)
                kafkaStreamsCreatedStores.add(storeOperation.store().name());
            if (operation instanceof DualStoreOperation dualStoreOperation)
                addDualStoreNames(dualStoreOperation, kafkaStreamsCreatedStores);
        }));
    }

    // The window stores of stream-stream joins: Kafka Streams always logged them, so their KSML 1.x state has a
    // changelog. The shared store of a left or outer join is checked apart, see collectSharedJoinStores
    private static void collectStreamJoinStores(TopologyDefinition definition, Set<String> streamJoinStores) {
        definition.pipelines().forEach((_, pipeline) -> pipeline.chain().forEach(operation -> {
            if (operation instanceof DualStoreOperation dualStoreOperation)
                addDualStoreNames(dualStoreOperation, streamJoinStores);
        }));
    }

    // The shared stores of left and outer stream-stream joins, with the names that Kafka Streams gives them
    // (OuterStreamJoinStoreFactory: the name of the thisStore supplier, a suffix for the join type, and "-store")
    private static void collectSharedJoinStores(TopologyDefinition definition, List<SharedJoinStore> sharedJoinStores) {
        definition.pipelines().forEach((_, pipeline) -> pipeline.chain().forEach(operation -> {
            final var suffix = switch (operation) {
                case OuterJoinWithStreamOperation _ -> "-outer-shared-join-store";
                case LeftJoinWithStreamOperation _ -> "-left-shared-join-store";
                default -> null;
            };
            if (suffix != null && operation instanceof DualStoreOperation join && join.thisStore() != null && join.otherStore() != null)
                sharedJoinStores.add(new SharedJoinStore(join.thisStore().name() + suffix, join.thisStore(), join.otherStore()));
        }));
    }

    // The stores of tables that restore from their input topic. With reuse.ktable.source.topics, which is part of
    // topology.optimization: all (the KSML default, also in 1.x), Kafka Streams uses the input topic of a table as the
    // changelog of its store, whatever logging says. A global table always restores from its input topic.
    private void collectSourceTopicStores(TopologyDefinition definition, Set<String> sourceTopicStores) {
        final var reuseTableSourceTopics = reusesTableSourceTopics();
        definition.topics().forEach((_, topic) -> {
            if (topic instanceof TableDefinition table && table.store() != null && reuseTableSourceTopics)
                sourceTopicStores.add(table.store().name());
            if (topic instanceof GlobalTableDefinition globalTable && globalTable.store() != null)
                sourceTopicStores.add(globalTable.store().name());
        });
    }

    // A table without a store gets a store from Kafka Streams only when an operation needs it. Kafka Streams names it
    // with the prefix "<topic>-" and adds it to the processor right after the table's source node.
    private static void collectGeneratedTableStores(Topology topology, List<GeneratedTableStore> result) {
        topology.describe().subtopologies().forEach(subtopology -> subtopology.nodes().forEach(node -> {
            if (!(node instanceof TopologyDescription.Processor processor)) return;
            processor.predecessors().forEach(predecessor -> {
                if (!(predecessor instanceof TopologyDescription.Source source) || source.topicSet() == null) return;
                source.topicSet().forEach(topic -> processor.stores().forEach(store -> {
                    if (isGeneratedStoreName(store, topic)) result.add(new GeneratedTableStore(topic, store));
                }));
            });
        }));
    }

    private static boolean isGeneratedStoreName(String store, String topic) {
        final var prefix = topic + "-STATE-STORE-";
        return store.startsWith(prefix) && store.substring(prefix.length()).matches("\\d+");
    }

    // The stores that Kafka Streams builds without a changelog topic: a global table, a table when Kafka Streams reuses
    // its topic, and a store with logging off. Kafka Streams always logs the window stores of stream-stream joins
    private void collectStoresWithoutChangelog(TopologyDefinition definition, TopologyBuildContext context, Set<String> storesWithoutChangelog) {
        final var reuseTableSourceTopics = reusesTableSourceTopics();
        context.tableStores().forEach((name, logged) -> {
            if (reuseTableSourceTopics || Boolean.FALSE.equals(logged)) storesWithoutChangelog.add(name);
        });
        final var streamJoinStores = new HashSet<String>();
        collectStreamJoinStores(definition, streamJoinStores);
        definition.stateStores().forEach((name, store) -> {
            if (!store.logging() && !streamJoinStores.contains(name)) storesWithoutChangelog.add(name);
        });
    }

    // Persistent stores with logging: false keep their data in local files only. A table's store without a changelog
    // is restored from its topic, or is the store of a global table, so it is left out
    private static void collectLocalOnlyStores(TopologyDefinition definition, TopologyBuildContext context, Set<String> localOnlyStores) {
        final var streamJoinStores = new HashSet<String>();
        collectStreamJoinStores(definition, streamJoinStores);
        final var tableStores = context.tableStores().keySet();
        definition.stateStores().forEach((name, store) -> {
            if (!store.logging() && store.persistent() && !streamJoinStores.contains(name) && !tableStores.contains(name)) localOnlyStores.add(name);
        });
    }

    // Only this optimization moves steps behind a repartition topic
    private boolean mergesRepartitionTopics() {
        return hasOptimization(StreamsConfig.MERGE_REPARTITION_TOPICS);
    }

    private boolean reusesTableSourceTopics() {
        return hasOptimization(StreamsConfig.REUSE_KTABLE_SOURCE_TOPICS);
    }

    // Parsed as Kafka Streams does when it builds the topology
    private boolean hasOptimization(String name) {
        final var config = optimization.getProperty(StreamsConfig.TOPOLOGY_OPTIMIZATION_CONFIG);
        return config != null && StreamsConfig.verifyTopologyOptimizationConfigs(config).contains(name);
    }

    private static void addDualStoreNames(DualStoreOperation operation, Set<String> names) {
        if (operation.thisJoinStore() != null) names.add(operation.thisJoinStore().name());
        if (operation.otherJoinStore() != null) names.add(operation.otherJoinStore().name());
    }
}
