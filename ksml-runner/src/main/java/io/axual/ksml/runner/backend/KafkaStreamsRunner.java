package io.axual.ksml.runner.backend;

/*-
 * ========================LICENSE_START=================================
 * KSML Runner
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


import io.axual.ksml.TopologyGenerator;
import io.axual.ksml.TopologyGenerator.GeneratedTableStore;
import io.axual.ksml.client.resolving.ResolvingClientConfig;
import io.axual.ksml.client.resolving.TopicResolver;
import io.axual.ksml.definition.StateStoreDefinition;
import io.axual.ksml.exception.ExecutionException;
import io.axual.ksml.exception.TopologyException;
import io.axual.ksml.execution.ExecutionContext;
import io.axual.ksml.execution.ExecutionErrorHandler;
import io.axual.ksml.generator.InternalTopics;
import io.axual.ksml.generator.TopologyDefinition;
import io.axual.ksml.metric.KsmlMetricsReporter;
import io.axual.ksml.metric.KsmlTagEnricher;
import io.axual.ksml.metric.ProcessorNodeLabels;
import io.axual.ksml.python.PythonContextConfig;
import io.axual.ksml.runner.config.ApplicationServerConfig;
import io.axual.ksml.runner.exception.RunnerException;
import io.axual.ksml.runner.prometheus.StreamsMetricLabels;
import io.axual.ksml.runner.streams.KSMLClientSupplier;
import io.axual.ksml.store.StoreUpgrade;
import io.axual.ksml.store.StoreUpgrade.SharedJoinStore;
import io.axual.utils.headers.cleaning.AxualHeaderCleaningInterceptor;
import lombok.Builder;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.utils.Utils;
import org.apache.kafka.streams.CloseOptions;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.TopologyConfig;
import org.apache.kafka.streams.TopologyDescription;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.state.BuiltInDslStoreSuppliers;
import org.apache.kafka.streams.state.DslStoreSuppliers;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiFunction;
import java.util.function.Function;

/**
 * Implementation of the Runner interface that manages Kafka Streams applications.
 *
 * <p>This class is responsible for:</p>
 * <ul>
 *     <li>Creating and configuring Kafka Streams applications</li>
 *     <li>Managing the lifecycle (start, run, stop) of Kafka Streams applications</li>
 *     <li>Handling state transitions and error scenarios</li>
 *     <li>Adding cleanup interceptors to consumer configurations</li>
 *     <li>Providing metrics reporting</li>
 * </ul>
 *
 * <p>The runner creates a Kafka Streams instance based on the provided configuration,
 * sets up appropriate error handlers and state listeners, and manages the application's
 * lifecycle through the Runner interface methods.</p>
 */
@Slf4j
public class KafkaStreamsRunner implements Runner, AutoCloseable {
    /**
     * Maximum time to close Kafka Streams, including the final commit. With the 5 s shutdown hook
     * margin the total is 25 s, which fits the default Kubernetes termination grace period of 30 s.
     */
    public static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(20);
    // The limit of Kafka's own topic name check (org.apache.kafka.common.internals.Topic)
    private static final int MAX_TOPIC_NAME_LENGTH = 249;

    @Getter
    private final KafkaStreams kafkaStreams;
    // Holds the Python contexts that the topology runs in, closed after Kafka Streams; null without a generated topology
    private final TopologyGenerator topologyGenerator;
    // For the application_id label of the metrics of Kafka Streams, see metricLabels()
    private final String streamsApplicationId;
    private final String streamsClientId;
    private final AtomicBoolean stopRunning = new AtomicBoolean(false);
    // Default sleep durations that can be overridden in tests
    private long startupSleepMs = 1000;
    private long pollingSleepMs = 200;

    /**
     * Configuration record for the KafkaStreamsRunner.
     *
     * @param definitions         Map of topology definitions to be used in the Kafka Streams application
     * @param storageDirectory    Directory where Kafka Streams will store its state
     * @param appServer           Configuration for the application server (used for interactive queries)
     * @param kafkaConfig         Kafka configuration properties
     * @param pythonContextConfig Configuration for the Python execution context
     * @param allowUnusedKsml1State Whether to start without the KSML 1.x state that no store of the topology uses
     * @param skipMigrationChecks Whether to skip the migration checks (C1, C2, C3) and write the marker of the migration
     * @param startupChecksTimeout The time from the start of KSML to the end of the startup checks, or null for the default
     */
    @Builder
    public record Config(Map<String, TopologyDefinition> definitions,
                         String storageDirectory,
                         ApplicationServerConfig appServer,
                         Map<String, String> kafkaConfig,
                         PythonContextConfig pythonContextConfig,
                         boolean allowUnusedKsml1State,
                         boolean skipMigrationChecks,
                         Duration startupChecksTimeout) {
        public Config(
                final Map<String, TopologyDefinition> definitions,
                final String storageDirectory,
                final ApplicationServerConfig appServer,
                final Map<String, String> kafkaConfig,
                final PythonContextConfig pythonContextConfig,
                final boolean allowUnusedKsml1State,
                final boolean skipMigrationChecks,
                final Duration startupChecksTimeout) {
            this.definitions = definitions;
            this.storageDirectory = storageDirectory;
            this.appServer = appServer;

            var processedKafkaConfig = new HashMap<>(kafkaConfig);
            // Check if a resolving client is required
            if (ResolvingClientConfig.configRequiresResolving(processedKafkaConfig)) {
                log.info("Using resolving Kafka clients");
                processedKafkaConfig.put(StreamsConfig.DEFAULT_CLIENT_SUPPLIER_CONFIG, KSMLClientSupplier.class.getCanonicalName());
            }
            this.kafkaConfig = processedKafkaConfig;
            this.pythonContextConfig = pythonContextConfig;
            this.allowUnusedKsml1State = allowUnusedKsml1State;
            this.skipMigrationChecks = skipMigrationChecks;
            this.startupChecksTimeout = startupChecksTimeout != null ? startupChecksTimeout : StartupDeadline.LIMIT;
        }
    }

    /**
     * Creates a new KafkaStreamsRunner with the provided configuration.
     *
     * @param config The configuration for the Kafka Streams application
     */
    public KafkaStreamsRunner(Config config) {
        this(config, KafkaStreams::new, StartupChecks.Setup.kafka(config.startupChecksTimeout()));
    }

    /**
     * Package private constructor that allows tests to inject factories for creating KafkaStreams instances, and the
     * Kafka clients and the deadline of the startup checks.
     *
     * @param config              The configuration for the Kafka Streams application
     * @param kafkaStreamsFactory Factory function for creating KafkaStreams instances
     * @param startup             The Kafka clients and the deadline of the startup checks
     */
    KafkaStreamsRunner(Config config, BiFunction<Topology, Properties, KafkaStreams> kafkaStreamsFactory, StartupChecks.Setup startup) {
        log.info("Constructing Kafka Backend");

        final var streamsProps = getStreamsConfig(config.kafkaConfig, config.storageDirectory, config.appServer);
        streamsApplicationId = (String) streamsProps.get(StreamsConfig.APPLICATION_ID_CONFIG);
        streamsClientId = clientId(streamsProps);

        final var defaultAppId = "ksmlApplicationId";
        final var applicationId = config.kafkaConfig != null ? config.kafkaConfig.getOrDefault(StreamsConfig.APPLICATION_ID_CONFIG, defaultAppId) : defaultAppId;

        final var streamsConfig = new StreamsConfig(streamsProps);
        final var topologyConfig = new TopologyConfig(streamsConfig);
        final var streamsBuilder = new StreamsBuilder(topologyConfig);
        var optimize = streamsProps.getOrDefault(StreamsConfig.TOPOLOGY_OPTIMIZATION_CONFIG, StreamsConfig.OPTIMIZE);
        topologyGenerator = new TopologyGenerator(applicationId, (String) optimize, config.pythonContextConfig(), headersStoreFormat(streamsConfig));
        final Topology topology;
        try {
            topology = topologyGenerator.create(streamsBuilder, config.definitions);
            checkGeneratedTableStores(topologyGenerator.generatedTableStores());
            final var internalTopics = new ArrayList<>(topologyGenerator.internalTopics());
            // Every application gets the state topic, also one without internal topics
            internalTopics.add(new InternalTopics.Topic(StartupChecks.stateTopicName(applicationId), "the state topic of KSML"));
            checkInternalTopicNames(internalTopics, config.kafkaConfig);
            final var resolver = topicResolver(config.kafkaConfig);
            new StartupChecks(streamsConfig, applicationId, topologyGenerator, config.allowUnusedKsml1State(), config.skipMigrationChecks(), startup,
                    resolver::resolve).run();
        } catch (RuntimeException e) {
            topologyGenerator.close();
            throw e;
        }
        final var topologyDesc = topology.describe();
        final var ksmlTagEnricher = KsmlTagEnricher.from(topologyDesc, topologyGenerator.processorNodeLabels());
        ExecutionContext.INSTANCE.internalTopicNames().set(resolvedInternalTopicNames(topologyDesc, applicationId, config.kafkaConfig));

        streamsProps.put(StreamsConfig.METRIC_REPORTER_CLASSES_CONFIG,
                "io.axual.ksml.metric.KsmlMetricsReporter," +
                        "org.apache.kafka.common.metrics.JmxReporter");
        streamsProps.put(KsmlMetricsReporter.ENRICHER_INSTANCE_CONFIG, ksmlTagEnricher);

        kafkaStreams = kafkaStreamsFactory.apply(topology, mapToProperties(streamsProps));
        kafkaStreams.setStateListener(this::logStreamsStateChange);
        kafkaStreams.setUncaughtExceptionHandler(ExecutionContext.INSTANCE.errorHandling()::uncaughtException);
    }

    /**
     * Stops the start when Kafka Streams made a store with its own changelog for a table without a {@code store}.
     * The generated store name moves when a table is added, and then the table silently starts empty.
     *
     * @param stores the stores, see {@link TopologyGenerator#generatedTableStores()}
     */
    static void checkGeneratedTableStores(List<GeneratedTableStore> stores) {
        if (stores.isEmpty()) return;
        final var topics = stores.stream().map(GeneratedTableStore::topic).distinct().sorted().toList();
        final var names = stores.stream().map(GeneratedTableStore::store).distinct().sorted().toList();
        throw new TopologyException("The tables on topics " + topics + " need a store for a join or groupBy. "
                + "With topology.optimization: none, Kafka Streams gives them a store with a generated name " + names
                + " and its own changelog, and this name can change. Add store: {type: keyValue} to each of these tables.");
    }

    /**
     * Checks that every internal topic name fits in a Kafka topic name, with the prefix that the Axual topic pattern
     * adds. Kafka Streams checks the names without the prefix, and only when it sets up the topics; the
     * broker rejects a name that is too long with the prefix, without pointing to the step.
     *
     * @param topics      the internal topics of the topology, see {@link TopologyGenerator#internalTopics()}
     * @param kafkaConfig the Kafka configuration, with the topic pattern if there is one
     */
    static void checkInternalTopicNames(Collection<InternalTopics.Topic> topics, Map<String, String> kafkaConfig) {
        final var resolver = topicResolver(kafkaConfig);
        final var tooLong = new ArrayList<String>();
        for (final var topic : topics) {
            final var resolved = resolver.resolve(topic.name());
            if (resolved.length() > MAX_TOPIC_NAME_LENGTH) {
                tooLong.add(resolved + " (" + resolved.length() + " characters) of " + topic.origin());
            }
        }
        if (!tooLong.isEmpty()) {
            throw new TopologyException("Internal topic names may have at most " + MAX_TOPIC_NAME_LENGTH + " characters."
                    + " Set a shorter name: on the step, or a shorter store name: " + String.join(", ", tooLong));
        }
    }

    /**
     * Gives the names that Kafka Streams passes to the serdes of internal topics and state stores, resolved with the
     * Axual topic pattern as the serdes see them. Serdes use this list to call no schema registry for these topics.
     *
     * @param description   the description of the built topology
     * @param applicationId the application id
     * @param kafkaConfig   the Kafka configuration, with the topic pattern if there is one
     * @return the resolved names
     */
    static Set<String> resolvedInternalTopicNames(TopologyDescription description, String applicationId, Map<String, String> kafkaConfig) {
        final var resolver = topicResolver(kafkaConfig);
        final var result = new TreeSet<String>();
        InternalTopics.serdeNamesOf(description, applicationId).forEach(name -> result.add(resolver.resolve(name)));
        return result;
    }

    private static TopicResolver topicResolver(Map<String, String> kafkaConfig) {
        final var resolvingConfig = new HashMap<String, Object>(kafkaConfig != null ? kafkaConfig : Map.of());
        ResolvingClientConfig.replaceDeprecatedConfigKeys(resolvingConfig);
        return new ResolvingClientConfig(resolvingConfig).topicResolver();
    }

    /**
     * Checks the state that KSML 1.x left, local and in changelog topics, before Kafka Streams opens it. Changes
     * nothing: the result says which state would be lost, and what {@link StoreUpgrade#apply} changes when every
     * startup check passed. This happens once per application state directory. On every start it also warns about the
     * internal topics of the application that no step uses.
     *
     * @param streamsConfig         the validated Kafka Streams configuration, with the state directory
     * @param applicationId         the application id, which names the state directory of the application
     * @param stores                the stores to check, see {@link TopologyGenerator#upgradeCheckedStores()}
     * @param pythonStores          the stores built for Python functions
     * @param sharedJoinStores      the shared stores of stream-stream left and outer joins
     * @param topology              the names of the topology, see {@link TopologyGenerator#upgradeTopologyNames()}
     * @param allowUnusedKsml1State whether to start without the KSML 1.x state that no store of the topology uses
     * @param topics                the topics of the cluster, without the prefix of the topic pattern
     * @return the problems, and what to change when the start goes on
     */
    @SuppressWarnings("java:S107") // The lists of the topology generator, and the settings of the check
    static StoreUpgrade.Result checkKsml1StoreState(StreamsConfig streamsConfig, String applicationId,
                                                    Collection<? extends StateStoreDefinition> stores,
                                                    Collection<? extends StateStoreDefinition> pythonStores,
                                                    Collection<SharedJoinStore> sharedJoinStores,
                                                    StoreUpgrade.TopologyNames topology,
                                                    boolean allowUnusedKsml1State,
                                                    Collection<String> topics) {
        final var settings = new StoreUpgrade.Settings(wipesTasks(streamsConfig), dslStoresInMemory(streamsConfig), allowUnusedKsml1State, topics);
        return StoreUpgrade.check(Path.of(streamsConfig.getString(StreamsConfig.STATE_DIR_CONFIG), applicationId), stores, pythonStores, sharedJoinStores, topology, settings);
    }

    /**
     * Lists the topics of the cluster once for all startup checks, without the prefix of the topic pattern, within the
     * time that is left of the startup checks. Every start of every application stops when it can't: C2 can't know
     * the topics that no step reads, and KSML can't know whether the state topic exists.
     *
     * @param streamsConfig the validated Kafka Streams configuration
     * @param adminFactory  creates the admin client
     * @param deadline      the deadline of the startup checks
     * @return the names of the topics that the application may describe
     */
    static Collection<String> listTopics(StreamsConfig streamsConfig, Function<StreamsConfig, Admin> adminFactory, StartupDeadline deadline) {
        try (final var admin = adminFactory.apply(streamsConfig)) {
            final var timeLeft = deadline.remaining().toMillis();
            return admin.listTopics().names().get(timeLeft, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw listTopicsFailed(e);
        } catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException | KafkaException e) {
            throw listTopicsFailed(e);
        }
    }

    private static ExecutionException listTopicsFailed(Exception cause) {
        // The future wraps the error of the admin client
        final var reason = cause instanceof java.util.concurrent.ExecutionException && cause.getCause() != null ? cause.getCause() : cause;
        final var message = reason instanceof java.util.concurrent.TimeoutException ? "no answer within the time of the startup checks" : reason.getMessage();
        return new ExecutionException("Could not list the topics of the cluster: " + message, cause);
    }

    // The client id of the clients of the startup checks
    private static String checkClientId(StreamsConfig streamsConfig) {
        return streamsConfig.getString(StreamsConfig.APPLICATION_ID_CONFIG) + "-ksml-upgrade-check";
    }

    /**
     * Creates the admin client of the startup checks, with the client supplier and the admin configuration that
     * Kafka Streams uses, so it has the same security settings and topic pattern.
     *
     * @param streamsConfig the validated Kafka Streams configuration
     * @return the admin client
     */
    static Admin createAdmin(StreamsConfig streamsConfig) {
        final var clientId = checkClientId(streamsConfig);
        return streamsConfig.getKafkaClientSupplier().getAdmin(streamsConfig.getAdminConfigs(clientId));
    }

    /**
     * The consumer of the startup checks: the restore consumer settings of Kafka Streams (no group, no commits),
     * {@code read_committed}, and no topic creation.
     *
     * @param streamsConfig the validated Kafka Streams configuration
     * @return the consumer
     */
    static Consumer<byte[], byte[]> createConsumer(StreamsConfig streamsConfig) {
        final var clientId = checkClientId(streamsConfig);
        final var configs = streamsConfig.getRestoreConsumerConfigs(clientId);
        configs.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, IsolationLevel.READ_COMMITTED.toString());
        configs.put(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, false);
        return streamsConfig.getKafkaClientSupplier().getRestoreConsumer(configs);
    }

    /**
     * Creates the byte array producer of the startup checks, with the client supplier and the producer settings that
     * Kafka Streams uses. It writes with {@code acks=all}, so a producer setting of the team can't weaken it.
     *
     * @param streamsConfig the validated Kafka Streams configuration
     * @return the producer
     */
    static Producer<byte[], byte[]> createProducer(StreamsConfig streamsConfig) {
        final var clientId = checkClientId(streamsConfig);
        final var configs = checkProducerConfigs(streamsConfig, clientId);
        configs.put(ProducerConfig.ACKS_CONFIG, "all");
        return streamsConfig.getKafkaClientSupplier().getProducer(configs);
    }

    // The producer settings of Kafka Streams for a producer of the startup checks. send() waits for the metadata of the
    // topic outside the time limit of a write, so it may block for at most WRITE_TIME. The writes don't flush, so they send
    // at once, also when the team sets a long linger.ms
    static Map<String, Object> checkProducerConfigs(StreamsConfig streamsConfig, String clientId) {
        final var configs = streamsConfig.getProducerConfigs(clientId);
        configs.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, KafkaStateTopic.WRITE_TIME.toMillis());
        configs.put(ProducerConfig.LINGER_MS_CONFIG, 0);
        return configs;
    }

    /**
     * Creates the Kafka side of the Protobuf descriptor check, with the client supplier and the settings that Kafka
     * Streams uses: the same security settings and topic pattern, and for a new topic the replication factor and the
     * {@code topic.} settings of internal topics.
     *
     * @param streamsConfig the validated Kafka Streams configuration
     * @param deadline      the deadline of the startup checks
     * @return the Kafka side of the check
     */
    static ProtobufDescriptorTopicCheck.DescriptorTopic createDescriptorTopic(StreamsConfig streamsConfig, StartupDeadline deadline) {
        final var clientId = streamsConfig.getString(StreamsConfig.APPLICATION_ID_CONFIG) + "-ksml-descriptor-check";
        final var supplier = streamsConfig.getKafkaClientSupplier();
        return new KafkaDescriptorTopic(
                () -> supplier.getAdmin(streamsConfig.getAdminConfigs(clientId)),
                () -> supplier.getRestoreConsumer(streamsConfig.getRestoreConsumerConfigs(clientId)),
                () -> supplier.getProducer(checkProducerConfigs(streamsConfig, clientId)),
                descriptorTopicSettings(streamsConfig), deadline);
    }

    /**
     * The settings of a new descriptor topic: the replication factor of internal topics, or the broker default for
     * {@code -1}, and the {@code topic.} settings without their prefix.
     *
     * @param streamsConfig the validated Kafka Streams configuration
     * @return the settings
     */
    static KafkaDescriptorTopic.TopicSettings descriptorTopicSettings(StreamsConfig streamsConfig) {
        final int replicationFactor = streamsConfig.getInt(StreamsConfig.REPLICATION_FACTOR_CONFIG);
        final var topicConfigs = new HashMap<String, String>();
        streamsConfig.originalsWithPrefix(StreamsConfig.TOPIC_PREFIX).forEach((key, value) -> {
            if (value != null) topicConfigs.put(key, value.toString());
        });
        return new KafkaDescriptorTopic.TopicSettings(
                replicationFactor > 0 ? Optional.of((short) replicationFactor) : Optional.empty(), topicConfigs);
    }

    /**
     * Whether the stores that Kafka Streams chooses the type of, such as the generated stores of steps without
     * {@code store}, are in-memory. Kafka Streams decides it the same way: {@code dsl.store.suppliers.class}, or the
     * older {@code default.dsl.store} when only that one is set. A custom supplier class counts as persistent.
     *
     * @param streamsConfig the validated Kafka Streams configuration
     * @return {@code true} when these stores are in-memory
     */
    static boolean dslStoresInMemory(StreamsConfig streamsConfig) {
        final var suppliers = new TopologyConfig(streamsConfig).resolveDslStoreSuppliers()
                .orElseGet(() -> streamsConfig.getConfiguredInstance(StreamsConfig.DSL_STORE_SUPPLIERS_CLASS_CONFIG, DslStoreSuppliers.class, streamsConfig.originals()));
        // default.dsl.store resolves to Materialized.StoreType, which also implements DslStoreSuppliers
        return suppliers instanceof BuiltInDslStoreSuppliers.InMemoryDslStoreSuppliers || suppliers == Materialized.StoreType.IN_MEMORY;
    }

    /**
     * Whether Kafka Streams deletes a whole task when a logged store in it has local state but no changelog offset.
     * It does with exactly-once processing, unless transactional state stores keep uncommitted data out of the stores.
     *
     * @param streamsConfig the validated Kafka Streams configuration
     * @return {@code true} when Kafka Streams wipes such a task
     */
    static boolean wipesTasks(StreamsConfig streamsConfig) {
        return !StreamsConfig.AT_LEAST_ONCE.equals(streamsConfig.getString(StreamsConfig.PROCESSING_GUARANTEE_CONFIG))
                && !streamsConfig.getBoolean(StreamsConfig.TRANSACTIONAL_STATE_STORES_CONFIG);
    }

    /**
     * Whether declared stores are built in the headers-aware format, as {@code dsl.store.format: HEADERS} asks for.
     *
     * @param streamsConfig the validated Kafka Streams configuration
     * @return {@code true} for the headers-aware format
     */
    static boolean headersStoreFormat(StreamsConfig streamsConfig) {
        // The same check that Kafka Streams makes; StreamsConfig already validated the value
        return StreamsConfig.DSL_STORE_FORMAT_HEADERS.equalsIgnoreCase(streamsConfig.getString(StreamsConfig.DSL_STORE_FORMAT_CONFIG));
    }

    /**
     * Logs state changes in the Kafka Streams application.
     * This method is used as a state listener for the Kafka Streams instance.
     *
     * @param newState The new state of the Kafka Streams application
     * @param oldState The previous state of the Kafka Streams application
     */
    private void logStreamsStateChange(KafkaStreams.State newState, KafkaStreams.State oldState) {
        log.info("Pipeline processing state change. Moving from old state '{}' to new state '{}'", oldState, newState);
    }

    private static final String CLEANUP_INTERCEPTOR_CLASS_NAME = AxualHeaderCleaningInterceptor.class.getCanonicalName();

    /**
     * Adds the AxualHeaderCleaningInterceptor to the consumer interceptor configuration.
     * This method is package-private for testability.
     *
     * <p>The cleanup interceptor is added as the first interceptor in the chain if it's not already present.</p>
     * <ul>
     *     <li>For the plain consumer ({@code CONSUMER_PREFIX}), the interceptor is always added if {@code addConfigIfMissing} is true.</li>
     *     <li>For other consumers ({@code MAIN_CONSUMER_PREFIX}, {@code RESTORE_CONSUMER_PREFIX}, {@code GLOBAL_CONSUMER_PREFIX}),
     *     the interceptor is only added if the configuration already exists.</li>
     * </ul>
     *
     * @param configPrefix       The configuration prefix for the consumer (e.g., {@code consumer.}, {@code main.consumer.}, etc.)
     * @param configs            The configuration map to modify
     * @param addConfigIfMissing Whether to add the interceptor configuration if it doesn't exist
     */
    void addCleanupInterceptor(String configPrefix, Map<String, Object> configs, boolean addConfigIfMissing) {
        final var configName = configPrefix + ConsumerConfig.INTERCEPTOR_CLASSES_CONFIG;
        if (!configs.containsKey(configName) && !addConfigIfMissing) {
            return;
        }

        var interceptorClasses = new LinkedList<String>();

        // Get existing interceptors if any
        final var configValue = configs.get(configName);
        if (configValue != null) {
            var parsedValue = ConfigDef.parseType(configName, configValue, ConfigDef.Type.LIST);
            if (parsedValue instanceof List<?> rawInterceptors) {
                // add list items
                for (Object rawInterceptor : rawInterceptors) {
                    if (rawInterceptor instanceof String interceptorClassName) {
                        interceptorClasses.add(interceptorClassName);
                    } else if (rawInterceptor instanceof Class<?> clazz) {
                        interceptorClasses.add(clazz.getCanonicalName());
                    }
                }
            }
        }

        // Add the cleanup interceptor if not already present
        if (!interceptorClasses.contains(CLEANUP_INTERCEPTOR_CLASS_NAME)) {
            // Add the cleanup interceptor as first interceptor
            interceptorClasses.addFirst(CLEANUP_INTERCEPTOR_CLASS_NAME);
        }

        configs.put(configName, String.join(",", interceptorClasses));
    }

    /**
     * Package-private constructor specifically for testing.
     * Creates a KafkaStreamsRunner with a dummy topology and the provided tag enricher.
     *
     * @param config              The configuration for the Kafka Streams application
     * @param kafkaStreamsFactory Factory function for creating KafkaStreams instances
     * @param tagEnricher         The tag enricher to use for metrics
     */
    KafkaStreamsRunner(Config config, BiFunction<Topology, Properties, KafkaStreams> kafkaStreamsFactory, KsmlTagEnricher tagEnricher) {
        this(config, kafkaStreamsFactory, tagEnricher, null);
    }

    /** Like the test constructor above, with a topology generator that the runner closes after Kafka Streams. */
    KafkaStreamsRunner(Config config, BiFunction<Topology, Properties, KafkaStreams> kafkaStreamsFactory, KsmlTagEnricher tagEnricher, TopologyGenerator topologyGenerator) {
        log.info("Constructing Kafka Backend (test mode)");
        this.topologyGenerator = topologyGenerator;

        final var streamsProps = getStreamsConfig(config.kafkaConfig, config.storageDirectory, config.appServer);
        streamsApplicationId = (String) streamsProps.get(StreamsConfig.APPLICATION_ID_CONFIG);
        streamsClientId = clientId(streamsProps);

        streamsProps.put(StreamsConfig.METRIC_REPORTER_CLASSES_CONFIG,
                "io.axual.ksml.metric.KsmlMetricsReporter," +
                        "org.apache.kafka.common.metrics.JmxReporter");
        streamsProps.put(KsmlMetricsReporter.ENRICHER_INSTANCE_CONFIG, tagEnricher);

        // Create a dummy topology for testing
        Topology dummyTopology = new Topology();

        kafkaStreams = kafkaStreamsFactory.apply(dummyTopology, mapToProperties(streamsProps));
        kafkaStreams.setStateListener(this::logStreamsStateChange);
        kafkaStreams.setUncaughtExceptionHandler(ExecutionContext.INSTANCE.errorHandling()::uncaughtException);
    }

    /**
     * Creates a configuration map for Kafka Streams with appropriate settings.
     * This method is package-private for testability.
     *
     * <p>The method:</p>
     * <ul>
     *     <li>Copies the initial configuration if provided</li>
     *     <li>Sets default values for optimization if not explicitly configured</li>
     *     <li>Sets exception handlers for deserialization, processing and production errors</li>
     *     <li>Adds cleanup interceptors to all consumer configurations</li>
     *     <li>Sets the state directory for Kafka Streams, and warns when the Kafka config sets another one</li>
     *     <li>Configures the application server if enabled</li>
     * </ul>
     *
     * @param initialConfigs   Initial configuration map (can be {@code null})
     * @param storageDirectory Directory where Kafka Streams will store its state
     * @param appServer        Configuration for the application server (used for interactive queries)
     * @return A map with the complete Kafka Streams configuration
     */
    Map<String, Object> getStreamsConfig(Map<String, String> initialConfigs, String storageDirectory, ApplicationServerConfig appServer) {
        final Map<String, Object> result = initialConfigs != null ? new HashMap<>(initialConfigs) : new HashMap<>();
        // Set default value if not explicitly configured
        result.putIfAbsent(StreamsConfig.TOPOLOGY_OPTIMIZATION_CONFIG, StreamsConfig.OPTIMIZE);

        // KSML handles these errors as set in ksml.errorHandling, so these values replace any in the kafka config
        for (final var handlerConfig : List.of(StreamsConfig.DESERIALIZATION_EXCEPTION_HANDLER_CLASS_CONFIG,
                StreamsConfig.PROCESSING_EXCEPTION_HANDLER_CLASS_CONFIG,
                StreamsConfig.PRODUCTION_EXCEPTION_HANDLER_CLASS_CONFIG)) {
            final var configured = result.put(handlerConfig, ExecutionErrorHandler.class);
            if (configured != null && !configured.equals(ExecutionErrorHandler.class) && !configured.equals(ExecutionErrorHandler.class.getName())) {
                log.warn("Ignoring {} '{}' in the kafka config: KSML handles these errors as set in ksml.errorHandling",
                        handlerConfig, configured);
            }
        }

        // Make sure that all consumers have an interceptor configuration
        addCleanupInterceptor(StreamsConfig.CONSUMER_PREFIX, result, true);
        addCleanupInterceptor(StreamsConfig.MAIN_CONSUMER_PREFIX, result, false);
        addCleanupInterceptor(StreamsConfig.RESTORE_CONSUMER_PREFIX, result, false);
        addCleanupInterceptor(StreamsConfig.GLOBAL_CONSUMER_PREFIX, result, false);

        // ksml.storageDirectory wins over a state.dir in the Kafka config, so say so instead of ignoring it silently
        final var configuredStateDir = result.get(StreamsConfig.STATE_DIR_CONFIG);
        if (configuredStateDir != null && !configuredStateDir.equals(storageDirectory)) {
            log.warn("Ignoring {} '{}' in the kafka config: Kafka Streams state is kept in ksml.storageDirectory '{}'",
                    StreamsConfig.STATE_DIR_CONFIG, configuredStateDir, storageDirectory);
        }
        result.put(StreamsConfig.STATE_DIR_CONFIG, storageDirectory);
        if (appServer != null && appServer.enabled()) {
            result.put(StreamsConfig.APPLICATION_SERVER_CONFIG, appServer.getApplicationServer());
        }

        return result;
    }

    /**
     * Converts a Map to a Properties object.
     *
     * @param configs The map to convert
     * @return A Properties object containing all entries from the map
     */
    private Properties mapToProperties(Map<String, Object> configs) {
        final var result = new Properties();
        result.putAll(configs);
        return result;
    }

    /** The namespace and pipeline of the processor nodes of the topology, for the labels of their metrics. */
    public ProcessorNodeLabels processorNodeLabels() {
        return topologyGenerator != null ? topologyGenerator.processorNodeLabels() : ProcessorNodeLabels.EMPTY;
    }

    /** The labels that the Prometheus export adds to the metrics of Kafka Streams. */
    public StreamsMetricLabels metricLabels() {
        return new StreamsMetricLabels(streamsApplicationId, streamsClientId, processorNodeLabels());
    }

    // The client.id, or null when it is not set, so Kafka Streams names its clients after the application.id
    public static String clientId(Map<String, ?> streamsProps) {
        final var clientId = (String) streamsProps.get(StreamsConfig.CLIENT_ID_CONFIG);
        return clientId != null && !clientId.isEmpty() ? clientId : null;
    }

    /**
     * Maps the Kafka Streams state to the Runner state.
     *
     * @return The current state of the runner
     */
    @Override
    public State getState() {
        return switch (kafkaStreams.state()) {
            case CREATED -> State.CREATED;
            case REBALANCING -> State.STARTING;
            case RUNNING -> State.STARTED;
            case PENDING_SHUTDOWN -> State.STOPPING;
            case NOT_RUNNING -> State.STOPPED;
            case PENDING_ERROR, ERROR -> State.FAILED;
        };
    }

    /**
     * Starts the Kafka Streams application and monitors its state.
     * This method blocks until the application is stopped or fails.
     *
     * <p>The method:</p>
     * <ul>
     *     <li>Starts the Kafka Streams application</li>
     *     <li>Waits for a short period to allow asynchronous startup</li>
     *     <li>Continuously monitors the application state</li>
     *     <li>Closes the application when stopped or failed, waiting at most {@link #CLOSE_TIMEOUT}</li>
     *     <li>Then closes the Python contexts of the topology, when Kafka Streams closed in time</li>
     *     <li>Throws an exception if the application fails</li>
     * </ul>
     */
    @Override
    public void run() {
        log.info("Starting Kafka Streams backend");
        // Checked before close(), so the result does not depend on the state after close()
        var failed = false;
        try {
            kafkaStreams.start();
            // Allow Kafka Streams to start up asynchronously
            Utils.sleep(startupSleepMs);

            // While we need to keep running, wait and check for failure state
            while (isRunning() && !stopRunning.get()) {
                Utils.sleep(pollingSleepMs);
            }
        } finally {
            failed = getState() == State.FAILED;
            if (isRunning()) {
                log.info("Stopping Kafka Streams");
            } else if (failed) {
                log.info("Kafka Streams failed, closing it");
            } else {
                log.info("Kafka Streams has stopped");
            }
            // Always close, also in ERROR: a failed client still holds resources and threads
            if (kafkaStreams.close(CloseOptions.timeout(CLOSE_TIMEOUT))) {
                closeTopologyGenerator();
            } else {
                // Stream threads may still run Python functions, and a Python context in use can't be closed
                log.warn("Kafka Streams did not close within {}, so its Python contexts stay open until the process exits", CLOSE_TIMEOUT);
            }
        }
        if (failed) {
            throw new RunnerException("Kafka Streams is in a failed state");
        }
    }

    // Frees the Python contexts of the topology. A failure here must not hide the result of the run
    private void closeTopologyGenerator() {
        if (topologyGenerator == null) return;
        try {
            topologyGenerator.close();
        } catch (RuntimeException e) {
            log.warn("Could not close the Python contexts of the topology", e);
        }
    }

    /**
     * Sets the sleep durations used in the run method.
     * This method is package-private and intended for testing to reduce wait times.
     *
     * @param startupSleepMs Time to sleep after starting Kafka Streams to allow asynchronous startup
     * @param pollingSleepMs Time to sleep between state checks while running
     */
    void setSleepDurations(long startupSleepMs, long pollingSleepMs) {
        this.startupSleepMs = startupSleepMs;
        this.pollingSleepMs = pollingSleepMs;
    }

    /**
     * Signals the runner to stop.
     * This method sets a flag that will cause the run method to exit its monitoring loop.
     */
    @Override
    public void stop() {
        stopRunning.set(true);
    }

    @Override
    public void close() {
        // Nothing to do
    }
}
