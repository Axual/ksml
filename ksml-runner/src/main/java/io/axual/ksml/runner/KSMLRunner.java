package io.axual.ksml.runner;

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

import com.fasterxml.jackson.annotation.JsonProperty;
import com.github.victools.jsonschema.generator.FieldScope;
import com.github.victools.jsonschema.generator.Option;
import com.github.victools.jsonschema.generator.OptionPreset;
import com.github.victools.jsonschema.generator.SchemaGenerator;
import com.github.victools.jsonschema.generator.SchemaGeneratorConfigBuilder;
import com.github.victools.jsonschema.generator.SchemaVersion;
import com.github.victools.jsonschema.module.jackson.JacksonOption;
import com.github.victools.jsonschema.module.jackson.JacksonSchemaModule;
import com.github.victools.jsonschema.module.jakarta.validation.JakartaValidationModule;
import com.github.victools.jsonschema.module.jakarta.validation.JakartaValidationOption;
import io.axual.ksml.client.resolving.ResolvingClientConfig;
import io.axual.ksml.client.serde.ResolvingDeserializer;
import io.axual.ksml.client.serde.ResolvingSerializer;
import io.axual.ksml.data.exception.BaseException;
import io.axual.ksml.data.exception.DataException;
import io.axual.ksml.data.mapper.DataObjectFlattener;
import io.axual.ksml.data.mapper.DataTypeFlattener;
import io.axual.ksml.data.notation.NotationContext;
import io.axual.ksml.data.notation.NotationSettings;
import io.axual.ksml.data.notation.avro.AvroNotation;
import io.axual.ksml.data.notation.avro.confluent.ConfluentAvroNotationProvider;
import io.axual.ksml.data.notation.json.JsonSchemaMapper;
import io.axual.ksml.definition.parser.TopologyDefinitionParser;
import io.axual.ksml.execution.ErrorHandler;
import io.axual.ksml.execution.ExecutionContext;
import io.axual.ksml.execution.FatalError;
import io.axual.ksml.generator.TopologyDefinition;
import io.axual.ksml.metric.Metrics;
import io.axual.ksml.metric.ProcessorNodeLabels;
import io.axual.ksml.parser.ParseNode;
import io.axual.ksml.python.PythonContext;
import io.axual.ksml.rest.server.ComponentState;
import io.axual.ksml.rest.server.KsmlQuerier;
import io.axual.ksml.rest.server.RestServer;
import io.axual.ksml.runner.backend.KafkaProducerRunner;
import io.axual.ksml.runner.backend.KafkaStreamsRunner;
import io.axual.ksml.runner.backend.Runner;
import io.axual.ksml.runner.config.ApplicationServerConfig;
import io.axual.ksml.runner.config.ErrorHandlingConfig;
import io.axual.ksml.runner.config.KSMLConfig;
import io.axual.ksml.runner.config.KSMLRunnerConfig;
import io.axual.ksml.runner.config.NotationConfig;
import io.axual.ksml.runner.config.PrometheusConfig;
import io.axual.ksml.runner.config.RunnerConfigMapper;
import io.axual.ksml.runner.config.SchemaRegistryConfig;
import io.axual.ksml.runner.config.internal.KsmlFileOrDefinitionProvider;
import io.axual.ksml.runner.config.internal.KsmlFileOrDefinitionSubTypeResolver;
import io.axual.ksml.runner.config.internal.StringMapDefinitionPropertiesResolver;
import io.axual.ksml.runner.exception.ConfigException;
import io.axual.ksml.runner.notation.MetricsRegistryNotationMetrics;
import io.axual.ksml.runner.notation.NotationFactories;
import io.axual.ksml.runner.prometheus.PrometheusExport;
import io.axual.ksml.runner.prometheus.StreamsMetricLabels;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.utils.Utils;
import org.apache.kafka.streams.KeyQueryMetadata;
import org.apache.kafka.streams.StoreQueryParameters;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.StreamsMetadata;
import org.apache.kafka.streams.state.HostInfo;
import picocli.CommandLine;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;

import java.io.File;
import java.io.PrintWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static picocli.CommandLine.Option.NULL_VALUE;

@Slf4j
public class KSMLRunner {
    private static final String DEFAULT_CONFIG_FILE_SHORT = "ksml-runner.yaml";
    private static final String WRITE_KSML_SCHEMA_ARGUMENT = "--schema";
    private static final String WRITE_KSML_RUNNER_SCHEMA_ARGUMENT = "--runner-schema";
    private static final String WRITE_PYTHON_MODULE_ARGUMENT = "--python-module";
    // The shutdown hook waits slightly longer than the Kafka Streams close itself, so a full close can finish
    private static final Duration SHUTDOWN_HOOK_TIMEOUT = KafkaStreamsRunner.CLOSE_TIMEOUT.plusSeconds(5);
    private static final Duration RUNNER_STARTUP_WAIT = Duration.ofSeconds(2);

    @NoArgsConstructor(access = AccessLevel.PRIVATE)
    @CommandLine.Command(name = "KSML", description = "Load and run KSML streaming pipelines")
    public static class Arguments {
        @CommandLine.Parameters(index = "0", paramLabel = "KSML-RUNNER-CONFIG-PATH", description = "The location of the KSML Runner configuration file", defaultValue = DEFAULT_CONFIG_FILE_SHORT)
        String configFilePath;

        @CommandLine.Option(names = {WRITE_KSML_SCHEMA_ARGUMENT}, description = "Print the KSML Definition schema to the standard out, or to the file provided as argument", arity = "0..1", defaultValue = NULL_VALUE)
        String ksmlSchemaLocation = NULL_VALUE;

        @CommandLine.Option(names = {WRITE_KSML_RUNNER_SCHEMA_ARGUMENT}, description = "Print the KSML Runner configuration schema to the standard out, or to the file provided as argument", arity = "0..1", defaultValue = NULL_VALUE)
        String ksmlRunnerSchemaLocation = NULL_VALUE;

        @CommandLine.Option(names = {WRITE_PYTHON_MODULE_ARGUMENT}, description = "Print the ksml Python module for code completion in an IDE to the standard out, or to the file provided as argument", arity = "0..1", defaultValue = NULL_VALUE)
        String pythonModuleLocation = NULL_VALUE;

        private CommandLine.ParseResult parseResult;

        public File configFile() {
            return new File(configFilePath);
        }

        public boolean shouldPrintKsmlSchema() {
            return parseResult.hasMatchedOption(WRITE_KSML_SCHEMA_ARGUMENT);
        }

        public String ksmlSchemaLocation() {
            // Needed because value can be empty string instead of null
            return StringUtils.isNotBlank(ksmlSchemaLocation) ? ksmlSchemaLocation : null;
        }

        public boolean shouldPrintKsmlRunnerSchema() {
            return parseResult.hasMatchedOption(WRITE_KSML_RUNNER_SCHEMA_ARGUMENT);
        }

        public String ksmlRunnerSchemaLocation() {
            // Needed because value can be empty string instead of null
            return StringUtils.isNotBlank(ksmlRunnerSchemaLocation) ? ksmlRunnerSchemaLocation : null;
        }

        public boolean shouldPrintPythonModule() {
            return parseResult.hasMatchedOption(WRITE_PYTHON_MODULE_ARGUMENT);
        }

        public String pythonModuleLocation() {
            // Needed because value can be empty string instead of null
            return StringUtils.isNotBlank(pythonModuleLocation) ? pythonModuleLocation : null;
        }

        /**
         * Populate this class using the PicoCLI command line library
         *
         * @param args the command line arguments to parse
         * @return A new instance of the Arguments class, populated according to the specifications
         */
        public static Arguments populate(String[] args) {
            var newArgs = new Arguments();
            var cmd = new CommandLine(newArgs);
            newArgs.parseResult = cmd.parseArgs(args);
            return newArgs;
        }
    }

    /**
     * Identifies which error-handling channel a {@link ErrorHandler} is being built for. Only the
     * {@code produce} (serialization) path has a Kafka Streams RETRY response; {@code consume}
     * (deserialization) and {@code process} only support CONTINUE/STOP and must reject
     * {@code retryOnFail} rather than let it crash the Streams thread on first use. Carrying this
     * as an enum (rather than a hand-typed boolean at each call site) means a new call site gets
     * the right answer by construction, and the rejection error can name the offending channel.
     */
    enum ErrorChannel {
        CONSUME("consume", false),
        PRODUCE("produce", true),
        PROCESS("process", false);

        private final String configKey;
        private final boolean retrySupported;

        ErrorChannel(String configKey, boolean retrySupported) {
            this.configKey = configKey;
            this.retrySupported = retrySupported;
        }
    }

    public static void main(String[] args) {
        var cmd = Arguments.populate(args);

        // Printing a schema runs in-process (also from tests), so return without System.exit
        if (shouldExit(cmd)) {
            log.debug("Exiting after printing a schema or the Python module");
            return;
        }

        final var exitCode = run(cmd);
        // Explicit exit, so no remaining non-daemon thread can keep a stopped or failed KSML alive
        System.exit(exitCode);
    }

    /**
     * Loads the configuration and definitions, then runs the producer and/or streams runners until
     * they finish. Extracted from {@code main} so the resulting exit code can be tested without
     * calling {@link System#exit(int)}.
     *
     * @param cmd the parsed command line arguments
     * @return the exit code for the process
     */
    static int run(Arguments cmd) {
        try {
            log.info("Starting {}", determineTitle());

            // Begin loading config file
            final var configFile = cmd.configFile();
            if (!configFile.exists()) {
                log.error("Configuration file '{}' not found", configFile);
                return 1;
            }

            final var config = readConfiguration(configFile);
            final var ksmlConfig = config.getKsmlConfig();
            log.info("Using directories: config: {}, schema: {}, storage: {}", ksmlConfig.configDirectory(), ksmlConfig.schemaDirectory(), ksmlConfig.storageDirectory());

            final var definitions = ksmlConfig.definitions();
            validateDefinitions(definitions);

            // Resolve the config providers once, so all parts of KSML use the same values
            final var kafkaConfig = config.getKafkaConfigMap();
            KsmlInfo.registerKsmlAppInfo(kafkaConfig.get(StreamsConfig.APPLICATION_ID_CONFIG));

            // Start the appserver if needed
            final var restServer = createRestServer(ksmlConfig.applicationServerConfig());

            // Set up the default schema directory
            ExecutionContext.INSTANCE.schemaLibrary().schemaDirectory(ksmlConfig.schemaDirectory());

            // Set up all notations (defaults, configured overrides and the AVRO fallback)
            registerNotations(ksmlConfig, kafkaConfig);

            setupErrorHandling(ksmlConfig.errorHandlingConfig(), kafkaConfig.get(StreamsConfig.ERRORS_DEAD_LETTER_QUEUE_TOPIC_NAME_CONFIG));
            ExecutionContext.INSTANCE.serdeWrapper(serde -> wrapSerde(serde, kafkaConfig));
            final var topicResolver = new ResolvingClientConfig(kafkaConfig).topicResolver();
            ExecutionContext.INSTANCE.topicNameResolver(topicResolver::resolve);

            final var parsedDefinitions = parseDefinitions(definitions);
            final var definitionSplit = splitDefinitions(parsedDefinitions, ksmlConfig.enableProducers(), ksmlConfig.enablePipelines());

            try (final var producer = createProducerRunner(definitionSplit.producers(), kafkaConfig, ksmlConfig);
                 final var streams = createStreamsRunner(definitionSplit.pipelines(), kafkaConfig, ksmlConfig)) {
                    if (producer != null || streams != null) {
                        runRunners(producer, streams, restServer, ksmlConfig.prometheusConfig(), metricLabels(streams, kafkaConfig));
                    }
                }
        } catch (Throwable t) {
            // A runner fails through a CompletableFuture, whose CompletionException only repeats the cause
            final var error = t instanceof CompletionException && t.getCause() != null ? t.getCause() : t;
            // report() logs the error; the exit code makes Docker or Kubernetes restart the process
            FatalError.report(error);
            // The first line is enough here: the full text is in the block above
            log.error("KSML Stopping because of unhandled exception: {}", BaseException.reasonOf(error).lines().findFirst().orElse(""));
            return 1;
        }
        return 0;
    }

    /**
     * Creates and starts the REST server for state-store queries and health checks, or returns
     * {@code null} when the application server is disabled. Extracted from {@code main} for readability.
     *
     * @param appServer the application server configuration
     * @return a started {@link RestServer}, or {@code null} when disabled
     */
    static RestServer createRestServer(ApplicationServerConfig appServer) {
        if (!appServer.enabled()) {
            return null;
        }
        final var hostInfo = new HostInfo(appServer.getHost(), appServer.getPort());
        final var restServer = new RestServer(hostInfo);
        restServer.start();
        return restServer;
    }

    /**
     * Creates a {@link KafkaProducerRunner} for the given producer definitions, or {@code null} when
     * there are none. Extracted from {@code main} for readability.
     *
     * @param producerDefinitions the producer definitions to run
     * @param kafkaConfig         the resolved Kafka configuration
     * @param ksmlConfig          the KSML configuration (for the Python context)
     * @return a producer runner, or {@code null} when there are no producer definitions
     */
    static KafkaProducerRunner createProducerRunner(Map<String, TopologyDefinition> producerDefinitions, Map<String, String> kafkaConfig, KSMLConfig ksmlConfig) {
        if (producerDefinitions.isEmpty()) {
            return null;
        }
        return new KafkaProducerRunner(KafkaProducerRunner.Config.builder()
                .definitions(producerDefinitions)
                .kafkaConfig(kafkaConfig)
                .pythonContextConfig(ksmlConfig.pythonContextConfig())
                .build());
    }

    /**
     * Creates a {@link KafkaStreamsRunner} for the given pipeline definitions, or {@code null} when
     * there are none. Extracted from {@code main} for readability.
     *
     * @param pipelineDefinitions the pipeline definitions to run
     * @param kafkaConfig         the resolved Kafka configuration
     * @param ksmlConfig          the KSML configuration (storage directory, app server, Python context)
     * @return a streams runner, or {@code null} when there are no pipeline definitions
     */
    static KafkaStreamsRunner createStreamsRunner(Map<String, TopologyDefinition> pipelineDefinitions, Map<String, String> kafkaConfig, KSMLConfig ksmlConfig) {
        if (pipelineDefinitions.isEmpty()) {
            return null;
        }
        return new KafkaStreamsRunner(KafkaStreamsRunner.Config.builder()
                .storageDirectory(ksmlConfig.storageDirectory())
                .appServer(ksmlConfig.applicationServerConfig())
                .definitions(pipelineDefinitions)
                .kafkaConfig(kafkaConfig)
                .pythonContextConfig(ksmlConfig.pythonContextConfig())
                .allowUnusedKsml1State(ksmlConfig.allowUnusedKsml1State())
                .build());
    }

    /**
     * The labels that the Prometheus export adds to the metrics of Kafka Streams and its clients. Without pipelines
     * they come from the Kafka configuration, so the producer of {@code producers:} also gets {@code application_id}
     * when {@code client.id} is set.
     *
     * @param streams     the streams runner, or {@code null} when there are no pipelines
     * @param kafkaConfig the Kafka configuration
     */
    static StreamsMetricLabels metricLabels(KafkaStreamsRunner streams, Map<String, String> kafkaConfig) {
        if (streams != null) {
            return streams.metricLabels();
        }
        return new StreamsMetricLabels(kafkaConfig.get(StreamsConfig.APPLICATION_ID_CONFIG), KafkaStreamsRunner.clientId(kafkaConfig), ProcessorNodeLabels.EMPTY);
    }

    /**
     * Runs the producer and/or streams runners to completion: registers a shutdown hook, starts the
     * Prometheus exporter, submits the runners to an executor, wires the REST querier and the
     * cross-stop-on-failure handlers, waits for both to finish and finally cleans everything up.
     * Extracted from {@code main} to keep the orchestration in one cohesive, readable place.
     *
     * @param producer         the producer runner, or {@code null}
     * @param streams          the streams runner, or {@code null}
     * @param restServer       the REST server, or {@code null} when disabled
     * @param prometheusConfig the Prometheus exporter configuration
     * @param metricLabels     the labels that the Prometheus exporter adds, see {@link #metricLabels}
     * @throws Exception when the Prometheus exporter or executor shutdown fails
     */
    static void runRunners(KafkaProducerRunner producer, KafkaStreamsRunner streams, RestServer restServer, PrometheusConfig prometheusConfig, StreamsMetricLabels metricLabels) throws Exception {
        runRunners(producer, streams, restServer, prometheusConfig, metricLabels, RUNNER_STARTUP_WAIT);
    }

    /**
     * Same as {@link #runRunners(KafkaProducerRunner, KafkaStreamsRunner, RestServer, PrometheusConfig, StreamsMetricLabels)},
     * with a configurable wait for the runners to start, so tests do not need to wait.
     */
    static void runRunners(KafkaProducerRunner producer, KafkaStreamsRunner streams, RestServer restServer, PrometheusConfig prometheusConfig, StreamsMetricLabels metricLabels, Duration startupWait) throws Exception {
        // Completed when both runners have finished, so the shutdown hook can wait for them
        final var runnersDone = new CompletableFuture<Void>();
        var shutdownHook = new Thread(() -> shutdownRunners(producer, streams, runnersDone, SHUTDOWN_HOOK_TIMEOUT));
        Runtime.getRuntime().addShutdownHook(shutdownHook);

        try (var prometheusExport = new PrometheusExport(prometheusConfig, metricLabels)) {
            prometheusExport.start();
            final var executorService = Executors.newFixedThreadPool(2);

            final var producerFuture = producer == null ? CompletableFuture.completedFuture(null) : CompletableFuture.runAsync(producer, executorService);
            final var streamsFuture = streams == null ? CompletableFuture.completedFuture(null) : CompletableFuture.runAsync(streams, executorService);
            CompletableFuture.allOf(producerFuture, streamsFuture).whenComplete((_, _) -> runnersDone.complete(null));

            try {
                // Allow the runner(s) to start
                Utils.sleep(startupWait.toMillis());

                if (restServer != null) {
                    // Run with the REST server
                    restServer.initGlobalQuerier(getQuerier(streams, producer));
                }

                // If one runner fails, always stop the other one too
                producerFuture.whenComplete((_, exc) -> stopOtherOnFailure(exc, "Producer failed", streams));
                streamsFuture.whenComplete((_, exc) -> stopOtherOnFailure(exc, "Stream processing failed", producer));

                // wait for all futures to finish
                CompletableFuture.allOf(producerFuture, streamsFuture).join();
            } finally {
                // Also after a runner failure, otherwise the idle pool threads keep the JVM alive
                try {
                    closeExecutorService(executorService);
                } catch (ExecutionException e) {
                    // Log only, so the runner error stays the main error
                    log.warn("Could not stop the runner threads", e);
                }
                if (restServer != null) restServer.close();
            }
        } finally {
            // Release a shutdown hook that is waiting, also when the runners never started
            runnersDone.complete(null);
            removeShutdownHook(shutdownHook);
        }
    }

    /**
     * Removes the shutdown hook, unless the JVM is already shutting down. In that case the hook is
     * running or has run, and the JVM refuses to remove it.
     *
     * @param shutdownHook the hook to remove
     */
    private static void removeShutdownHook(Thread shutdownHook) {
        try {
            Runtime.getRuntime().removeShutdownHook(shutdownHook);
        } catch (IllegalStateException e) {
            log.debug("Not removing the shutdown hook, the JVM is shutting down");
        }
    }

    /**
     * Returns the wire-name string for the notation factory lookup, or {@code null} when the
     * config or its type is missing. Extracted for testability.
     */
    static String resolveFactoryName(NotationConfig notationConfig) {
        if (notationConfig == null || notationConfig.type() == null) {
            return null;
        }
        return notationConfig.type().jsonValue();
    }

    /**
     * Wraps a serde so that its serializer and deserializer resolve topic/group names using the runner's
     * Kafka configuration. Extracted from {@code main} for testability.
     *
     * @param serde       the serde to wrap
     * @param kafkaConfig the Kafka configuration used by the resolving (de)serializers
     * @return a serde whose (de)serializers resolve names according to the configuration
     */
    static <T> Serde<T> wrapSerde(Serde<T> serde, Map<String, String> kafkaConfig) {
        return new Serdes.WrapperSerde<>(
                new ResolvingSerializer<>(serde.serializer(), kafkaConfig),
                new ResolvingDeserializer<>(serde.deserializer(), kafkaConfig));
    }

    /**
     * Parses each raw KSML definition into a {@link TopologyDefinition}. Extracted from {@code main}
     * for testability.
     *
     * @param definitions the raw definitions keyed by namespace
     * @return the parsed topology definitions keyed by namespace
     */
    static Map<String, TopologyDefinition> parseDefinitions(Map<String, JsonNode> definitions) {
        final Map<String, TopologyDefinition> parsedDefinitions = new HashMap<>();
        definitions.forEach((name, definition) -> {
            final var parser = new TopologyDefinitionParser(name);
            parsedDefinitions.put(name, parser.parse(ParseNode.fromRoot(definition, name)));
        });
        return parsedDefinitions;
    }

    /**
     * Body of the JVM shutdown hook: stops the producer and streams runners, and waits until they
     * have finished. The JVM exits as soon as the hook returns, so without the wait Kafka Streams
     * would not get to commit its offsets and close. Either runner may be {@code null}. Extracted
     * from {@code runRunners} for testability.
     *
     * @param producer    the producer runner, or {@code null}
     * @param streams     the streams runner, or {@code null}
     * @param runnersDone completes when both runners have finished
     * @param timeout     the maximum time to wait for the runners to finish
     */
    static void shutdownRunners(Runner producer, Runner streams, CompletableFuture<?> runnersDone, Duration timeout) {
        stopRunnersQuietly(producer, streams);
        try {
            runnersDone.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
            log.info("KSML runners stopped");
        } catch (TimeoutException e) {
            log.warn("KSML runners did not stop within {}, exiting anyway", timeout);
        } catch (ExecutionException e) {
            // runnersDone never fails; runner errors are logged where they happen
            log.debug("Unexpected error while waiting for the runners", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("Interrupted while waiting for the KSML runners to stop");
        }
    }

    /**
     * Stops the producer and streams runners, swallowing any exception so a shutdown hook never fails.
     * Either runner may be {@code null}. Extracted from {@code main} for testability.
     *
     * @param producer the producer runner, or {@code null}
     * @param streams  the streams runner, or {@code null}
     */
    static void stopRunnersQuietly(Runner producer, Runner streams) {
        try {
            log.debug("In KSML shutdown hook");
            if (producer != null) producer.stop();
            if (streams != null) streams.stop();
        } catch (Exception e) {
            log.error("Could not properly shut down KSML", e);
        }
    }

    /**
     * Determines whether the runner should exit after printing a schema.
     * 
     * @param cmd the parsed command line arguments
     * @return {@code true} when the runner should exit, {@code false} otherwise
     */
    static boolean shouldExit(Arguments cmd) {
        var shouldExit = false;
        // Check if we need to output the KSML schema and then exit
        if (cmd.shouldPrintKsmlSchema()) {
            log.info("Generating KSML definitions schema");
            shouldExit = true;
            printKsmlDefinitionSchema(cmd.ksmlSchemaLocation());
        }

        // Check if we need to output the runner schema and then exit
        if (cmd.shouldPrintKsmlRunnerSchema()) {
            log.info("Generating KSML Runner Configuration Schema");
            shouldExit = true;
            printRunnerSchema(cmd.ksmlRunnerSchemaLocation());
        }

        // Check if we need to output the ksml Python module and then exit. Nothing is logged at INFO level, which goes
        // to the standard out, so the module can be redirected to a file.
        if (cmd.shouldPrintPythonModule()) {
            shouldExit = true;
            printPythonModule(cmd.pythonModuleLocation());
        }
        return shouldExit;
    }

    /**
     * When a runner completes exceptionally, stops the other runner so the whole application winds down.
     * Used as the completion handler for the producer and streams futures. Extracted from {@code main}
     * for testability.
     *
     * @param exc        the exception the future completed with, or {@code null} on success
     * @param logMessage the message to log when a failure occurred
     * @param other      the other runner to stop, or {@code null}
     */
    static void stopOtherOnFailure(Throwable exc, String logMessage, Runner other) {
        if (exc != null) {
            log.info(logMessage, exc);
            // Exception, always stop the other runner too
            if (other != null) {
                other.stop();
            }
        }
    }

    /**
     * Result of splitting parsed KSML definitions into the ones containing producers and the ones
     * containing pipelines. A single definition can appear in both maps.
     */
    record DefinitionSplit(Map<String, TopologyDefinition> producers, Map<String, TopologyDefinition> pipelines) {
    }

    /**
     * Splits the parsed definitions into producer and pipeline definitions and applies the runner's
     * enable toggles. When producers or pipelines are disabled, the corresponding definitions are
     * dropped (with a warning). Extracted from {@code main} for testability.
     *
     * @param parsedDefinitions the parsed topology definitions keyed by namespace
     * @param enableProducers   whether producers are enabled for this runner
     * @param enablePipelines   whether pipelines are enabled for this runner
     * @return the producer and pipeline definitions that should actually run
     */
    static DefinitionSplit splitDefinitions(Map<String, TopologyDefinition> parsedDefinitions, boolean enableProducers, boolean enablePipelines) {
        final Map<String, TopologyDefinition> producerDefinitions = new HashMap<>();
        final Map<String, TopologyDefinition> pipelineDefinitions = new HashMap<>();
        parsedDefinitions.forEach((name, topologyDefinition) -> {
            if (!topologyDefinition.producers().isEmpty()) producerDefinitions.put(name, topologyDefinition);
            if (!topologyDefinition.pipelines().isEmpty()) pipelineDefinitions.put(name, topologyDefinition);
        });

        if (!enableProducers && !producerDefinitions.isEmpty()) {
            log.warn("Producers are disabled for this runner. The supplied producer specifications will be ignored.");
            producerDefinitions.clear();
        }
        if (!enablePipelines && !pipelineDefinitions.isEmpty()) {
            log.warn("Pipelines are disabled for this runner. The supplied pipeline specifications will be ignored.");
            pipelineDefinitions.clear();
        }
        return new DefinitionSplit(producerDefinitions, pipelineDefinitions);
    }

    /**
     * Validates that the runner has at least one KSML definition to run. Extracted from {@code main}
     * for testability.
     *
     * @param definitions the resolved KSML definitions keyed by namespace
     * @throws ConfigException when no definitions are configured
     */
    static void validateDefinitions(Map<String, ?> definitions) {
        if (definitions == null || definitions.isEmpty()) {
            throw new ConfigException("definitions", definitions, "No KSML definitions found in configuration");
        }
    }

    /**
     * Registers all notations in the {@link ExecutionContext}: first the built-in defaults provided by
     * {@link NotationFactories}, then the configured notation overrides, and finally a Confluent AVRO
     * fallback when no notations are configured at all. Extracted from {@code main} for testability.
     *
     * @param ksmlConfig     the KSML configuration holding notation overrides and schema registries
     * @param kafkaConfigMap the effective Kafka configuration passed to the notation factories
     */
    static void registerNotations(KSMLConfig ksmlConfig, Map<String, String> kafkaConfigMap) {
        // Set up all default notations and register them in the NotationLibrary
        final var metrics = new MetricsRegistryNotationMetrics(Metrics.registry());
        final var notationFactories = new NotationFactories(kafkaConfigMap, metrics, ExecutionContext.INSTANCE.internalTopicNames());
        for (final var notation : notationFactories.notations().entrySet()) {
            ExecutionContext.INSTANCE.notationLibrary().register(notation.getKey(), notation.getValue().create(null));
        }

        // Set up all notation overrides from the KSML config
        for (final var notationEntry : ksmlConfig.notations().entrySet()) {
            final var notationStr = notationEntry.getKey() != null ? notationEntry.getKey() : "undefined";

            final var notationConfig = notationEntry.getValue();
            // Resolve the schema-registry and notation configuration up front so a missing schema
            // registry is reported even when the notation type itself is incomplete.
            final var notationConfigs = mergeNotationConfigs(notationConfig, ksmlConfig.schemaRegistries());
            final var factoryName = resolveFactoryName(notationConfig);
            if (notationConfig != null && factoryName != null) {
                final var factory = notationFactories.notations().get(factoryName);
                if (factory == null) {
                    throw FatalError.report(new ConfigException("Unknown notation type: " + factoryName));
                }
                final var settings = notationSettings(notationConfig);
                checkNotationSettings(notationStr, factoryName, settings, factory.acceptedSettings());
                ExecutionContext.INSTANCE.notationLibrary().register(notationStr, factory.create(notationStr, settings, notationConfigs));
            } else {
                log.warn("Notation configuration incomplete: notation={}, serde={}", notationStr, factoryName);
            }
        }

        // Ensure typical defaults are used for AVRO
        // WARNING: Defaults for notations will be deprecated in the future. Make sure you explicitly configure
        // notations with multiple implementations (like AVRO) in your ksml-runner.yaml.
        if (ksmlConfig.notations().isEmpty()) {
            final var dataMapper = new DataObjectFlattener();
            final var dataTypeMapper = new DataTypeFlattener();
            final var defaultAvro = new ConfluentAvroNotationProvider().createNotation(new NotationContext(AvroNotation.NOTATION_NAME, null, metrics, dataMapper, dataTypeMapper, kafkaConfigMap));
            ExecutionContext.INSTANCE.notationLibrary().register(AvroNotation.NOTATION_NAME, defaultAvro);
            log.warn("No notations configured. Loading default Avro notation with Confluent implementation. If you use AVRO in your KSML definition, please explicitly configure notations in the ksml-runner.yaml.");
        }
    }

    /**
     * Returns the typed settings of a notation entry, by their name in the runner config.
     *
     * @param notationConfig the notation configuration entry
     * @return the settings that are set, with their value in the runner config
     */
    static Map<String, String> notationSettings(NotationConfig notationConfig) {
        final var result = new TreeMap<String, String>();
        if (notationConfig == null) return result;
        if (notationConfig.wireFormat() != null)
            result.put(NotationSettings.WIRE_FORMAT, notationConfig.wireFormat().jsonValue());
        if (notationConfig.extraFields() != null)
            result.put(NotationSettings.EXTRA_FIELDS, notationConfig.extraFields().jsonValue());
        if (notationConfig.writerSchemaCheck() != null)
            result.put(NotationSettings.WRITER_SCHEMA_CHECK, notationConfig.writerSchemaCheck().jsonValue());
        return result;
    }

    /**
     * Stops the runner when a notation entry has a setting that its type does not accept.
     *
     * @param notationName the name of the notation entry
     * @param notationType the type of the notation entry
     * @param settings     the settings of the notation entry
     * @param accepted     the settings that the type accepts
     * @throws RuntimeException when a setting is not accepted
     */
    static void checkNotationSettings(String notationName, String notationType, Map<String, String> settings, Set<String> accepted) {
        try {
            NotationSettings.checkAccepted(notationName, notationType, settings, accepted);
        } catch (DataException e) {
            throw FatalError.report(new ConfigException(BaseException.reasonOf(e)));
        }
    }

    /**
     * Merges the configuration that a notation factory should receive: first the referenced schema
     * registry configuration (when present), then the notation's own configuration overrides.
     * Extracted from {@code main} for testability.
     *
     * @param notationConfig   the notation configuration entry
     * @param schemaRegistries the configured schema registries, keyed by name
     * @return the merged configuration map passed to the notation factory
     */
    static Map<String, String> mergeNotationConfigs(NotationConfig notationConfig, Map<String, SchemaRegistryConfig> schemaRegistries) {
        final var notationConfigs = new HashMap<String, String>();
        final var schemaRegistryName = notationConfig.schemaRegistry();
        if (schemaRegistryName != null) {
            final var srConfigs = schemaRegistries.get(schemaRegistryName);
            if (srConfigs != null && srConfigs.config() != null) {
                notationConfigs.putAll(srConfigs.config());
            } else {
                log.warn("No schema registry configuration found for schema registry: {}", schemaRegistryName);
            }
        }
        if (notationConfig.config() != null) notationConfigs.putAll(notationConfig.config());
        return notationConfigs;
    }

    /**
     * Registers the consume, produce and process error handlers in the {@link ExecutionContext}.
     * A {@code null} configuration leaves the existing handlers untouched. Extracted from {@code main}
     * for testability.
     *
     * @param errorHandling          the error handling configuration, or {@code null}
     * @param defaultDeadLetterTopic the dead letter topic of an error type that sets none, from
     *                               {@code errors.dead.letter.queue.topic.name} in the kafka config, or {@code null}
     */
    static void setupErrorHandling(ErrorHandlingConfig errorHandling, String defaultDeadLetterTopic) {
        if (errorHandling != null) {
            ExecutionContext.INSTANCE.errorHandling().setConsumeHandler(getErrorHandler(errorHandling.consumerErrorHandlingConfig(), ErrorChannel.CONSUME, defaultDeadLetterTopic));
            ExecutionContext.INSTANCE.errorHandling().setProduceHandler(getErrorHandler(errorHandling.producerErrorHandlingConfig(), ErrorChannel.PRODUCE, defaultDeadLetterTopic));
            ExecutionContext.INSTANCE.errorHandling().setProcessHandler(getErrorHandler(errorHandling.processErrorHandlingConfig(), ErrorChannel.PROCESS, defaultDeadLetterTopic));
        }
    }

    static void closeExecutorService(final ExecutorService executorService) throws ExecutionException {
        executorService.shutdown();
        try {
            if (!executorService.awaitTermination(2000, TimeUnit.MILLISECONDS)) {
                executorService.shutdownNow();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            executorService.shutdownNow();
            throw new ExecutionException("Exception caught while shutting down", e);
        }
    }

    protected static KsmlQuerier getQuerier(KafkaStreamsRunner streamsRunner, KafkaProducerRunner producerRunner) {
        return new KsmlQuerier() {
            @Override
            public Collection<StreamsMetadata> allMetadataForStore(String storeName) {
                if (streamsRunner == null) {
                    return List.of();
                }
                return streamsRunner.kafkaStreams().streamsMetadataForStore(storeName);
            }

            @Override
            public <K> KeyQueryMetadata queryMetadataForKey(String storeName, K key, Serializer<K> keySerializer) {
                if (streamsRunner == null) {
                    return null;
                }
                return streamsRunner.kafkaStreams().queryMetadataForKey(storeName, key, keySerializer);
            }

            @Override
            public <T> T store(StoreQueryParameters<T> storeQueryParameters) {
                if (streamsRunner == null) {
                    return null;
                }
                return streamsRunner.kafkaStreams().store(storeQueryParameters);
            }

            @Override
            public ComponentState getStreamRunnerState() {
                if (streamsRunner == null) {
                    return ComponentState.NOT_APPLICABLE;
                }
                return stateConverter(streamsRunner.getState());
            }

            @Override
            public ComponentState getProducerState() {
                if (producerRunner == null) {
                    return ComponentState.NOT_APPLICABLE;
                }
                return stateConverter(producerRunner.getState());
            }

            ComponentState stateConverter(Runner.State state) {
                return switch (state) {
                    case CREATED -> ComponentState.CREATED;
                    case STARTING -> ComponentState.STARTING;
                    case STARTED -> ComponentState.STARTED;
                    case STOPPING -> ComponentState.STOPPING;
                    case STOPPED -> ComponentState.STOPPED;
                    case FAILED -> ComponentState.FAILED;
                };
            }
        };
    }

    private static String determineTitle() {
        var titleBuilder = new StringBuilder()
                .append(KsmlInfo.APP_NAME);
        if (!KsmlInfo.APP_VERSION.isBlank()) {
            titleBuilder.append(" ").append(KsmlInfo.APP_VERSION);
        }
        if (!KsmlInfo.BUILD_TIME.isBlank()) {
            titleBuilder.append(" (")
                    .append(KsmlInfo.BUILD_TIME)
                    .append(")");
        }
        return titleBuilder.toString();
    }

    @SuppressWarnings("java:S106")
    private static void printRunnerSchema(String filename) {
        final var moduleJackson = new JacksonSchemaModule(
                JacksonOption.RESPECT_JSONPROPERTY_REQUIRED,
                JacksonOption.ALWAYS_REF_SUBTYPES,
                JacksonOption.FLATTENED_ENUMS_FROM_JSONVALUE);
        final var moduleJakarta = new JakartaValidationModule(
                JakartaValidationOption.INCLUDE_PATTERN_EXPRESSIONS
        );

        final var configBuilder = new SchemaGeneratorConfigBuilder(
                SchemaVersion.DRAFT_2019_09, OptionPreset.PLAIN_JSON)
                .with(moduleJackson)
                .with(moduleJakarta)
                .with(Option.MAP_VALUES_AS_ADDITIONAL_PROPERTIES, Option.DEFINITIONS_FOR_ALL_OBJECTS, Option.FORBIDDEN_ADDITIONAL_PROPERTIES_BY_DEFAULT);

        // Instantiate add providers/resolved to allow the KsmlFileOrDefinition and StringMap to be processed with correct Schema types
        final var stringMapResolver = new StringMapDefinitionPropertiesResolver();
        configBuilder.forFields()
                .withAdditionalPropertiesResolver(stringMapResolver)
                .withDefaultResolver(KSMLRunner::resolveDefaultValue);
        configBuilder.forTypesInGeneral()
                // Add support for the KsmlFileOrDefinition
                .withCustomDefinitionProvider(stringMapResolver)
                .withCustomDefinitionProvider(new KsmlFileOrDefinitionProvider())
                .withSubtypeResolver(new KsmlFileOrDefinitionSubTypeResolver())
        ;

        // Construct the real schema
        final var config = configBuilder.build();
        final var generator = new SchemaGenerator(config);
        final var jsonSchema = generator.generateSchema(KSMLRunnerConfig.class);
        final var schema = jsonSchema.toPrettyString();

        try {
            if (filename != null) {
                final var writer = new PrintWriter(filename);
                writer.println(schema);
                writer.close();
                log.info("KSML JSON schema written to file: {}", filename);
            } else {
                System.out.println(schema);
            }
        } catch (Exception e) {
            log.atError()
                    .setMessage("""
                            Error writing KSML Runner JSON schema to file: {}
                            Error: {}
                            """)
                    .addArgument(filename)
                    .addArgument(e::getMessage)
                    .log();
        }
    }

    @SuppressWarnings("java:S106")
    /**
     * Resolves the schema {@code default} for a field from its {@link JsonProperty#defaultValue()}.
     * <p>
     * victools does not read {@code @JsonProperty(defaultValue=...)} on its own, so emit it here.
     * The value is converted to the field's type so the schema 'default' is correctly typed
     * (e.g. boolean false rather than the string "false") for autocomplete tooling.
     *
     * @param field the field whose default value should be resolved
     * @return the typed default value, or {@code null} when the field has no {@code defaultValue}
     */
    private static Object resolveDefaultValue(FieldScope field) {
        final var jsonProperty = field.getAnnotationConsideringFieldAndGetter(JsonProperty.class);
        if (jsonProperty == null || jsonProperty.defaultValue().isEmpty()) {
            return null;
        }
        final var defaultValue = jsonProperty.defaultValue();
        final var type = field.getType().getErasedType();
        if (type == boolean.class || type == Boolean.class) return Boolean.valueOf(defaultValue);
        if (type == int.class || type == Integer.class) return Integer.valueOf(defaultValue);
        if (type == long.class || type == Long.class) return Long.valueOf(defaultValue);
        return defaultValue;
    }

    @SuppressWarnings("java:S106")
    private static void printKsmlDefinitionSchema(String filename) {
        // Check if the runner was started with "--schema". If so, then we output the JSON schema to validate the
        // KSML definitions with on stdout and exit
        final var parser = new TopologyDefinitionParser("dummy");
        final var schema = new JsonSchemaMapper(true).fromDataSchema(parser.schema());

        if (filename != null) {
            try {
                final var writer = new PrintWriter(filename);
                writer.println(schema);
                writer.close();
                log.info("KSML JSON schema written to file: {}", filename);
            } catch (Exception e) {
                log.atError()
                        .setMessage("""
                                Error writing KSML JSON schema to file: {}
                                Error: {}
                                """)
                        .addArgument(filename)
                        .addArgument(e::getMessage)
                        .log();
            }
        } else {
            System.out.println(schema);
        }
    }

    /**
     * Returns the ksml Python module that ships with KSML, with a first line that names the KSML version.
     */
    static String pythonModuleWithVersionHeader() {
        final var version = KsmlInfo.APP_VERSION.isBlank() ? "" : " " + KsmlInfo.APP_VERSION;
        return "# The ksml module of KSML" + version + ", for code completion in an IDE. At runtime, KSML uses its own copy.\n"
                + PythonContext.ksmlModuleCode();
    }

    @SuppressWarnings("java:S106")
    private static void printPythonModule(String filename) {
        final var module = pythonModuleWithVersionHeader();
        if (filename != null) {
            try {
                Files.writeString(Path.of(filename), module);
                log.info("ksml Python module written to file: {}", filename);
            } catch (Exception e) {
                log.atError()
                        .setMessage("""
                                Error writing ksml Python module to file: {}
                                Error: {}
                                """)
                        .addArgument(filename)
                        .addArgument(e::getMessage)
                        .log();
            }
        } else {
            System.out.print(module);
        }
    }

    static KSMLRunnerConfig readConfiguration(File configFile) {
        try {
            final var config = RunnerConfigMapper.INSTANCE.readValue(configFile, KSMLRunnerConfig.class);
            if (config != null) return config;
        } catch (JacksonException e) {
            // Unknown and duplicate keys are rejected, so a simple typo lands here. getMessage carries
            // the line and column; Jackson redacts the source, so name the file ourselves.
            throw new ConfigException("Could not read configuration file " + configFile + ": " + e.getMessage(), e);
        }
        throw new ConfigException("No configuration found in " + configFile);
    }

    static ErrorHandler getErrorHandler(ErrorHandlingConfig.ErrorTypeHandlingConfig config, ErrorChannel channel, String defaultDeadLetterTopic) {
        final var handlerType = switch (config.handler()) {
            case CONTINUE -> ErrorHandler.HandlerType.CONTINUE_ON_FAIL;
            case STOP -> ErrorHandler.HandlerType.STOP_ON_FAIL;
            case RETRY -> {
                if (!channel.retrySupported) {
                    throw new ConfigException("retryOnFail is not a supported error handler for '" + channel.configKey + "'; only stopOnFail or continueOnFail are allowed");
                }
                yield ErrorHandler.HandlerType.RETRY_ON_FAIL;
            }
            // An explicit "handler:" (null) in the config overrides the Handler.STOP field default,
            // fall back to the documented default rather than throwing a NullPointerException here.
            case null -> ErrorHandler.HandlerType.STOP_ON_FAIL;
        };
        return new ErrorHandler(
                config.log(),
                config.loggerName(),
                config.logPayload(),
                handlerType,
                deadLetterTopic(config.deadLetterTopic(), defaultDeadLetterTopic));
    }

    // A blank topic name turns the dead letter topic off, also when the kafka config sets one
    private static String deadLetterTopic(String configured, String defaultTopic) {
        final var topic = configured != null ? configured : defaultTopic;
        return topic != null && !topic.isBlank() ? topic.strip() : null;
    }
}
