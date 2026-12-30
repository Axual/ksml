package io.axual.ksml.runner.backend;

/*-
 * ========================LICENSE_START=================================
 * KSML Runner
 * %%
 * Copyright (C) 2021 - 2025 Axual B.V.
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

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.axual.ksml.client.admin.ResolvingAdmin;
import io.axual.ksml.client.resolving.ResolvingClientConfig;
import io.axual.ksml.definition.WindowStateStoreDefinition;
import io.axual.ksml.exception.TopologyException;
import io.axual.ksml.execution.ExecutionErrorHandler;
import io.axual.ksml.metric.KsmlTagEnricher;
import io.axual.ksml.runner.config.ApplicationServerConfig;
import io.axual.ksml.TopologyGenerator;
import io.axual.ksml.TopologyGenerator.GeneratedTableStore;
import io.axual.ksml.runner.exception.RunnerException;
import io.axual.ksml.runner.streams.KSMLClientSupplier;
import io.axual.ksml.store.StoreUpgrade;
import io.axual.ksml.type.UserType;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ListTopicsResult;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.internals.KafkaFutureImpl;
import org.apache.kafka.streams.CloseOptions;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.state.BuiltInDslStoreSuppliers;
import org.assertj.core.api.InstanceOfAssertFactories;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.invocation.InvocationOnMock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.stubbing.Answer;
import org.slf4j.LoggerFactory;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Named.named;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Test class for {@link KafkaStreamsRunner}.
 * 
 * <p>This class tests various aspects of the KafkaStreamsRunner:</p>
 * <ul>
 *     <li>Configuration handling in the Config record</li>
 *     <li>Streams configuration with various scenarios</li>
 *     <li>Cleanup interceptor addition for different consumer prefixes</li>
 *     <li>Error handling and state transitions</li>
 *     <li>Kafka Streams lifecycle management</li>
 * </ul>
 * 
 * <p>The tests use parameterized tests with named arguments for better readability
 * and mock Kafka Streams instances to avoid actual Kafka connections.</p>
 */
@Slf4j
@ExtendWith(MockitoExtension.class)
class KafkaStreamsRunnerTest {

    @TempDir
    Path stateDirectory;

    static {
        final var minimalConfig = Map.of(
                StreamsConfig.APPLICATION_ID_CONFIG, "test-id",
                StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "mock:9092",
                "AnotherKey", "value"
        );
        INPUT_CONFIG_WITHOUT_PATTERNS = Map.copyOf(minimalConfig);

        final var expectedWithoutPatterns = new HashMap<>(minimalConfig);
        EXPECTED_CONFIG_WITHOUT_PATTERNS = Collections.unmodifiableMap(expectedWithoutPatterns);

        final var inputWithCurrentPatters = new HashMap<>(minimalConfig);
        inputWithCurrentPatters.put(ResolvingClientConfig.TOPIC_PATTERN_CONFIG, "{AnotherKey}-{topic}");
        inputWithCurrentPatters.put(ResolvingClientConfig.GROUP_ID_PATTERN_CONFIG, "{AnotherKey}-{group.id}");
        inputWithCurrentPatters.put(ResolvingClientConfig.TRANSACTIONAL_ID_PATTERN_CONFIG, "{AnotherKey}-{transactional.id}");
        INPUT_CONFIG_WITH_CURRENT_PATTERNS = Collections.unmodifiableMap(inputWithCurrentPatters);

        final var expectedWithPatterns = new HashMap<>(expectedWithoutPatterns);
        expectedWithPatterns.put(ResolvingClientConfig.TOPIC_PATTERN_CONFIG, "{AnotherKey}-{topic}");
        expectedWithPatterns.put(ResolvingClientConfig.GROUP_ID_PATTERN_CONFIG, "{AnotherKey}-{group.id}");
        expectedWithPatterns.put(ResolvingClientConfig.TRANSACTIONAL_ID_PATTERN_CONFIG, "{AnotherKey}-{transactional.id}");
        EXPECTED_CONFIG_WITH_CURRENT_PATTERN = Collections.unmodifiableMap(expectedWithPatterns);

    }

    private static final Map<String, String> INPUT_CONFIG_WITHOUT_PATTERNS;
    private static final Map<String, String> EXPECTED_CONFIG_WITHOUT_PATTERNS;
    private static final Map<String, String> INPUT_CONFIG_WITH_CURRENT_PATTERNS;
    private static final Map<String, String> EXPECTED_CONFIG_WITH_CURRENT_PATTERN;

    /**
     * Provides test data for testing the Config record's pattern handling.
     * 
     * <p>Test cases:</p>
     * <ol>
     *     <li>Configuration without patterns should remain unchanged</li>
     *     <li>Configuration with current pattern format should remain unchanged</li>
     *     <li>Configuration with deprecated (compat) pattern format should be converted to current format</li>
     * </ol>
     * 
     * @return Stream of test arguments with input and expected configurations
     */
    static Stream<Arguments> testConfigData() {
        return Stream.of(
                Arguments.of(named("No pattern should remain the same", INPUT_CONFIG_WITHOUT_PATTERNS), EXPECTED_CONFIG_WITHOUT_PATTERNS),
                Arguments.of(named("Current pattern should remain the same", INPUT_CONFIG_WITH_CURRENT_PATTERNS), EXPECTED_CONFIG_WITH_CURRENT_PATTERN)
        );
    }

    /**
     * Tests that the Config record correctly handles pattern configurations.
     * 
     * <p>This test verifies that:</p>
     * <ul>
     *     <li>Configurations without patterns remain unchanged</li>
     *     <li>Current pattern formats are preserved</li>
     *     <li>Deprecated pattern formats are converted to current format</li>
     *     <li>Restricted (deprecated) config keys are removed</li>
     * </ul>
     * 
     * @param inputConfig The input configuration to test
     * @param expectedConfig The expected configuration after processing
     */
    @ParameterizedTest
    @DisplayName("Check pattern handling")
    @MethodSource(value = "testConfigData")
    void testConfig(Map<String, String> inputConfig, Map<String, String> expectedConfig) {
        assertThat(KafkaStreamsRunner.Config.builder()
                .kafkaConfig(inputConfig)
                .build())
                .extracting(KafkaStreamsRunner.Config::kafkaConfig, InstanceOfAssertFactories.MAP)
                .containsAllEntriesOf(expectedConfig);
    }

    /**
     * Provides test data for testing the getStreamsConfig method.
     * 
     * <p>Test cases include:</p>
     * <ol>
     *     <li>Basic configuration with initial configs</li>
     *     <li>Configuration with application server</li>
     *     <li>Configuration with {@code null} initial configs</li>
     *     <li>Configuration with existing interceptor configs</li>
     * </ol>
     * 
     * @return Stream of test arguments with different configuration scenarios
     */
    static Stream<Arguments> streamsConfigTestData() {
        var appServer = new ApplicationServerConfig();
        appServer.enabled(true);
        appServer.host("localhost");
        appServer.port(8080);

        return Stream.of(
                // Basic configuration
                Arguments.of(
                        named("Basic configuration with initial configs", 
                                new StreamsConfigTestCase(
                                        INPUT_CONFIG_WITHOUT_PATTERNS, 
                                        "test-dir", 
                                        null,
                                        Map.of(
                                                StreamsConfig.APPLICATION_ID_CONFIG, "test-id",
                                                StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "mock:9092",
                                                "AnotherKey", "value",
                                                StreamsConfig.STATE_DIR_CONFIG, "test-dir",
                                                StreamsConfig.PRODUCTION_EXCEPTION_HANDLER_CLASS_CONFIG, ExecutionErrorHandler.class,
                                                StreamsConfig.DESERIALIZATION_EXCEPTION_HANDLER_CLASS_CONFIG, ExecutionErrorHandler.class,
                                                StreamsConfig.PROCESSING_EXCEPTION_HANDLER_CLASS_CONFIG, ExecutionErrorHandler.class,
                                                StreamsConfig.TOPOLOGY_OPTIMIZATION_CONFIG, StreamsConfig.OPTIMIZE
                                        ),
                                        Set.of(
                                                StreamsConfig.CONSUMER_PREFIX + ConsumerConfig.INTERCEPTOR_CLASSES_CONFIG
                                        )
                                ))),

                // With application server
                Arguments.of(
                        named("Configuration with application server", 
                                new StreamsConfigTestCase(
                                        INPUT_CONFIG_WITHOUT_PATTERNS, 
                                        "test-dir", 
                                        appServer,
                                        Map.of(
                                                StreamsConfig.APPLICATION_ID_CONFIG, "test-id",
                                                StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "mock:9092",
                                                "AnotherKey", "value",
                                                StreamsConfig.STATE_DIR_CONFIG, "test-dir",
                                                StreamsConfig.PRODUCTION_EXCEPTION_HANDLER_CLASS_CONFIG, ExecutionErrorHandler.class,
                                                StreamsConfig.DESERIALIZATION_EXCEPTION_HANDLER_CLASS_CONFIG, ExecutionErrorHandler.class,
                                                StreamsConfig.PROCESSING_EXCEPTION_HANDLER_CLASS_CONFIG, ExecutionErrorHandler.class,
                                                StreamsConfig.TOPOLOGY_OPTIMIZATION_CONFIG, StreamsConfig.OPTIMIZE,
                                                StreamsConfig.APPLICATION_SERVER_CONFIG, "localhost:8080"
                                        ),
                                        Set.of(
                                                StreamsConfig.CONSUMER_PREFIX + ConsumerConfig.INTERCEPTOR_CLASSES_CONFIG
                                        )
                                ))),

                // With null initial configs
                Arguments.of(
                        named("Configuration with null initial configs", 
                                new StreamsConfigTestCase(
                                        null, 
                                        "test-dir", 
                                        null,
                                        Map.of(
                                                StreamsConfig.STATE_DIR_CONFIG, "test-dir",
                                                StreamsConfig.PRODUCTION_EXCEPTION_HANDLER_CLASS_CONFIG, ExecutionErrorHandler.class,
                                                StreamsConfig.DESERIALIZATION_EXCEPTION_HANDLER_CLASS_CONFIG, ExecutionErrorHandler.class,
                                                StreamsConfig.PROCESSING_EXCEPTION_HANDLER_CLASS_CONFIG, ExecutionErrorHandler.class,
                                                StreamsConfig.TOPOLOGY_OPTIMIZATION_CONFIG, StreamsConfig.OPTIMIZE
                                        ),
                                        Set.of(
                                                StreamsConfig.CONSUMER_PREFIX + ConsumerConfig.INTERCEPTOR_CLASSES_CONFIG
                                        )
                                ))),

                // With existing interceptor configs
                Arguments.of(
                        named("Configuration with existing interceptor configs", 
                                new StreamsConfigTestCase(
                                        Map.of(
                                                StreamsConfig.APPLICATION_ID_CONFIG, "test-id",
                                                StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "mock:9092",
                                                StreamsConfig.MAIN_CONSUMER_PREFIX + ConsumerConfig.INTERCEPTOR_CLASSES_CONFIG, "some.other.Interceptor",
                                                StreamsConfig.RESTORE_CONSUMER_PREFIX + ConsumerConfig.INTERCEPTOR_CLASSES_CONFIG, "some.other.Interceptor",
                                                StreamsConfig.GLOBAL_CONSUMER_PREFIX + ConsumerConfig.INTERCEPTOR_CLASSES_CONFIG, "some.other.Interceptor"
                                        ), 
                                        "test-dir", 
                                        null,
                                        Map.of(
                                                StreamsConfig.APPLICATION_ID_CONFIG, "test-id",
                                                StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "mock:9092",
                                                StreamsConfig.STATE_DIR_CONFIG, "test-dir",
                                                StreamsConfig.PRODUCTION_EXCEPTION_HANDLER_CLASS_CONFIG, ExecutionErrorHandler.class,
                                                StreamsConfig.DESERIALIZATION_EXCEPTION_HANDLER_CLASS_CONFIG, ExecutionErrorHandler.class,
                                                StreamsConfig.PROCESSING_EXCEPTION_HANDLER_CLASS_CONFIG, ExecutionErrorHandler.class,
                                                StreamsConfig.TOPOLOGY_OPTIMIZATION_CONFIG, StreamsConfig.OPTIMIZE
                                        ),
                                        Set.of(
                                                StreamsConfig.CONSUMER_PREFIX + ConsumerConfig.INTERCEPTOR_CLASSES_CONFIG,
                                                StreamsConfig.MAIN_CONSUMER_PREFIX + ConsumerConfig.INTERCEPTOR_CLASSES_CONFIG,
                                                StreamsConfig.RESTORE_CONSUMER_PREFIX + ConsumerConfig.INTERCEPTOR_CLASSES_CONFIG,
                                                StreamsConfig.GLOBAL_CONSUMER_PREFIX + ConsumerConfig.INTERCEPTOR_CLASSES_CONFIG
                                        )
                                )))
        );
    }

    /**
     * Test case class for testing the getStreamsConfig method.
     * Contains input parameters and expected results for each test scenario.
     */
    static class StreamsConfigTestCase {
        final Map<String, String> initialConfigs;
        final String storageDirectory;
        final ApplicationServerConfig appServer;
        final Map<String, Object> expectedEntries;
        final Set<String> expectedKeys;

        /**
         * Creates a new test case for the getStreamsConfig method.
         * 
         * @param initialConfigs The initial configuration map to pass to getStreamsConfig
         * @param storageDirectory The storage directory to pass to getStreamsConfig
         * @param appServer The application server configuration to pass to getStreamsConfig
         * @param expectedEntries Map of key-value pairs expected in the result
         * @param expectedKeys Set of keys expected to be present in the result
         */
        StreamsConfigTestCase(Map<String, String> initialConfigs, String storageDirectory, 
                             ApplicationServerConfig appServer, Map<String, Object> expectedEntries,
                             Set<String> expectedKeys) {
            this.initialConfigs = initialConfigs;
            this.storageDirectory = storageDirectory;
            this.appServer = appServer;
            this.expectedEntries = expectedEntries;
            this.expectedKeys = expectedKeys;
        }
    }

    /**
     * Tests the getStreamsConfig method with various scenarios.
     * 
     * <p>This test verifies that the getStreamsConfig method:</p>
     * <ul>
     *     <li>Correctly handles different initial configurations</li>
     *     <li>Sets appropriate default values</li>
     *     <li>Adds exception handlers</li>
     *     <li>Configures interceptors correctly</li>
     *     <li>Sets the state directory</li>
     *     <li>Configures the application server when enabled</li>
     * </ul>
     * 
     * @param testCase The test case containing input parameters and expected results
     */
    @ParameterizedTest
    @DisplayName("Test getStreamsConfig method with various scenarios")
    @MethodSource("streamsConfigTestData")
    void testGetStreamsConfig(StreamsConfigTestCase testCase) {
        // Create a runner to test the method
        final var config = KafkaStreamsRunner.Config.builder()
                .definitions(Map.of())
                .kafkaConfig(INPUT_CONFIG_WITHOUT_PATTERNS)
                .storageDirectory("tmp")
                .build();

        var runner = new KafkaStreamsRunner(config, (_, _) -> mock(KafkaStreams.class), mock(KsmlTagEnricher.class));

        // Get the streams config
        var result = runner.getStreamsConfig(testCase.initialConfigs, testCase.storageDirectory, testCase.appServer);

        // Verify expected entries
        assertThat(result).containsAllEntriesOf(testCase.expectedEntries);

        // Verify expected keys
        for (String key : testCase.expectedKeys) {
            assertThat(result).containsKey(key);
        }

        // Verify interceptor configurations
        if (result.containsKey(StreamsConfig.CONSUMER_PREFIX + ConsumerConfig.INTERCEPTOR_CLASSES_CONFIG)) {
            String interceptors = (String) result.get(StreamsConfig.CONSUMER_PREFIX + ConsumerConfig.INTERCEPTOR_CLASSES_CONFIG);
            assertThat(interceptors).contains("io.axual.utils.headers.cleaning.AxualHeaderCleaningInterceptor");
        }
    }

    @ParameterizedTest
    @DisplayName("A state.dir in the Kafka config is replaced by ksml.storageDirectory, with a warning when it differs")
    @MethodSource("stateDirConfigs")
    void stateDirInKafkaConfigIsReplacedWithWarning(String kafkaStateDir, boolean warns) {
        final var config = KafkaStreamsRunner.Config.builder()
                .definitions(Map.of())
                .kafkaConfig(INPUT_CONFIG_WITHOUT_PATTERNS)
                .storageDirectory("tmp")
                .build();
        final var runner = new KafkaStreamsRunner(config, (_, _) -> mock(KafkaStreams.class), mock(KsmlTagEnricher.class));
        final var initialConfigs = new HashMap<>(INPUT_CONFIG_WITHOUT_PATTERNS);
        if (kafkaStateDir != null) initialConfigs.put(StreamsConfig.STATE_DIR_CONFIG, kafkaStateDir);

        final var logger = (Logger) LoggerFactory.getLogger(KafkaStreamsRunner.class);
        final var appender = new ListAppender<ILoggingEvent>();
        appender.start();
        logger.addAppender(appender);
        final Map<String, Object> result;
        try {
            result = runner.getStreamsConfig(initialConfigs, "/ksml/state", null);
        } finally {
            logger.detachAppender(appender);
        }

        assertThat(result).containsEntry(StreamsConfig.STATE_DIR_CONFIG, "/ksml/state");
        final var warnings = appender.list.stream()
                .filter(event -> event.getLevel() == Level.WARN)
                .map(ILoggingEvent::getFormattedMessage)
                .toList();
        if (warns) {
            assertThat(warnings).singleElement().asString()
                    .contains(StreamsConfig.STATE_DIR_CONFIG, kafkaStateDir, "ksml.storageDirectory", "/ksml/state");
        } else {
            assertThat(warnings).isEmpty();
        }
    }

    @Test
    @DisplayName("An exception handler in the Kafka config is replaced by the KSML handler, with a warning")
    void exceptionHandlerInKafkaConfigIsReplacedWithWarning() {
        final var config = KafkaStreamsRunner.Config.builder()
                .definitions(Map.of())
                .kafkaConfig(INPUT_CONFIG_WITHOUT_PATTERNS)
                .storageDirectory("tmp")
                .build();
        final var runner = new KafkaStreamsRunner(config, (_, _) -> mock(KafkaStreams.class), mock(KsmlTagEnricher.class));
        final var initialConfigs = new HashMap<>(INPUT_CONFIG_WITHOUT_PATTERNS);
        initialConfigs.put(StreamsConfig.PROCESSING_EXCEPTION_HANDLER_CLASS_CONFIG, "org.apache.kafka.streams.errors.LogAndContinueProcessingExceptionHandler");
        initialConfigs.put(StreamsConfig.PRODUCTION_EXCEPTION_HANDLER_CLASS_CONFIG, ExecutionErrorHandler.class.getName());

        final var logger = (Logger) LoggerFactory.getLogger(KafkaStreamsRunner.class);
        final var appender = new ListAppender<ILoggingEvent>();
        appender.start();
        logger.addAppender(appender);
        final Map<String, Object> result;
        try {
            result = runner.getStreamsConfig(initialConfigs, "/ksml/state", null);
        } finally {
            logger.detachAppender(appender);
        }

        assertThat(result).containsEntry(StreamsConfig.PROCESSING_EXCEPTION_HANDLER_CLASS_CONFIG, ExecutionErrorHandler.class);
        final var warnings = appender.list.stream()
                .filter(event -> event.getLevel() == Level.WARN)
                .map(ILoggingEvent::getFormattedMessage)
                .toList();
        assertThat(warnings).singleElement().asString()
                .contains(StreamsConfig.PROCESSING_EXCEPTION_HANDLER_CLASS_CONFIG, "LogAndContinueProcessingExceptionHandler", "ksml.errorHandling");
    }

    @Test
    @DisplayName("The warning about a replaced exception handler says that the dead letter topic of the Kafka config still works")
    void exceptionHandlerWarningMentionsDeadLetterTopic() {
        final var config = KafkaStreamsRunner.Config.builder()
                .definitions(Map.of())
                .kafkaConfig(INPUT_CONFIG_WITHOUT_PATTERNS)
                .storageDirectory("tmp")
                .build();
        final var runner = new KafkaStreamsRunner(config, (_, _) -> mock(KafkaStreams.class), mock(KsmlTagEnricher.class));
        final var initialConfigs = new HashMap<>(INPUT_CONFIG_WITHOUT_PATTERNS);
        initialConfigs.put(StreamsConfig.DESERIALIZATION_EXCEPTION_HANDLER_CLASS_CONFIG, "org.apache.kafka.streams.errors.LogAndContinueExceptionHandler");
        initialConfigs.put(StreamsConfig.ERRORS_DEAD_LETTER_QUEUE_TOPIC_NAME_CONFIG, "dlq");

        final var logger = (Logger) LoggerFactory.getLogger(KafkaStreamsRunner.class);
        final var appender = new ListAppender<ILoggingEvent>();
        appender.start();
        logger.addAppender(appender);
        final Map<String, Object> result;
        try {
            result = runner.getStreamsConfig(initialConfigs, "/ksml/state", null);
        } finally {
            logger.detachAppender(appender);
        }

        // Kafka Streams gets the setting too, the KSML handler reads it from the runner config
        assertThat(result).containsEntry(StreamsConfig.ERRORS_DEAD_LETTER_QUEUE_TOPIC_NAME_CONFIG, "dlq");
        final var warnings = appender.list.stream()
                .filter(event -> event.getLevel() == Level.WARN)
                .map(ILoggingEvent::getFormattedMessage)
                .toList();
        assertThat(warnings).singleElement().asString()
                .contains("LogAndContinueExceptionHandler", StreamsConfig.ERRORS_DEAD_LETTER_QUEUE_TOPIC_NAME_CONFIG);
    }

    static Stream<Arguments> stateDirConfigs() {
        return Stream.of(
                Arguments.of(named("another state.dir", "/data/state"), true),
                Arguments.of(named("the same state.dir", "/ksml/state"), false),
                Arguments.of(named("no state.dir", null), false));
    }

    /**
     * Provides test data for testing the addCleanupInterceptor method.
     * 
     * <p>Test cases include:</p>
     * <ul>
     *     <li>Plain consumer ({@code CONSUMER_PREFIX}) scenarios with different configurations</li>
     *     <li>Main consumer ({@code MAIN_CONSUMER_PREFIX}) scenarios</li>
     *     <li>Restore consumer ({@code RESTORE_CONSUMER_PREFIX}) scenarios</li>
     *     <li>Global consumer ({@code GLOBAL_CONSUMER_PREFIX}) scenarios</li>
     * </ul>
     * 
     * <p>Each scenario tests different combinations of:</p>
     * <ul>
     *     <li>Empty or existing interceptor configurations</li>
     *     <li>Whether to add the interceptor if missing</li>
     *     <li>Different formats of interceptor configuration ({@code String} or {@code List})</li>
     * </ul>
     * 
     * @return Stream of test arguments with different interceptor scenarios
     */
    static Stream<Arguments> interceptorTestData() {
        return Stream.of(
                // Plain consumer (CONSUMER_PREFIX) scenarios
                Arguments.of(
                        named("Plain consumer - Empty config, add if missing = true", 
                                new InterceptorTestCase(StreamsConfig.CONSUMER_PREFIX, new HashMap<>(), true, 
                                        Map.of(StreamsConfig.CONSUMER_PREFIX + ConsumerConfig.INTERCEPTOR_CLASSES_CONFIG, 
                                                "io.axual.utils.headers.cleaning.AxualHeaderCleaningInterceptor")))),
                Arguments.of(
                        named("Plain consumer - Empty config, add if missing = false", 
                                new InterceptorTestCase(StreamsConfig.CONSUMER_PREFIX, new HashMap<>(), false, 
                                        Map.of()))),
                Arguments.of(
                        named("Plain consumer - Existing interceptor config as String", 
                                new InterceptorTestCase(StreamsConfig.CONSUMER_PREFIX, 
                                        Map.of(StreamsConfig.CONSUMER_PREFIX + ConsumerConfig.INTERCEPTOR_CLASSES_CONFIG, "some.other.Interceptor"), 
                                        false, 
                                        Map.of(StreamsConfig.CONSUMER_PREFIX + ConsumerConfig.INTERCEPTOR_CLASSES_CONFIG, 
                                                "io.axual.utils.headers.cleaning.AxualHeaderCleaningInterceptor,some.other.Interceptor")))),
                Arguments.of(
                        named("Plain consumer - Existing interceptor config as List", 
                                new InterceptorTestCase(StreamsConfig.CONSUMER_PREFIX, 
                                        Map.of(StreamsConfig.CONSUMER_PREFIX + ConsumerConfig.INTERCEPTOR_CLASSES_CONFIG, List.of("some.other.Interceptor")), 
                                        false, 
                                        Map.of(StreamsConfig.CONSUMER_PREFIX + ConsumerConfig.INTERCEPTOR_CLASSES_CONFIG, 
                                                "io.axual.utils.headers.cleaning.AxualHeaderCleaningInterceptor,some.other.Interceptor")))),
                Arguments.of(
                        named("Plain consumer - Cleanup interceptor already present", 
                                new InterceptorTestCase(StreamsConfig.CONSUMER_PREFIX, 
                                        Map.of(StreamsConfig.CONSUMER_PREFIX + ConsumerConfig.INTERCEPTOR_CLASSES_CONFIG, 
                                                "io.axual.utils.headers.cleaning.AxualHeaderCleaningInterceptor,some.other.Interceptor"), 
                                        false, 
                                        Map.of(StreamsConfig.CONSUMER_PREFIX + ConsumerConfig.INTERCEPTOR_CLASSES_CONFIG, 
                                                "io.axual.utils.headers.cleaning.AxualHeaderCleaningInterceptor,some.other.Interceptor")))),

                // Main consumer (MAIN_CONSUMER_PREFIX) scenarios
                Arguments.of(
                        named("Main consumer - Empty config, add if missing = false", 
                                new InterceptorTestCase(StreamsConfig.MAIN_CONSUMER_PREFIX, new HashMap<>(), false, 
                                        Map.of()))),
                Arguments.of(
                        named("Main consumer - Existing interceptor config", 
                                new InterceptorTestCase(StreamsConfig.MAIN_CONSUMER_PREFIX, 
                                        Map.of(StreamsConfig.MAIN_CONSUMER_PREFIX + ConsumerConfig.INTERCEPTOR_CLASSES_CONFIG, "some.other.Interceptor"), 
                                        false, 
                                        Map.of(StreamsConfig.MAIN_CONSUMER_PREFIX + ConsumerConfig.INTERCEPTOR_CLASSES_CONFIG, 
                                                "io.axual.utils.headers.cleaning.AxualHeaderCleaningInterceptor,some.other.Interceptor")))),

                // Restore consumer (RESTORE_CONSUMER_PREFIX) scenarios
                Arguments.of(
                        named("Restore consumer - Empty config, add if missing = false", 
                                new InterceptorTestCase(StreamsConfig.RESTORE_CONSUMER_PREFIX, new HashMap<>(), false, 
                                        Map.of()))),
                Arguments.of(
                        named("Restore consumer - Existing interceptor config", 
                                new InterceptorTestCase(StreamsConfig.RESTORE_CONSUMER_PREFIX, 
                                        Map.of(StreamsConfig.RESTORE_CONSUMER_PREFIX + ConsumerConfig.INTERCEPTOR_CLASSES_CONFIG, "some.other.Interceptor"), 
                                        false, 
                                        Map.of(StreamsConfig.RESTORE_CONSUMER_PREFIX + ConsumerConfig.INTERCEPTOR_CLASSES_CONFIG, 
                                                "io.axual.utils.headers.cleaning.AxualHeaderCleaningInterceptor,some.other.Interceptor")))),

                // Global consumer (GLOBAL_CONSUMER_PREFIX) scenarios
                Arguments.of(
                        named("Global consumer - Empty config, add if missing = false", 
                                new InterceptorTestCase(StreamsConfig.GLOBAL_CONSUMER_PREFIX, new HashMap<>(), false, 
                                        Map.of()))),
                Arguments.of(
                        named("Global consumer - Existing interceptor config", 
                                new InterceptorTestCase(StreamsConfig.GLOBAL_CONSUMER_PREFIX, 
                                        Map.of(StreamsConfig.GLOBAL_CONSUMER_PREFIX + ConsumerConfig.INTERCEPTOR_CLASSES_CONFIG, "some.other.Interceptor"), 
                                        false, 
                                        Map.of(StreamsConfig.GLOBAL_CONSUMER_PREFIX + ConsumerConfig.INTERCEPTOR_CLASSES_CONFIG, 
                                                "io.axual.utils.headers.cleaning.AxualHeaderCleaningInterceptor,some.other.Interceptor"))))
        );
    }

    /**
     * Test case class for testing the addCleanupInterceptor method.
     * Contains input parameters and expected results for each test scenario.
     */
    static class InterceptorTestCase {
        final String configPrefix;
        final Map<String, Object> inputConfig;
        final boolean addConfigIfMissing;
        final Map<String, Object> expectedConfig;

        /**
         * Creates a new test case for the addCleanupInterceptor method.
         * 
         * @param configPrefix The configuration prefix to pass to addCleanupInterceptor
         * @param inputConfig The input configuration map to pass to addCleanupInterceptor
         * @param addConfigIfMissing Whether to add the interceptor if the config is missing
         * @param expectedConfig Map of key-value pairs expected in the result
         */
        InterceptorTestCase(String configPrefix, Map<String, Object> inputConfig, boolean addConfigIfMissing, 
                           Map<String, Object> expectedConfig) {
            this.configPrefix = configPrefix;
            this.inputConfig = new HashMap<>(inputConfig);
            this.addConfigIfMissing = addConfigIfMissing;
            this.expectedConfig = expectedConfig;
        }
    }

    /**
     * Tests the addCleanupInterceptor method with various scenarios.
     * 
     * <p>This test verifies that the addCleanupInterceptor method:</p>
     * <ul>
     *     <li>Correctly handles different consumer prefixes</li>
     *     <li>Adds the cleanup interceptor as the first interceptor when appropriate</li>
     *     <li>Respects the {@code addConfigIfMissing} flag</li>
     *     <li>Handles different formats of interceptor configuration</li>
     *     <li>Preserves existing interceptors</li>
     * </ul>
     * 
     * @param testCase The test case containing input parameters and expected results
     */
    @ParameterizedTest
    @DisplayName("Test addCleanupInterceptor method with various scenarios")
    @MethodSource("interceptorTestData")
    void testAddCleanupInterceptor(InterceptorTestCase testCase) {
        // Create a runner to test the method
        final var config = KafkaStreamsRunner.Config.builder()
                .definitions(Map.of())
                .kafkaConfig(INPUT_CONFIG_WITHOUT_PATTERNS)
                .storageDirectory("tmp")
                .build();

        var runner = new KafkaStreamsRunner(config, (_, _) -> mock(KafkaStreams.class), mock(KsmlTagEnricher.class));

        // Apply the interceptor logic
        runner.addCleanupInterceptor(testCase.configPrefix, testCase.inputConfig, testCase.addConfigIfMissing);

        // Verify the result
        assertThat(testCase.inputConfig).containsAllEntriesOf(testCase.expectedConfig);
        if (testCase.expectedConfig.isEmpty()) {
            assertThat(testCase.inputConfig).isEmpty();
        }
    }

    /**
     * Tests error handling in the KafkaStreamsRunner.
     *
     * <p>This test verifies that:</p>
     * <ul>
     *     <li>When Kafka Streams is in an {@code ERROR} state, the runner reports a {@code FAILED} state</li>
     *     <li>The runner closes the Kafka Streams instance with a bounded timeout, also in the {@code ERROR} state</li>
     *     <li>The runner throws a {@code RunnerException} when in a failed state</li>
     * </ul>
     */
    @Test
    @DisplayName("Test error handling")
    void testErrorHandling() throws Exception {
        final var mockStreams = mock(KafkaStreams.class);
        // Kafka Streams went to ERROR, for example after an uncaught exception in a pipeline function
        when(mockStreams.state()).thenReturn(KafkaStreams.State.ERROR);

        // Create a runner with the mock
        final var config = KafkaStreamsRunner.Config.builder()
                .definitions(Map.of())
                .kafkaConfig(INPUT_CONFIG_WITHOUT_PATTERNS)
                .storageDirectory("tmp")
                .build();

        var runner = new KafkaStreamsRunner(config, (_, _) -> mockStreams, mock(KsmlTagEnricher.class));
        runner.setSleepDurations(10, 10);

        final var executor = Executors.newSingleThreadExecutor();
        try {
            final var future = CompletableFuture.runAsync(runner, executor);

            // The runner fails with a RunnerException
            assertThat(future)
                    .failsWithin(Duration.ofSeconds(5))
                    .withThrowableOfType(ExecutionException.class)
                    .havingCause()
                    .isInstanceOf(RunnerException.class)
                    .withMessage("Kafka Streams is in a failed state");
            assertThat(runner.isRunning()).isFalse();
            assertThat(runner.getState()).isEqualTo(Runner.State.FAILED);

            verify(mockStreams).start();
            // A client in ERROR still holds resources and threads, so it must be closed too
            verify(mockStreams).close(any(CloseOptions.class));
        } finally {
            executor.shutdownNow();
            executor.awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    @Test
    @DisplayName("A failure is reported even when close() changes the Kafka Streams state")
    void testErrorReportedWhenCloseChangesState() throws Exception {
        final var mockStreams = mock(KafkaStreams.class);
        final var streamState = new AtomicReference<>(KafkaStreams.State.ERROR);
        when(mockStreams.state()).thenAnswer(_ -> streamState.get());
        // A future Kafka version could leave ERROR on close()
        when(mockStreams.close(any(CloseOptions.class))).thenAnswer(_ -> {
            streamState.set(KafkaStreams.State.NOT_RUNNING);
            return true;
        });

        final var config = KafkaStreamsRunner.Config.builder()
                .definitions(Map.of())
                .kafkaConfig(INPUT_CONFIG_WITHOUT_PATTERNS)
                .storageDirectory("tmp")
                .build();
        var runner = new KafkaStreamsRunner(config, (_, _) -> mockStreams, mock(KsmlTagEnricher.class));
        runner.setSleepDurations(10, 10);

        final var executor = Executors.newSingleThreadExecutor();
        try {
            assertThat(CompletableFuture.runAsync(runner, executor))
                    .failsWithin(Duration.ofSeconds(5))
                    .withThrowableOfType(ExecutionException.class)
                    .havingCause()
                    .isInstanceOf(RunnerException.class);
        } finally {
            executor.shutdownNow();
            executor.awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    @ParameterizedTest(name = "Kafka Streams closed in time: {0}")
    @ValueSource(booleans = {true, false})
    @DisplayName("closes the Python contexts of the topology only after Kafka Streams closed in time")
    void closesTopologyGeneratorAfterKafkaStreams(boolean closedInTime) throws Exception {
        final var mockStreams = mock(KafkaStreams.class);
        when(mockStreams.state()).thenReturn(KafkaStreams.State.ERROR);
        when(mockStreams.close(any(CloseOptions.class))).thenReturn(closedInTime);
        final var generator = mock(TopologyGenerator.class);

        assertThat(runToFailure(mockStreams, generator)).isInstanceOf(RunnerException.class);
        // Stream threads that did not stop in time may still use the Python contexts
        verify(generator, closedInTime ? times(1) : never()).close();
    }

    @Test
    @DisplayName("a failure to close the Python contexts doesn't hide the result of the run")
    void topologyGeneratorCloseFailureKeepsResult() throws Exception {
        final var mockStreams = mock(KafkaStreams.class);
        when(mockStreams.state()).thenReturn(KafkaStreams.State.ERROR);
        when(mockStreams.close(any(CloseOptions.class))).thenReturn(true);
        final var generator = mock(TopologyGenerator.class);
        doThrow(new IllegalStateException("context in use")).when(generator).close();

        assertThat(runToFailure(mockStreams, generator))
                .isInstanceOf(RunnerException.class)
                .hasMessage("Kafka Streams is in a failed state");
    }

    // Runs a runner with the given Kafka Streams and generator until it fails, and returns the failure
    private static Throwable runToFailure(KafkaStreams mockStreams, TopologyGenerator generator) throws Exception {
        final var config = KafkaStreamsRunner.Config.builder()
                .definitions(Map.of())
                .kafkaConfig(INPUT_CONFIG_WITHOUT_PATTERNS)
                .storageDirectory("tmp")
                .build();
        final var runner = new KafkaStreamsRunner(config, (_, _) -> mockStreams, mock(KsmlTagEnricher.class), generator);
        runner.setSleepDurations(10, 10);

        final var executor = Executors.newSingleThreadExecutor();
        try {
            final var future = CompletableFuture.runAsync(runner, executor);
            assertThat(future).failsWithin(Duration.ofSeconds(5));
            return future.handle((_, error) -> error.getCause()).get();
        } finally {
            executor.shutdownNow();
            executor.awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    @Test
    @DisplayName("the start stops when Kafka Streams made a store with a generated name for a table without a store")
    void checkGeneratedTableStores() {
        assertThatCode(() -> KafkaStreamsRunner.checkGeneratedTableStores(List.of())).doesNotThrowAnyException();
        final var stores = List.of(
                new GeneratedTableStore("regions", "regions-STATE-STORE-0000000007"),
                new GeneratedTableStore("customers", "customers-STATE-STORE-0000000002"));
        assertThatThrownBy(() -> KafkaStreamsRunner.checkGeneratedTableStores(stores))
                .isInstanceOf(TopologyException.class)
                .hasMessageContaining("[customers, regions]")
                .hasMessageContaining("[customers-STATE-STORE-0000000002, regions-STATE-STORE-0000000007]")
                .hasMessageContaining("store: {type: keyValue}")
                .hasMessageNotContaining("optimization to all");
    }

    /**
     * Tests state transitions in the KafkaStreamsRunner.
     * 
     * <p>This test verifies that:</p>
     * <ul>
     *     <li>The runner correctly maps Kafka Streams states to Runner states</li>
     *     <li>The {@code isRunning} method correctly reports the running state based on the Kafka Streams state</li>
     * </ul>
     */
    @Test
    @DisplayName("Test state transitions")
    void testStateTransitions() {
        final var mockStreams = mock(KafkaStreams.class);

        // Create a runner with the mock
        final var config = KafkaStreamsRunner.Config.builder()
                .definitions(Map.of())
                .kafkaConfig(INPUT_CONFIG_WITHOUT_PATTERNS)
                .storageDirectory("tmp")
                .build();

        var runner = new KafkaStreamsRunner(config, (_, _) -> mockStreams, mock(KsmlTagEnricher.class));

        // Test all state mappings
        when(mockStreams.state()).thenReturn(KafkaStreams.State.CREATED);
        assertThat(runner.getState()).isEqualTo(Runner.State.CREATED);

        when(mockStreams.state()).thenReturn(KafkaStreams.State.REBALANCING);
        assertThat(runner.getState()).isEqualTo(Runner.State.STARTING);

        when(mockStreams.state()).thenReturn(KafkaStreams.State.RUNNING);
        assertThat(runner.getState()).isEqualTo(Runner.State.STARTED);

        when(mockStreams.state()).thenReturn(KafkaStreams.State.PENDING_SHUTDOWN);
        assertThat(runner.getState()).isEqualTo(Runner.State.STOPPING);

        when(mockStreams.state()).thenReturn(KafkaStreams.State.NOT_RUNNING);
        assertThat(runner.getState()).isEqualTo(Runner.State.STOPPED);

        when(mockStreams.state()).thenReturn(KafkaStreams.State.PENDING_ERROR);
        assertThat(runner.getState()).isEqualTo(Runner.State.FAILED);

        when(mockStreams.state()).thenReturn(KafkaStreams.State.ERROR);
        assertThat(runner.getState()).isEqualTo(Runner.State.FAILED);

        // Test isRunning method
        when(mockStreams.state()).thenReturn(KafkaStreams.State.CREATED);
        assertThat(runner.isRunning()).isFalse();

        when(mockStreams.state()).thenReturn(KafkaStreams.State.REBALANCING);
        assertThat(runner.isRunning()).isTrue();

        when(mockStreams.state()).thenReturn(KafkaStreams.State.RUNNING);
        assertThat(runner.isRunning()).isTrue();

        when(mockStreams.state()).thenReturn(KafkaStreams.State.PENDING_SHUTDOWN);
        assertThat(runner.isRunning()).isTrue();

        when(mockStreams.state()).thenReturn(KafkaStreams.State.NOT_RUNNING);
        assertThat(runner.isRunning()).isFalse();

        when(mockStreams.state()).thenReturn(KafkaStreams.State.ERROR);
        assertThat(runner.isRunning()).isFalse();
    }

    /**
     * Tests the lifecycle of the KafkaStreamsRunner.
     * 
     * <p>This test verifies that:</p>
     * <ul>
     *     <li>The runner is correctly initialized with the provided configuration</li>
     *     <li>The runner starts the Kafka Streams instance</li>
     *     <li>The runner reports the correct state during execution</li>
     *     <li>The runner can be stopped and properly closes the Kafka Streams instance</li>
     * </ul>
     */
    @Test
    @DisplayName("Check Kafka Streams lifecycle")
    void testStreamsRunner() throws Exception {
        final var mockStreams = mock(KafkaStreams.class);
        AtomicReference<KafkaStreams.State> streamState = new AtomicReference<>(KafkaStreams.State.CREATED);
        lenient().doAnswer(_ -> streamState.get()).when(mockStreams).state();

        final var closeAnswer = new Answer<>() {
            @Override
            public Object answer(final InvocationOnMock invocation) throws Throwable {
                streamState.set(KafkaStreams.State.NOT_RUNNING);
                return Boolean.TRUE;
            }
        };
        lenient().doAnswer(closeAnswer).when(mockStreams).close(any(CloseOptions.class));


        final var mockStreamsSupplier = new MockStreamsSupplier(mockStreams);

        final ApplicationServerConfig appServerConfig = new ApplicationServerConfig();
        final KafkaStreamsRunner.Config config = KafkaStreamsRunner.Config.builder()
                .definitions(Map.of())
                .kafkaConfig(INPUT_CONFIG_WITHOUT_PATTERNS)
                .appServer(appServerConfig)
                .storageDirectory("tmp")
                .build();

        var runner = new KafkaStreamsRunner(config, mockStreamsSupplier, mock(KsmlTagEnricher.class));
        // Set small sleep durations for faster test execution
        runner.setSleepDurations(10, 10);

        // Check initial runner state
        assertThat(runner)
                .isNotNull()
                .returns(Runner.State.CREATED, KafkaStreamsRunner::getState)
                .returns(false, KafkaStreamsRunner::isRunning);

        // Verify that KafkaStreams hasn't started yet
        verify(mockStreams, never()).start();

        assertThat(mockStreamsSupplier.capturedCreateProperties)
                .as("Check that Kafka Streams is initialized with correct properties")
                .size().isOne().returnToIterable()
                .first(InstanceOfAssertFactories.MAP)
                .containsAllEntriesOf(EXPECTED_CONFIG_WITHOUT_PATTERNS);

        // start returning state running
        streamState.set(KafkaStreams.State.RUNNING);

        final var executor = Executors.newSingleThreadExecutor();
        try {

            // Start runner, is blocked so check with async
            var future = CompletableFuture.runAsync(runner, executor);

            Awaitility.await("Wait for start() to be called")
                    .atMost(Duration.ofSeconds(30))
                    .untilAsserted(() -> verify(mockStreams, times(1)).start());
            assertThat(future)
                    .as("Future should not have finished yet")
                    .isNotDone();
            assertThat(runner.getState())
                    .as("Streams should be running until stopped")
                    .isEqualTo(Runner.State.STARTED);

            // Stop the runner
            runner.stop();

            Awaitility.await("Wait for runner to stop")
                    .atMost(Duration.ofSeconds(30))
                    .until(future::isDone);
            verify(mockStreams).close(any(CloseOptions.class));
        } finally {
            executor.shutdownNow();
            executor.awaitTermination(5, TimeUnit.SECONDS);
        }
    }


    /**
     * A test helper class that implements {@code BiFunction} to supply mock KafkaStreams instances.
     * 
     * <p>This class captures the topology and properties passed to it when creating
     * KafkaStreams instances, allowing tests to verify that the correct configuration
     * is being used.</p>
     */
    static class MockStreamsSupplier implements BiFunction<Topology, Properties, KafkaStreams> {
        final KafkaStreams mockKafkaStreams;
        final List<Topology> capturedCreateTopologies = new ArrayList<>();
        final List<Properties> capturedCreateProperties = new ArrayList<>();

        /**
         * Instantiate the A with the given configuration and the mockProducer to return
         *
         * @param mockKafkaStreams the mocked Kafka Streams to return
         */
        public MockStreamsSupplier(final KafkaStreams mockKafkaStreams) {
            this.mockKafkaStreams = mockKafkaStreams;
        }


        @Override
        public KafkaStreams apply(final Topology topology, final Properties properties) {
            capturedCreateTopologies.add(topology);
            capturedCreateProperties.add(properties);
            return mockKafkaStreams;
        }
    }

    @Test
    @DisplayName("checks the KSML 1.x store state in the state directory of the application")
    void checksKsml1StoreStateOfApplication() {
        final var props = new HashMap<String, Object>(INPUT_CONFIG_WITHOUT_PATTERNS);
        props.put(StreamsConfig.STATE_DIR_CONFIG, stateDirectory.toString());
        final var windowStore = new WindowStateStoreDefinition("window_store", true, true, Duration.ofHours(1), Duration.ofMinutes(1), false, UserType.UNKNOWN, UserType.UNKNOWN, false, true);

        KafkaStreamsRunner.checkKsml1StoreState(new StreamsConfig(props), "test-id", List.of(windowStore), List.of(windowStore), List.of(),
                new StoreUpgrade.TopologyNames(List.of(windowStore.name()), List.of(), List.of("test")), false, List::of);

        assertThat(stateDirectory.resolve("test-id").resolve(StoreUpgrade.MARKER_FILE)).exists();
    }

    @Test
    @DisplayName("lists the topics of the cluster for the KSML 1.x state check, and closes the admin client")
    void listsTopics() {
        final var admin = mock(Admin.class);
        final var result = mock(ListTopicsResult.class);
        when(result.names()).thenReturn(KafkaFuture.completedFuture(Set.of("test-id-store-changelog")));
        when(admin.listTopics()).thenReturn(result);

        assertThat(KafkaStreamsRunner.listTopics(new StreamsConfig(INPUT_CONFIG_WITHOUT_PATTERNS), _ -> admin)).containsExactly("test-id-store-changelog");
        verify(admin).close();
    }

    static Stream<Arguments> listTopicsFailures() {
        return Stream.of(
                Arguments.of(named("listing fails", (Function<StreamsConfig, Admin>) _ -> {
                    final var admin = mock(Admin.class);
                    final var result = mock(ListTopicsResult.class);
                    final var future = new KafkaFutureImpl<Set<String>>();
                    future.completeExceptionally(new TopicAuthorizationException("not allowed"));
                    when(result.names()).thenReturn(future);
                    when(admin.listTopics()).thenReturn(result);
                    return admin;
                })),
                Arguments.of(named("admin client can't be created", (Function<StreamsConfig, Admin>) _ -> {
                    throw new KafkaException("Failed to create new KafkaAdminClient");
                })));
    }

    @ParameterizedTest
    @MethodSource("listTopicsFailures")
    @DisplayName("throws a KSML error when it can't list the topics, for the KSML 1.x state check to handle")
    void throwsWhenTopicsCantBeListed(Function<StreamsConfig, Admin> adminFactory) {
        final var streamsConfig = new StreamsConfig(INPUT_CONFIG_WITHOUT_PATTERNS);

        assertThatThrownBy(() -> KafkaStreamsRunner.listTopics(streamsConfig, adminFactory))
                .isInstanceOf(io.axual.ksml.exception.ExecutionException.class)
                .hasMessageMatching(".*Could not list the topics of the cluster: (not allowed|Failed to create new KafkaAdminClient)");
    }

    @Test
    @DisplayName("creates the admin client of the KSML 1.x state check with the client supplier of Kafka Streams")
    void createsAdminWithClientSupplierOfKafkaStreams() {
        final var props = new HashMap<String, Object>(INPUT_CONFIG_WITH_CURRENT_PATTERNS);
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(StreamsConfig.DEFAULT_CLIENT_SUPPLIER_CONFIG, KSMLClientSupplier.class.getCanonicalName());

        try (final var admin = KafkaStreamsRunner.createAdmin(new StreamsConfig(props))) {
            assertThat(admin).isInstanceOf(ResolvingAdmin.class);
        }
    }

    @Test
    @DisplayName("gives a new descriptor topic the replication factor and the topic settings of internal topics")
    void descriptorTopicSettings() {
        final var props = new HashMap<String, Object>(INPUT_CONFIG_WITHOUT_PATTERNS);
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        assertThat(KafkaStreamsRunner.descriptorTopicSettings(new StreamsConfig(props)))
                .isEqualTo(new KafkaDescriptorTopic.TopicSettings(Optional.empty(), Map.of()));

        props.put(StreamsConfig.REPLICATION_FACTOR_CONFIG, 3);
        props.put(StreamsConfig.topicPrefix("min.insync.replicas"), 2);
        props.put(StreamsConfig.topicPrefix("retention.ms"), null);
        assertThat(KafkaStreamsRunner.descriptorTopicSettings(new StreamsConfig(props)))
                .isEqualTo(new KafkaDescriptorTopic.TopicSettings(Optional.of((short) 3), Map.of("min.insync.replicas", "2")));
    }

    static Stream<Arguments> wipesTasksData() {
        return Stream.of(
                Arguments.of(named("at least once", Map.of()), false),
                Arguments.of(named("exactly once", Map.of(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2)), true),
                Arguments.of(named("exactly once with transactional state stores", Map.of(
                        StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2,
                        StreamsConfig.TRANSACTIONAL_STATE_STORES_CONFIG, "true")), false));
    }

    @ParameterizedTest
    @MethodSource("wipesTasksData")
    @DisplayName("knows when Kafka Streams deletes a task whose logged store has no changelog offset")
    void wipesTasks(Map<String, Object> config, boolean expected) {
        final var props = new HashMap<String, Object>(INPUT_CONFIG_WITHOUT_PATTERNS);
        props.putAll(config);

        assertThat(KafkaStreamsRunner.wipesTasks(new StreamsConfig(props))).isEqualTo(expected);
    }

    static Stream<Arguments> storeFormatData() {
        return Stream.of(
                Arguments.of(named("HEADERS", "HEADERS"), true),
                Arguments.of(named("headers in lower case", "headers"), true),
                Arguments.of(named("DEFAULT", "DEFAULT"), false),
                Arguments.of(named("not set", null), false));
    }

    @ParameterizedTest
    @DisplayName("dsl.store.format decides whether declared stores use the headers-aware format")
    @MethodSource("storeFormatData")
    void headersStoreFormat(String storeFormat, boolean expected) {
        final var props = new HashMap<String, Object>(INPUT_CONFIG_WITHOUT_PATTERNS);
        if (storeFormat != null) props.put(StreamsConfig.DSL_STORE_FORMAT_CONFIG, storeFormat);

        assertThat(KafkaStreamsRunner.headersStoreFormat(new StreamsConfig(props))).isEqualTo(expected);
    }

    // default.dsl.store is deprecated, but Kafka Streams still reads it, so the test uses its name
    static Stream<Arguments> dslStoresInMemoryData() {
        final var inMemory = BuiltInDslStoreSuppliers.InMemoryDslStoreSuppliers.class.getName();
        final var rocksDb = BuiltInDslStoreSuppliers.RocksDBDslStoreSuppliers.class.getName();
        return Stream.of(
                Arguments.of(named("not set", Map.of()), false),
                Arguments.of(named("in-memory suppliers", Map.of(StreamsConfig.DSL_STORE_SUPPLIERS_CLASS_CONFIG, inMemory)), true),
                Arguments.of(named("RocksDB suppliers", Map.of(StreamsConfig.DSL_STORE_SUPPLIERS_CLASS_CONFIG, rocksDb)), false),
                Arguments.of(named("default.dsl.store in_memory", Map.of("default.dsl.store", "in_memory")), true),
                Arguments.of(named("suppliers class over default.dsl.store", Map.of(
                        StreamsConfig.DSL_STORE_SUPPLIERS_CLASS_CONFIG, rocksDb,
                        "default.dsl.store", "in_memory")), false));
    }

    @ParameterizedTest
    @MethodSource("dslStoresInMemoryData")
    @DisplayName("knows when Kafka Streams makes the stores it chooses the type of in-memory")
    void dslStoresInMemory(Map<String, Object> config, boolean expected) {
        final var props = new HashMap<String, Object>(INPUT_CONFIG_WITHOUT_PATTERNS);
        props.putAll(config);

        assertThat(KafkaStreamsRunner.dslStoresInMemory(new StreamsConfig(props))).isEqualTo(expected);
    }
}
