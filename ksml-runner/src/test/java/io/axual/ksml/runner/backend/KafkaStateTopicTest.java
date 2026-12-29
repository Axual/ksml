package io.axual.ksml.runner.backend;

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

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.axual.ksml.exception.ExecutionException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.CreateTopicsResult;
import org.apache.kafka.clients.admin.DescribeConfigsResult;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.ListOffsetsOptions;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.internals.AutoOffsetResetStrategy;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.internals.KafkaFutureImpl;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class KafkaStateTopicTest {
    private static final String TOPIC = "app-ksml-state";
    private static final String FULL_NAME = "acme-app-ksml-state";
    private static final TopicPartition PARTITION = new TopicPartition(TOPIC, 0);

    private final Admin admin = mock(Admin.class);
    private final MockConsumer<byte[], byte[]> consumer = new MockConsumer<>(AutoOffsetResetStrategy.NONE.name());
    private final MockProducer<byte[], byte[]> producer = new MockProducer<>(true, null, new ByteArraySerializer(), new ByteArraySerializer());
    private final KafkaStateTopic topic = new KafkaStateTopic(new StartupAdmin(() -> admin, StartupDeadline.in(Duration.ofSeconds(2))),
            () -> consumer, () -> producer,
            new KafkaDescriptorTopic.TopicSettings(Optional.of((short) 3), Map.of("min.insync.replicas", "2")), TOPIC, FULL_NAME);
    private final Logger logger = (Logger) LoggerFactory.getLogger(KafkaStateTopic.class);
    private final ListAppender<ILoggingEvent> appender = new ListAppender<>();

    @BeforeEach
    void setUp() {
        appender.start();
        logger.addAppender(appender);
    }

    @AfterEach
    void tearDown() {
        logger.detachAppender(appender);
    }

    private List<String> warnings() {
        return appender.list.stream().filter(event -> event.getLevel() == Level.WARN).map(ILoggingEvent::getFormattedMessage).toList();
    }

    private static <T> KafkaFuture<T> failed(Throwable error) {
        final var future = new KafkaFutureImpl<T>();
        future.completeExceptionally(error);
        return future;
    }

    private ArgumentCaptor<Collection<NewTopic>> givenCreate(KafkaFuture<Void> result) {
        final var create = mock(CreateTopicsResult.class);
        when(create.all()).thenReturn(result);
        @SuppressWarnings("unchecked") final ArgumentCaptor<Collection<NewTopic>> captor = ArgumentCaptor.forClass(Collection.class);
        when(admin.createTopics(captor.capture())).thenReturn(create);
        return captor;
    }

    private void givenConfigs(KafkaFuture<Map<ConfigResource, Config>> result) {
        final var configs = mock(DescribeConfigsResult.class);
        when(configs.all()).thenReturn(result);
        when(admin.describeConfigs(anyCollection())).thenReturn(configs);
    }

    private static KafkaFuture<Map<ConfigResource, Config>> cleanupPolicy(String policy) {
        return KafkaFuture.completedFuture(Map.of(new ConfigResource(ConfigResource.Type.TOPIC, TOPIC),
                new Config(List.of(new ConfigEntry("cleanup.policy", policy)))));
    }

    // The topic with one partition and the given records, which the consumer gives at the first poll
    @SafeVarargs
    private void givenRecords(ConsumerRecord<byte[], byte[]>... records) {
        final var node = new Node(1, "broker", 9092);
        final var describe = mock(DescribeTopicsResult.class);
        when(describe.allTopicNames()).thenReturn(KafkaFuture.completedFuture(Map.of(TOPIC,
                new TopicDescription(TOPIC, false, List.of(new TopicPartitionInfo(0, node, List.of(node), List.of(node)))))));
        when(admin.describeTopics(anyCollection())).thenReturn(describe);
        when(admin.listOffsets(anyMap(), any(ListOffsetsOptions.class))).thenAnswer(invocation -> {
            final Map<TopicPartition, OffsetSpec> request = invocation.getArgument(0);
            final long offset = request.get(PARTITION) instanceof OffsetSpec.EarliestSpec ? 0 : records.length;
            return new ListOffsetsResult(Map.of(PARTITION, KafkaFuture.completedFuture(new ListOffsetsResult.ListOffsetsResultInfo(offset, -1, Optional.empty()))));
        });
        consumer.updateBeginningOffsets(Map.of(PARTITION, 0L));
        consumer.schedulePollTask(() -> {
            for (final var consumerRecord : records) consumer.addRecord(consumerRecord);
        });
    }

    private static ConsumerRecord<byte[], byte[]> consumerRecord(long offset, String key, String value) {
        return new ConsumerRecord<>(TOPIC, 0, offset, key.getBytes(StandardCharsets.UTF_8), value == null ? null : value.getBytes(StandardCharsets.UTF_8));
    }

    @Test
    @DisplayName("creates the topic with 1 partition, the replication factor and topic settings of Kafka Streams, and cleanup.policy=compact")
    void createsCompactedTopic() {
        final var captor = givenCreate(KafkaFuture.completedFuture(null));

        topic.prepare(false);

        final var created = captor.getValue().iterator().next();
        assertThat(created.name()).isEqualTo(TOPIC);
        assertThat(created.numPartitions()).isEqualTo(1);
        assertThat(created.replicationFactor()).isEqualTo((short) 3);
        assertThat(created.configs()).containsEntry("cleanup.policy", "compact").containsEntry("min.insync.replicas", "2");
        verify(admin, never()).describeConfigs(anyCollection());
    }

    @Test
    @DisplayName("checks the policy of a topic that exists, and doesn't create it")
    void checksPolicyOfListedTopic() {
        givenConfigs(cleanupPolicy("compact"));

        topic.prepare(true);

        verify(admin, never()).createTopics(anyCollection());
        assertThat(warnings()).isEmpty();
    }

    @Test
    @DisplayName("checks the policy of a topic that another instance created at the same time")
    void checksPolicyWhenTopicExists() {
        givenCreate(failed(new TopicExistsException("exists")));
        givenConfigs(cleanupPolicy("delete"));

        assertThatThrownBy(() -> topic.prepare(false))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("The topic '" + FULL_NAME + "' has cleanup.policy=delete");
    }

    @ParameterizedTest
    @ValueSource(strings = {"delete", "compact,delete", "delete,compact"})
    @DisplayName("stops on a policy other than exactly compact")
    void stopsOnOtherPolicy(String policy) {
        givenConfigs(cleanupPolicy(policy));

        assertThatThrownBy(() -> topic.prepare(true))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("has cleanup.policy=" + policy)
                .hasMessageContaining("needs exactly cleanup.policy=compact");
    }

    @Test
    @DisplayName("warns and goes on when the admin client doesn't support describeConfigs, as the resolving admin of Axual")
    void warnsWhenConfigsAreNotSupported() {
        when(admin.describeConfigs(anyCollection())).thenThrow(new UnsupportedOperationException("describeConfigs is not supported"));

        topic.prepare(true);

        assertThat(warnings()).singleElement().asString()
                .contains("Could not read the configs of the topic " + FULL_NAME, "describeConfigs is not supported", "cleanup.policy=compact");
    }

    @Test
    @DisplayName("warns and goes on without the right DescribeConfigs, and when the configs don't come in time")
    void warnsWhenConfigsCanNotBeRead() {
        givenConfigs(failed(new TopicAuthorizationException("not allowed")));
        topic.prepare(true);

        givenConfigs(new KafkaFutureImpl<>());
        topic.prepare(true);

        assertThat(warnings()).hasSize(2);
        assertThat(warnings().getFirst()).contains("not allowed");
        assertThat(warnings().getLast()).contains("no answer within");
    }

    @Test
    @DisplayName("stops when it can't create the topic, and names the rights it needs")
    void stopsWhenTopicCanNotBeCreated() {
        givenCreate(failed(new TopicAuthorizationException("not allowed")));

        assertThatThrownBy(() -> topic.prepare(false))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("KSML could not create the topic '" + FULL_NAME + "'")
                .hasMessageContaining("not allowed")
                .hasMessageContaining("Create, Read and Write");
    }

    @Test
    @DisplayName("reads the last value of each key, without tombstones")
    void readsLastValueOfEachKey() {
        givenRecords(consumerRecord(0, "a", "1"), consumerRecord(1, "b", "2"), consumerRecord(2, "a", "3"), consumerRecord(3, "b", null));

        final var records = topic.read();

        assertThat(records).containsOnlyKeys("a");
        assertThat(new String(records.get("a"), StandardCharsets.UTF_8)).isEqualTo("3");
    }

    @Test
    @DisplayName("reads a topic that doesn't exist or is empty as no records")
    void readsMissingOrEmptyTopic() {
        final var describe = mock(DescribeTopicsResult.class);
        when(describe.allTopicNames()).thenReturn(failed(new org.apache.kafka.common.errors.UnknownTopicOrPartitionException("no topic")));
        when(admin.describeTopics(anyCollection())).thenReturn(describe);
        assertThat(topic.read()).isEmpty();

        givenRecords();
        assertThat(topic.read()).isEmpty();
    }

    @Test
    @DisplayName("stops when it can't read the topic")
    void stopsWhenTopicCanNotBeRead() {
        givenRecords(consumerRecord(0, "a", "1"));
        consumer.setPollException(new TopicAuthorizationException("not allowed"));

        assertThatThrownBy(topic::read)
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("KSML could not read the topic '" + FULL_NAME + "'")
                .hasMessageContaining("not allowed");
    }

    @Test
    @DisplayName("writes a record to the topic and waits for it")
    void writesRecord() {
        topic.write("migration/2.0-repartition", "{\"version\":1}".getBytes(StandardCharsets.UTF_8));

        assertThat(producer.history()).singleElement().satisfies(sent -> {
            assertThat(sent.topic()).isEqualTo(TOPIC);
            assertThat(new String(sent.key(), StandardCharsets.UTF_8)).isEqualTo("migration/2.0-repartition");
        });
    }

    @Test
    @DisplayName("stops when the write fails")
    void stopsWhenWriteFails() {
        final var failing = new MockProducer<>(true, null, new ByteArraySerializer(), new ByteArraySerializer());
        failing.sendException = new TopicAuthorizationException("not allowed");
        final var writer = new KafkaStateTopic(new StartupAdmin(() -> admin, StartupDeadline.in(Duration.ofSeconds(2))), () -> consumer, () -> failing,
                new KafkaDescriptorTopic.TopicSettings(Optional.empty(), Map.of()), TOPIC, FULL_NAME);

        assertThatThrownBy(() -> writer.write("migration/2.0-repartition", new byte[]{1}))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("KSML could not write the record 'migration/2.0-repartition' to the topic '" + FULL_NAME + "': not allowed");
    }

    @Test
    @DisplayName("waits only with the time limit of the write: no flush, and the producer closes without a wait")
    void writesWithoutUnlimitedWaits() {
        final var closeTimeout = new java.util.concurrent.atomic.AtomicReference<Duration>();
        final var limited = new MockProducer<>(true, null, new ByteArraySerializer(), new ByteArraySerializer()) {
            @Override
            public synchronized void flush() {
                // flush() has no time limit; with exactly_once_v2 it can wait without end
                throw new AssertionError("flush() must not be called");
            }

            @Override
            public void close(Duration timeout) {
                closeTimeout.set(timeout);
                super.close(timeout);
            }
        };
        final var writer = new KafkaStateTopic(new StartupAdmin(() -> admin, StartupDeadline.in(Duration.ofSeconds(2))), () -> consumer, () -> limited,
                new KafkaDescriptorTopic.TopicSettings(Optional.empty(), Map.of()), TOPIC, FULL_NAME);

        writer.write("migration/2.0-repartition", new byte[]{1});
        writer.close();

        assertThat(limited.history()).hasSize(1);
        assertThat(closeTimeout).hasValue(Duration.ZERO);
    }
}
