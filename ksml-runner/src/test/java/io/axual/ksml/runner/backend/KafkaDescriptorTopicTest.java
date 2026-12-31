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
import io.axual.ksml.client.exception.NotSupportedException;
import io.axual.ksml.exception.ExecutionException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.CreateTopicsResult;
import org.apache.kafka.clients.admin.DescribeConfigsResult;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.internals.KafkaFutureImpl;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class KafkaDescriptorTopicTest {
    private static final String TOPIC = "app-ksml-descriptors";
    private static final TopicPartition PARTITION = new TopicPartition(TOPIC, 0);

    private final Admin admin = mock(Admin.class);
    private final MockConsumer<byte[], byte[]> consumer = new MockConsumer<>("earliest");
    private final MockProducer<byte[], byte[]> producer = new MockProducer<>(true, null, new ByteArraySerializer(), new ByteArraySerializer());
    private final KafkaDescriptorTopic topic = new KafkaDescriptorTopic(() -> admin, () -> consumer, () -> producer,
            new KafkaDescriptorTopic.TopicSettings(Optional.of((short) 3), Map.of("min.insync.replicas", "2")), StartupDeadline.in(Duration.ofSeconds(1)));
    private final Logger logger = (Logger) LoggerFactory.getLogger(KafkaDescriptorTopic.class);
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

    private static <T> KafkaFuture<T> failed(Throwable error) {
        final var future = new KafkaFutureImpl<T>();
        future.completeExceptionally(error);
        return future;
    }

    private void givenDescribe(KafkaFuture<Map<String, TopicDescription>> result) {
        final var describe = mock(DescribeTopicsResult.class);
        when(describe.allTopicNames()).thenReturn(result);
        when(admin.describeTopics(any(Collection.class))).thenReturn(describe);
    }

    private void givenConfigs(KafkaFuture<Map<ConfigResource, Config>> result) {
        final var configs = mock(DescribeConfigsResult.class);
        when(configs.all()).thenReturn(result);
        when(admin.describeConfigs(any(Collection.class))).thenReturn(configs);
    }

    private static KafkaFuture<Map<ConfigResource, Config>> cleanupPolicy(String policy) {
        return KafkaFuture.completedFuture(Map.of(new ConfigResource(ConfigResource.Type.TOPIC, TOPIC),
                new Config(List.of(new ConfigEntry("cleanup.policy", policy)))));
    }

    private ArgumentCaptor<Collection<NewTopic>> givenCreate(KafkaFuture<Void> result) {
        final var create = mock(CreateTopicsResult.class);
        when(create.all()).thenReturn(result);
        @SuppressWarnings("unchecked") final ArgumentCaptor<Collection<NewTopic>> captor = ArgumentCaptor.forClass(Collection.class);
        when(admin.createTopics(captor.capture())).thenReturn(create);
        return captor;
    }

    @SafeVarargs
    private void givenRecords(ConsumerRecord<byte[], byte[]>... records) {
        consumer.updatePartitions(TOPIC, List.of(new PartitionInfo(TOPIC, 0, null, null, null)));
        consumer.updateBeginningOffsets(Map.of(PARTITION, 0L));
        consumer.updateEndOffsets(Map.of(PARTITION, (long) records.length));
        consumer.schedulePollTask(() -> {
            for (final var consumerRecord : records) consumer.addRecord(consumerRecord);
        });
    }

    private static ConsumerRecord<byte[], byte[]> consumerRecord(long offset, String key, String value) {
        return new ConsumerRecord<>(TOPIC, 0, offset, key.getBytes(StandardCharsets.UTF_8), value == null ? null : value.getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void createsACompactedTopicWithOnePartition() {
        givenDescribe(failed(new UnknownTopicOrPartitionException("no topic")));
        final var created = givenCreate(KafkaFuture.completedFuture(null));

        topic.create(TOPIC);

        final var newTopic = created.getValue().iterator().next();
        assertThat(newTopic.name()).isEqualTo(TOPIC);
        assertThat(newTopic.numPartitions()).isEqualTo(1);
        assertThat(newTopic.replicationFactor()).isEqualTo((short) 3);
        assertThat(newTopic.configs()).containsEntry("cleanup.policy", "compact").containsEntry("min.insync.replicas", "2");
    }

    @Test
    void doesNotCreateATopicThatExists() {
        givenDescribe(KafkaFuture.completedFuture(Map.of()));
        givenConfigs(cleanupPolicy("compact"));

        topic.create(TOPIC);

        verify(admin, never()).createTopics(any());
        assertThat(appender.list).noneMatch(event -> event.getLevel() == Level.WARN);
    }

    @Test
    void warnsWhenATopicThatExistsIsNotCompacted() {
        givenDescribe(KafkaFuture.completedFuture(Map.of()));
        givenConfigs(cleanupPolicy("delete"));

        topic.create(TOPIC);

        assertThat(appender.list).anyMatch(event -> event.getLevel() == Level.WARN
                && event.getFormattedMessage().contains("cleanup.policy=delete"));
    }

    @Test
    void acceptsATopicWhoseConfigsCanNotBeRead() {
        givenDescribe(KafkaFuture.completedFuture(Map.of()));
        givenConfigs(failed(new TopicAuthorizationException("no DescribeConfigs")));

        assertThatCode(() -> topic.create(TOPIC)).doesNotThrowAnyException();
        assertThat(appender.list).noneMatch(event -> event.getLevel() == Level.WARN);
    }

    @Test
    void acceptsAnAdminThatCanNotReadConfigs() {
        givenDescribe(KafkaFuture.completedFuture(Map.of()));
        when(admin.describeConfigs(any(Collection.class))).thenThrow(new NotSupportedException("ResolvingAdmin does not support describeConfigs"));

        assertThatCode(() -> topic.create(TOPIC)).doesNotThrowAnyException();
        verify(admin, never()).createTopics(any());
    }

    @Test
    void acceptsATopicWhoseConfigsAreNotReadInTime() {
        givenDescribe(KafkaFuture.completedFuture(Map.of()));
        givenConfigs(new KafkaFutureImpl<>());

        assertThatCode(() -> topic.create(TOPIC)).doesNotThrowAnyException();
    }

    @Test
    void acceptsATopicThatAnotherInstanceCreatedFirst() {
        givenDescribe(failed(new UnknownTopicOrPartitionException("no topic")));
        givenCreate(failed(new TopicExistsException("exists")));

        assertThatCode(() -> topic.create(TOPIC)).doesNotThrowAnyException();
    }

    @Test
    void stopsWhenTheTopicCanNotBeCreated() {
        givenDescribe(failed(new UnknownTopicOrPartitionException("no topic")));
        givenCreate(failed(new TopicAuthorizationException("not allowed")));

        assertThatThrownBy(() -> topic.create(TOPIC))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("KSML could not create topic app-ksml-descriptors, where it keeps the Protobuf descriptors of its state: not allowed");
    }

    @Test
    void readsTheLastValueOfEachKey() {
        givenRecords(consumerRecord(0, "a", "1"), consumerRecord(1, "b", "2"), consumerRecord(2, "a", "3"), consumerRecord(3, "b", null));

        final var records = topic.read(TOPIC);

        assertThat(records).containsOnlyKeys("a");
        assertThat(new String(records.get("a"), StandardCharsets.UTF_8)).isEqualTo("3");
    }

    @Test
    void readsAnEmptyTopic() {
        consumer.updatePartitions(TOPIC, List.of(new PartitionInfo(TOPIC, 0, null, null, null)));
        consumer.updateBeginningOffsets(Map.of(PARTITION, 0L));
        consumer.updateEndOffsets(Map.of(PARTITION, 0L));

        assertThat(topic.read(TOPIC)).isEmpty();
    }

    @Test
    void stopsWhenTheTopicIsNotReadInTime() {
        consumer.updatePartitions(TOPIC, List.of(new PartitionInfo(TOPIC, 0, null, null, null)));
        consumer.updateBeginningOffsets(Map.of(PARTITION, 0L));
        consumer.updateEndOffsets(Map.of(PARTITION, 5L));

        assertThatThrownBy(() -> topic.read(TOPIC))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("KSML could not read topic app-ksml-descriptors");
    }

    @Test
    void takesOnlyTheTimeThatIsLeftOfTheStartupChecks() {
        givenRecords(consumerRecord(0, "a", "1"));
        final var late = new KafkaDescriptorTopic(() -> admin, () -> consumer, () -> producer,
                new KafkaDescriptorTopic.TopicSettings(Optional.empty(), Map.of()), StartupDeadline.in(Duration.ZERO));

        assertThatThrownBy(() -> late.read(TOPIC))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("KSML could not read topic app-ksml-descriptors");
    }

    @Test
    void stopsWhenTheTopicMayNotBeRead() {
        givenRecords(consumerRecord(0, "a", "1"));
        consumer.setPollException(new TopicAuthorizationException("not allowed"));

        assertThatThrownBy(() -> topic.read(TOPIC)).hasMessageContaining("KSML could not read topic app-ksml-descriptors");
    }

    @Test
    void tellsWhetherATopicHasRecords() {
        final var changelog = new TopicPartition("app-store-changelog", 0);
        consumer.updatePartitions(changelog.topic(), List.of(new PartitionInfo(changelog.topic(), 0, null, null, null)));
        consumer.updateBeginningOffsets(Map.of(changelog, 4L));
        consumer.updateEndOffsets(Map.of(changelog, 4L));

        assertThat(topic.hasRecords(changelog.topic())).isFalse();
        consumer.updateEndOffsets(Map.of(changelog, 5L));
        assertThat(topic.hasRecords(changelog.topic())).isTrue();
        assertThat(topic.hasRecords("app-missing-changelog")).isFalse();
    }

    @Test
    void writesRecordsAndTombstones() {
        final var records = new LinkedHashMap<String, byte[]>();
        records.put("a", new byte[]{1});
        records.put("b", null);

        topic.write(TOPIC, records);

        assertThat(producer.history()).hasSize(2);
        assertThat(new String(producer.history().get(0).key(), StandardCharsets.UTF_8)).isEqualTo("a");
        assertThat(producer.history().get(1).value()).isNull();
    }

    @Test
    void stopsWhenTheRecordsCanNotBeWritten() {
        final var failing = new MockProducer<byte[], byte[]>(false, null, new ByteArraySerializer(), new ByteArraySerializer());
        final var writer = new KafkaDescriptorTopic(() -> admin, () -> consumer, () -> failing,
                new KafkaDescriptorTopic.TopicSettings(Optional.empty(), Map.of()), StartupDeadline.in(Duration.ofSeconds(1)));
        failing.sendException = new TopicAuthorizationException("not allowed");

        final var records = Map.of("a", new byte[]{1});
        assertThatThrownBy(() -> writer.write(TOPIC, records))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("KSML could not write to topic app-ksml-descriptors");
    }

    @Test
    @DisplayName("waits at least the write time for an ack when the checks used up the deadline, without a flush, and closes the producer without a wait")
    void waitsAtLeastTheWriteTimeForAnAck() {
        final var closeTimeout = new AtomicReference<Duration>();
        // No autoComplete, so the send gets no ack until the test completes it
        final var lateAck = new MockProducer<byte[], byte[]>(false, null, new ByteArraySerializer(), new ByteArraySerializer()) {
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
        final var writer = new KafkaDescriptorTopic(() -> admin, () -> consumer, () -> lateAck,
                new KafkaDescriptorTopic.TopicSettings(Optional.empty(), Map.of()), StartupDeadline.in(Duration.ZERO));
        // Acks the send only after the write started to wait for it
        final var acker = new Thread(() -> await().pollDelay(Duration.ofMillis(100)).pollInterval(Duration.ofMillis(100))
                .atMost(Duration.ofSeconds(10)).until(lateAck::completeNext));
        acker.start();

        assertThatCode(() -> writer.write(TOPIC, Map.of("a", new byte[]{1}))).doesNotThrowAnyException();
        writer.close();

        assertThat(lateAck.history()).hasSize(1);
        assertThat(closeTimeout).hasValue(Duration.ZERO);
    }

    @Test
    void closesOnlyTheClientsItMade() {
        topic.close();

        verify(admin, never()).close();
        assertThat(consumer.closed()).isFalse();
    }
}
