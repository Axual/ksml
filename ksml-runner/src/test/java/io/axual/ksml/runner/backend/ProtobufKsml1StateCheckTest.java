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
import io.axual.ksml.generator.ProtobufInternalTopics.Topic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

class ProtobufKsml1StateCheckTest {
    private static final String CHANGELOG = "app-counts-changelog";
    private static final String REPARTITION = "app-step_groupByKey-repartition";
    private static final Duration TIME_LIMIT = Duration.ofMillis(300);
    // The first bytes of a Protobuf key or value: KSML 1.x wrote the registry format, this version its own marker
    private static final byte[] KSML1_DATA = {0, 0, 0, 0, 1, 10, 2};
    private static final byte[] KSML1_DATA_LONG_ID = {1, 0, 0, 0, 0, 0, 0, 0, 1, 10, 2};
    private static final byte[] KSML2_DATA = {2, 10, 2};
    private static final byte[] OTHER_DATA = {0, 0, 0, 0, 0, 0, 0, 5};

    private final MockConsumer<byte[], byte[]> consumer = spy(new MockConsumer<byte[], byte[]>("earliest"));
    private final Logger logger = (Logger) LoggerFactory.getLogger(ProtobufKsml1StateCheck.class);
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

    @Test
    void stopsWhenAProtobufKeyComesFromKsml1() {
        addTopic(CHANGELOG, consumerRecord(CHANGELOG, 0, KSML1_DATA, OTHER_DATA));
        final var topics = List.of(new Topic(CHANGELOG, true, false));

        assertThat(check(topics)).get().asString()
                .contains("Internal topic " + CHANGELOG + " holds Protobuf data that KSML 1.x wrote")
                .contains("KSML 2.0 can not read this data")
                .contains("kafka-streams-application-reset.sh")
                .contains("delete the local state")
                .contains("'Upgrading to 2.0.0'");
    }

    @Test
    void stopsWhenAProtobufValueComesFromKsml1() {
        addTopic(CHANGELOG, consumerRecord(CHANGELOG, 0, "key".getBytes(), KSML1_DATA_LONG_ID));
        final var topics = List.of(new Topic(CHANGELOG, false, true));

        assertThat(check(topics)).get().asString().contains(CHANGELOG);
    }

    @Test
    void startsWithDataOfThisVersion() {
        addTopic(CHANGELOG, consumerRecord(CHANGELOG, 0, KSML2_DATA, KSML2_DATA));

        assertThat(check(List.of(new Topic(CHANGELOG, true, true)))).isEmpty();
        assertThat(warnings()).isEmpty();
    }

    @Test
    void startsWithAnEmptyTopic() {
        addTopic(CHANGELOG);

        assertThat(check(List.of(new Topic(CHANGELOG, true, true)))).isEmpty();
        assertThat(warnings()).isEmpty();
        verify(consumer, never()).poll(any(Duration.class));
    }

    @Test
    void startsWhenTheTopicDoesNotExist() {
        assertThat(check(List.of(new Topic(CHANGELOG, true, true)))).isEmpty();
        assertThat(warnings()).isEmpty();
    }

    @Test
    void skipsTombstonesAndStopsAtTheFirstKsml1Value() {
        addTopic(CHANGELOG, consumerRecord(CHANGELOG, 0, "a".getBytes(), null), consumerRecord(CHANGELOG, 1, "b".getBytes(), new byte[0]),
                consumerRecord(CHANGELOG, 2, "c".getBytes(), KSML1_DATA));
        final var topics = List.of(new Topic(CHANGELOG, false, true));

        assertThat(check(topics)).get().asString().contains(CHANGELOG);
    }

    @Test
    void startsWhenTheTopicHasOnlyTombstones() {
        addTopic(CHANGELOG, consumerRecord(CHANGELOG, 0, "a".getBytes(), null), consumerRecord(CHANGELOG, 1, "b".getBytes(), null));

        assertThat(check(List.of(new Topic(CHANGELOG, false, true)))).isEmpty();
        assertThat(warnings()).isEmpty();
    }

    @Test
    void looksOnlyAtTheProtobufSide() {
        // A long or registry Avro value starts with 0 too, so the side that is not Protobuf must not count
        addTopic(REPARTITION, consumerRecord(REPARTITION, 0, KSML2_DATA, OTHER_DATA));

        assertThat(check(List.of(new Topic(REPARTITION, true, false)))).isEmpty();
    }

    @Test
    void namesEveryTopicWithKsml1Data() {
        addTopic(CHANGELOG, consumerRecord(CHANGELOG, 0, KSML1_DATA, KSML1_DATA));
        addTopic(REPARTITION, consumerRecord(REPARTITION, 0, KSML1_DATA, KSML1_DATA));
        final var topics = List.of(new Topic(CHANGELOG, true, true), new Topic(REPARTITION, true, false));

        assertThat(check(topics)).get().asString()
                .contains("Internal topics " + CHANGELOG + ", " + REPARTITION + " hold Protobuf data that KSML 1.x wrote");
    }

    @Test
    void onlyWarnsWhenATopicCanNotBeRead() {
        addTopic(CHANGELOG, consumerRecord(CHANGELOG, 0, KSML1_DATA, KSML1_DATA));
        consumer.setPollException(new TopicAuthorizationException(Set.of(CHANGELOG)));

        assertThat(check(List.of(new Topic(CHANGELOG, true, true)))).isEmpty();
        assertThat(warnings()).singleElement().asString()
                .contains(CHANGELOG, "starting anyway", "Not authorized to access topics: [" + CHANGELOG + "]");
    }

    @Test
    void onlyWarnsWhenNoRecordComesInTime() {
        // The end offset says there is a record, but the poll never gives it
        consumer.updatePartitions(CHANGELOG, List.of(new PartitionInfo(CHANGELOG, 0, null, null, null)));
        consumer.updateBeginningOffsets(Map.of(new TopicPartition(CHANGELOG, 0), 0L));
        consumer.updateEndOffsets(Map.of(new TopicPartition(CHANGELOG, 0), 1L));

        assertThat(check(List.of(new Topic(CHANGELOG, true, true)))).isEmpty();
        assertThat(warnings()).singleElement().asString().contains(CHANGELOG, "no record was read within");
    }

    @Test
    void onlyWarnsWhenTheConsumerCanNotBeCreated() {
        final var topics = List.of(new Topic(CHANGELOG, true, true));

        assertThat(ProtobufKsml1StateCheck.check(topics, () -> {
            throw new IllegalStateException("no bootstrap servers");
        }, deadline(), TIME_LIMIT)).isEmpty();
        assertThat(warnings()).singleElement().asString().contains(CHANGELOG, "no bootstrap servers");
    }

    @Test
    void readsOnlyTheListedTopics() {
        addTopic(CHANGELOG, consumerRecord(CHANGELOG, 0, KSML2_DATA, KSML2_DATA));
        addTopic(REPARTITION, consumerRecord(REPARTITION, 0, KSML1_DATA, KSML1_DATA));

        assertThat(check(List.of(new Topic(CHANGELOG, true, true)))).isEmpty();
        verify(consumer, never()).partitionsFor(eq(REPARTITION), any(Duration.class));
    }

    @Test
    void createsNoConsumerWithoutProtobufInternalTopics() {
        final var created = new AtomicInteger();

        ProtobufKsml1StateCheck.check(List.of(), () -> {
            created.incrementAndGet();
            return consumer;
        }, deadline(), TIME_LIMIT);

        assertThat(created).hasValue(0);
    }

    @Test
    void closesTheConsumer() {
        addTopic(CHANGELOG, consumerRecord(CHANGELOG, 0, KSML1_DATA, KSML1_DATA));
        final var topics = List.of(new Topic(CHANGELOG, true, true));

        assertThat(check(topics)).isPresent();
        assertThat(consumer.closed()).isTrue();
    }

    @Test
    void onlyWarnsForTheTopicsLeftWhenTheStartupChecksUsedTheirTime() {
        addTopic(CHANGELOG, consumerRecord(CHANGELOG, 0, KSML1_DATA, KSML1_DATA));
        addTopic(REPARTITION, consumerRecord(REPARTITION, 0, KSML1_DATA, KSML1_DATA));
        final var topics = List.of(new Topic(CHANGELOG, true, true), new Topic(REPARTITION, true, false));

        assertThat(ProtobufKsml1StateCheck.check(topics, () -> consumer, StartupDeadline.in(Duration.ZERO), TIME_LIMIT)).isEmpty();
        assertThat(warnings()).hasSize(2).allSatisfy(warning -> assertThat(warning).asString().contains("starting anyway", "startup checks used up"));
        verify(consumer, never()).poll(any(Duration.class));
    }

    @Test
    void takesNoMoreThanTheTimeLeftOfTheStartupChecks() {
        // The end offset says there is a record, but the poll never gives it
        consumer.updatePartitions(CHANGELOG, List.of(new PartitionInfo(CHANGELOG, 0, null, null, null)));
        consumer.updateBeginningOffsets(Map.of(new TopicPartition(CHANGELOG, 0), 0L));
        consumer.updateEndOffsets(Map.of(new TopicPartition(CHANGELOG, 0), 1L));
        final var started = System.nanoTime();

        assertThat(ProtobufKsml1StateCheck.check(List.of(new Topic(CHANGELOG, true, true)), () -> consumer,
                StartupDeadline.in(Duration.ofMillis(100)), Duration.ofSeconds(30))).isEmpty();
        assertThat(Duration.ofNanos(System.nanoTime() - started)).isLessThan(Duration.ofSeconds(5));
        assertThat(warnings()).singleElement().asString().contains(CHANGELOG, "starting anyway");
    }

    private Optional<String> check(List<Topic> topics) {
        return ProtobufKsml1StateCheck.check(topics, () -> consumer, deadline(), TIME_LIMIT);
    }

    private static StartupDeadline deadline() {
        return StartupDeadline.in(Duration.ofMinutes(1));
    }

    // A topic with one partition. MockConsumer only takes records of assigned partitions, so they are added at the first poll
    @SafeVarargs
    private void addTopic(String topic, ConsumerRecord<byte[], byte[]>... records) {
        final var partition = new TopicPartition(topic, 0);
        consumer.updatePartitions(topic, List.of(new PartitionInfo(topic, 0, null, null, null)));
        consumer.updateBeginningOffsets(Map.of(partition, 0L));
        consumer.updateEndOffsets(Map.of(partition, (long) records.length));
        consumer.schedulePollTask(() -> {
            for (final var consumerRecord : records) {
                if (consumer.assignment().contains(partition)) consumer.addRecord(consumerRecord);
            }
        });
    }

    private static ConsumerRecord<byte[], byte[]> consumerRecord(String topic, long offset, byte[] key, byte[] value) {
        return new ConsumerRecord<>(topic, 0, offset, key, value);
    }

    private List<ILoggingEvent> warnings() {
        return appender.list.stream().filter(event -> event.getLevel() == Level.WARN).toList();
    }
}
