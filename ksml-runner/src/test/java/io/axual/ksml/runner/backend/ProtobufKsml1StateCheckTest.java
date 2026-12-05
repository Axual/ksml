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
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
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

        assertThatThrownBy(() -> check(topics))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("Internal topic " + CHANGELOG + " holds Protobuf data that KSML 1.x wrote")
                .hasMessageContaining("KSML 2.0 can not read this data")
                .hasMessageContaining("kafka-streams-application-reset.sh")
                .hasMessageContaining("delete the local state")
                .hasMessageContaining("'Upgrading to 2.0.0'");
    }

    @Test
    void stopsWhenAProtobufValueComesFromKsml1() {
        addTopic(CHANGELOG, consumerRecord(CHANGELOG, 0, "key".getBytes(), KSML1_DATA_LONG_ID));
        final var topics = List.of(new Topic(CHANGELOG, false, true));

        assertThatThrownBy(() -> check(topics)).hasMessageContaining(CHANGELOG);
    }

    @Test
    void startsWithDataOfThisVersion() {
        addTopic(CHANGELOG, consumerRecord(CHANGELOG, 0, KSML2_DATA, KSML2_DATA));

        assertThatCode(() -> check(List.of(new Topic(CHANGELOG, true, true)))).doesNotThrowAnyException();
        assertThat(warnings()).isEmpty();
    }

    @Test
    void startsWithAnEmptyTopic() {
        addTopic(CHANGELOG);

        assertThatCode(() -> check(List.of(new Topic(CHANGELOG, true, true)))).doesNotThrowAnyException();
        assertThat(warnings()).isEmpty();
        verify(consumer, never()).poll(any(Duration.class));
    }

    @Test
    void startsWhenTheTopicDoesNotExist() {
        assertThatCode(() -> check(List.of(new Topic(CHANGELOG, true, true)))).doesNotThrowAnyException();
        assertThat(warnings()).isEmpty();
    }

    @Test
    void skipsTombstonesAndStopsAtTheFirstKsml1Value() {
        addTopic(CHANGELOG, consumerRecord(CHANGELOG, 0, "a".getBytes(), null), consumerRecord(CHANGELOG, 1, "b".getBytes(), new byte[0]),
                consumerRecord(CHANGELOG, 2, "c".getBytes(), KSML1_DATA));
        final var topics = List.of(new Topic(CHANGELOG, false, true));

        assertThatThrownBy(() -> check(topics)).hasMessageContaining(CHANGELOG);
    }

    @Test
    void startsWhenTheTopicHasOnlyTombstones() {
        addTopic(CHANGELOG, consumerRecord(CHANGELOG, 0, "a".getBytes(), null), consumerRecord(CHANGELOG, 1, "b".getBytes(), null));

        assertThatCode(() -> check(List.of(new Topic(CHANGELOG, false, true)))).doesNotThrowAnyException();
        assertThat(warnings()).isEmpty();
    }

    @Test
    void looksOnlyAtTheProtobufSide() {
        // A long or registry Avro value starts with 0 too, so the side that is not Protobuf must not count
        addTopic(REPARTITION, consumerRecord(REPARTITION, 0, KSML2_DATA, OTHER_DATA));

        assertThatCode(() -> check(List.of(new Topic(REPARTITION, true, false)))).doesNotThrowAnyException();
    }

    @Test
    void namesEveryTopicWithKsml1Data() {
        addTopic(CHANGELOG, consumerRecord(CHANGELOG, 0, KSML1_DATA, KSML1_DATA));
        addTopic(REPARTITION, consumerRecord(REPARTITION, 0, KSML1_DATA, KSML1_DATA));
        final var topics = List.of(new Topic(CHANGELOG, true, true), new Topic(REPARTITION, true, false));

        assertThatThrownBy(() -> check(topics))
                .hasMessageContaining("Internal topics " + CHANGELOG + ", " + REPARTITION + " hold Protobuf data that KSML 1.x wrote");
    }

    @Test
    void onlyWarnsWhenATopicCanNotBeRead() {
        addTopic(CHANGELOG, consumerRecord(CHANGELOG, 0, KSML1_DATA, KSML1_DATA));
        consumer.setPollException(new TopicAuthorizationException(Set.of(CHANGELOG)));

        assertThatCode(() -> check(List.of(new Topic(CHANGELOG, true, true)))).doesNotThrowAnyException();
        assertThat(warnings()).singleElement().asString()
                .contains(CHANGELOG, "starting anyway", "Not authorized to access topics: [" + CHANGELOG + "]");
    }

    @Test
    void onlyWarnsWhenNoRecordComesInTime() {
        // The end offset says there is a record, but the poll never gives it
        consumer.updatePartitions(CHANGELOG, List.of(new PartitionInfo(CHANGELOG, 0, null, null, null)));
        consumer.updateBeginningOffsets(Map.of(new TopicPartition(CHANGELOG, 0), 0L));
        consumer.updateEndOffsets(Map.of(new TopicPartition(CHANGELOG, 0), 1L));

        assertThatCode(() -> check(List.of(new Topic(CHANGELOG, true, true)))).doesNotThrowAnyException();
        assertThat(warnings()).singleElement().asString().contains(CHANGELOG, "no record was read within");
    }

    @Test
    void onlyWarnsWhenTheConsumerCanNotBeCreated() {
        final var topics = List.of(new Topic(CHANGELOG, true, true));

        assertThatCode(() -> ProtobufKsml1StateCheck.check(topics, () -> {
            throw new IllegalStateException("no bootstrap servers");
        }, TIME_LIMIT)).doesNotThrowAnyException();
        assertThat(warnings()).singleElement().asString().contains(CHANGELOG, "no bootstrap servers");
    }

    @Test
    void readsOnlyTheListedTopics() {
        addTopic(CHANGELOG, consumerRecord(CHANGELOG, 0, KSML2_DATA, KSML2_DATA));
        addTopic(REPARTITION, consumerRecord(REPARTITION, 0, KSML1_DATA, KSML1_DATA));

        assertThatCode(() -> check(List.of(new Topic(CHANGELOG, true, true)))).doesNotThrowAnyException();
        verify(consumer, never()).partitionsFor(eq(REPARTITION), any(Duration.class));
    }

    @Test
    void createsNoConsumerWithoutProtobufInternalTopics() {
        final var created = new AtomicInteger();

        ProtobufKsml1StateCheck.check(List.of(), () -> {
            created.incrementAndGet();
            return consumer;
        }, TIME_LIMIT);

        assertThat(created).hasValue(0);
    }

    @Test
    void closesTheConsumer() {
        addTopic(CHANGELOG, consumerRecord(CHANGELOG, 0, KSML1_DATA, KSML1_DATA));
        final var topics = List.of(new Topic(CHANGELOG, true, true));

        assertThatThrownBy(() -> check(topics)).isInstanceOf(ExecutionException.class);
        assertThat(consumer.closed()).isTrue();
    }

    private void check(List<Topic> topics) {
        ProtobufKsml1StateCheck.check(topics, () -> consumer, TIME_LIMIT);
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
