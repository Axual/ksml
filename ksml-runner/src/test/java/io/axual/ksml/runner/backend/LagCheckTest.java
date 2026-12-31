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
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class LagCheckTest {
    private static final String APP = "myapp";
    private static final String UNUSED = "myapp-orders_main_step2-repartition";

    private final Logger logger = (Logger) LoggerFactory.getLogger(LagCheck.class);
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

    private static List<String> check(FakeKafka kafka, Map<TopicPartition, Long> committed) {
        return check(kafka, committed, Duration.ofSeconds(30));
    }

    private static List<String> check(FakeKafka kafka, Map<TopicPartition, Long> committed, Duration deadline) {
        try (final var lagCheck = new LagCheck(new StartupAdmin(kafka::admin, StartupDeadline.in(deadline)), kafka::consumer, APP,
                topic -> "acme-" + topic, Duration.ofSeconds(10))) {
            return lagCheck.check(List.of(UNUSED), LagCheck.Kind.UNUSED, committed);
        }
    }

    private static Map<TopicPartition, Long> offsets(long partition0, long partition1) {
        return Map.of(new TopicPartition(UNUSED, 0), partition0, new TopicPartition(UNUSED, 1), partition1);
    }

    @Test
    @DisplayName("finds the repartition and subscription topics of the namespaces and of Kafka Streams in 1.x, that the topology doesn't read")
    void findsUnusedTopics() {
        final var listed = List.of(
                "myapp-orders_main_step2-repartition",
                "myapp-orders_main_step3-subscription-registration-topic",
                "myapp-orders_main_step3-subscription-response-topic",
                "myapp-KSTREAM-REPARTITION-0000000003-repartition",
                // Read by the topology
                "myapp-orders_main_groupBy-repartition",
                // Changelog topics are not read by the group
                "myapp-orders_main_step2-changelog",
                // Not of a namespace of the application: another application whose id starts the same way
                "myapp-x-other_main_step2-repartition",
                "myapp-KSTREAM-REPARTITION-00x-repartition",
                "myapp-ksml-state",
                "orders");

        assertThat(LagCheck.unusedTopics(APP, Set.of("orders"), Set.of("myapp-orders_main_groupBy-repartition"), listed)).containsExactly(
                "myapp-KSTREAM-REPARTITION-0000000003-repartition",
                "myapp-orders_main_step2-repartition",
                "myapp-orders_main_step3-subscription-registration-topic",
                "myapp-orders_main_step3-subscription-response-topic");
    }

    @Test
    @DisplayName("stops for records after the committed offset, with the full topic name and the partitions with lag")
    void stopsForLag() {
        final var kafka = new FakeKafka().topic(UNUSED, 2)
                .withRecord(UNUSED, 0, "k", "a").withRecord(UNUSED, 1, "k", "b").withRecord(UNUSED, 1, "k", "c").withRecord(UNUSED, 1, "k", "d");

        assertThat(check(kafka, offsets(1, 1))).singleElement().asString()
                .startsWith("- Repartition topic 'acme-" + UNUSED + "' has a lag of 2 (partition 1), and no step reads it anymore.")
                .contains("start KSML 1.x again, stop the producers, wait until the lag is 0", "If you renamed a step or pipeline in 2.x");
    }

    @Test
    @DisplayName("starts at the first offset when Kafka removed records after the committed offset, and warns about them")
    void startsAtTheFirstOffsetAfterRetention() {
        final var kafka = new FakeKafka().topic(UNUSED, 2);
        for (var i = 0; i < 10; i++) kafka.withRecord(UNUSED, 1, "k", "v" + i);
        kafka.deleteBefore(UNUSED, 1, 8);

        assertThat(check(kafka, offsets(0, 2))).singleElement().asString()
                .startsWith("- Repartition topic 'acme-" + UNUSED + "' has a lag of 2 (partition 1), and no step reads it anymore.");
        assertThat(warnings()).singleElement().asString().contains("Kafka removed records of the topic acme-" + UNUSED, "{1=6}");
    }

    @Test
    @DisplayName("passes when Kafka removed all records after the committed offset")
    void passesWhenRetentionRemovedAllRecords() {
        final var kafka = new FakeKafka().topic(UNUSED, 2);
        for (var i = 0; i < 5; i++) kafka.withRecord(UNUSED, 1, "k", "v" + i);
        kafka.deleteBefore(UNUSED, 1, 5);

        assertThat(check(kafka, offsets(0, 2))).isEmpty();
        assertThat(warnings()).singleElement().asString().contains("{1=3}");
    }

    @Test
    @DisplayName("passes when the lag is only transaction markers and aborted records")
    void passesForMarkersOnly() {
        final var kafka = new FakeKafka().topic(UNUSED, 2).withRecord(UNUSED, 0, "k", "a").markers(UNUSED, 0, 3);

        assertThat(check(kafka, offsets(1, 0))).isEmpty();
    }

    @Test
    @DisplayName("passes without lag, and for a topic that is gone")
    void passesWithoutLag() {
        assertThat(check(new FakeKafka().topic(UNUSED, 2).withRecord(UNUSED, 0, "k", "a"), offsets(1, 0))).isEmpty();
        assertThat(check(new FakeKafka(), offsets(1, 0))).isEmpty();
    }

    @Test
    @DisplayName("stops when the group has no committed offsets at all and the topic has records")
    void stopsWithoutAnyOffsets() {
        final var kafka = new FakeKafka().topic(UNUSED, 2).withRecord(UNUSED, 1, "k", "a");

        assertThat(check(kafka, Map.of())).singleElement().asString()
                .contains("'acme-" + UNUSED + "' has records", "has no committed offsets at all", "7 days", "or reset the application");
    }

    @Test
    @DisplayName("passes when the group has no committed offsets at all and the topic has only markers")
    void passesWithoutAnyOffsetsForEmptyTopic() {
        final var kafka = new FakeKafka().topic(UNUSED, 2).markers(UNUSED, 1, 2);

        assertThat(check(kafka, Map.of())).isEmpty();
    }

    @Test
    @DisplayName("warns for a partition without a committed offset when the group has offsets on other topics")
    void warnsForMissingOffset() {
        final var kafka = new FakeKafka().topic(UNUSED, 2).withRecord(UNUSED, 0, "k", "a").withRecord(UNUSED, 1, "k", "b");

        assertThat(check(kafka, Map.of(new TopicPartition(UNUSED, 0), 1L, new TopicPartition("myapp-other-repartition", 0), 5L))).isEmpty();
        assertThat(warnings()).singleElement().asString().contains("no committed offset for partition [1] of the topic acme-" + UNUSED);
    }

    @Test
    @DisplayName("stops on a transaction that is still open, with transaction.timeout.ms")
    void stopsForOpenTransaction() {
        final var kafka = new FakeKafka().topic(UNUSED, 1).openTransaction(UNUSED, 0, 2);

        assertThat(check(kafka, Map.of(new TopicPartition(UNUSED, 0), 0L))).singleElement().asString()
                .contains("has a transaction of KSML 1.x that is still open", "transaction.timeout.ms (10000 ms)");
    }

    @Test
    @DisplayName("stops when it can't read the topic to the end, and gives the ways out")
    void stopsWhenReadFails() {
        final var kafka = new FakeKafka().topic(UNUSED, 1).withRecord(UNUSED, 0, "k", "a");
        final var consumer = kafka.consumer();
        consumer.setPollException(new TopicAuthorizationException("Not authorized to access topics: [" + UNUSED + "]"));

        try (final var lagCheck = new LagCheck(new StartupAdmin(kafka::admin, StartupDeadline.in(Duration.ofSeconds(30))), () -> consumer, APP,
                topic -> "acme-" + topic, Duration.ofSeconds(10))) {
            assertThat(lagCheck.check(List.of(UNUSED), LagCheck.Kind.UNUSED, Map.of(new TopicPartition(UNUSED, 0), 0L))).singleElement().asString()
                    .startsWith("- KSML could not read the repartition topic 'acme-" + UNUSED + "' to the end to check its lag: Not authorized")
                    .contains("ksml.startupChecksTimeoutSeconds", "startupProbe.failureThreshold", "delete the topic");
        }
    }

    @Test
    @DisplayName("gives a problem line with the topic when an admin call fails, and still checks the other topics")
    void givesProblemWhenAdminCallFails() {
        final var other = "myapp-orders_main_step3-repartition";
        final var kafka = new FakeKafka().topic(UNUSED, 1).withRecord(UNUSED, 0, "k", "a").topic(other, 1).withRecord(other, 0, "k", "a")
                .describeError(UNUSED, new TopicAuthorizationException("Not authorized to access topics: [" + UNUSED + "]"));

        try (final var lagCheck = new LagCheck(new StartupAdmin(kafka::admin, StartupDeadline.in(Duration.ofSeconds(30))), kafka::consumer, APP,
                topic -> "acme-" + topic, Duration.ofSeconds(10))) {
            final var problems = lagCheck.check(List.of(UNUSED, other), LagCheck.Kind.UNUSED,
                    Map.of(new TopicPartition(UNUSED, 0), 0L, new TopicPartition(other, 0), 0L));

            assertThat(problems).hasSize(2);
            assertThat(problems.get(0))
                    .startsWith("- KSML could not read the repartition topic 'acme-" + UNUSED + "' to the end to check its lag: Not authorized")
                    .contains("delete the topic");
            assertThat(problems.get(1)).startsWith("- Repartition topic 'acme-" + other + "' has a lag of 1 (partition 0)");
        }
    }
}
