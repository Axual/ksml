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

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeConsumerGroupsResult;
import org.apache.kafka.clients.admin.DescribeStreamsGroupsResult;
import org.apache.kafka.clients.admin.StreamsGroupDescription;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.GroupAuthorizationException;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.apache.kafka.common.internals.KafkaFutureImpl;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class GroupCheckTest {
    private static final String GROUP = "myapp";
    private static final Duration SESSION_TIMEOUT = Duration.ofMillis(300);

    private final List<Duration> sleeps = new ArrayList<>();

    private GroupCheck groupCheck(Admin admin, Duration deadline) {
        return new GroupCheck(new StartupAdmin(() -> admin, StartupDeadline.in(deadline)), Duration.ofMillis(50), Duration.ofMillis(100),
                Duration.ZERO, time -> {
            sleeps.add(time);
            GroupCheck.Sleeper.THREAD.sleep(time);
        });
    }

    private GroupCheck groupCheck(FakeKafka kafka) {
        return groupCheck(kafka.admin(), Duration.ofSeconds(30));
    }

    @Test
    @DisplayName("passes at once when the group has no members, without reading the marker")
    void passesForEmptyGroup() {
        final var kafka = new FakeKafka().members(0);

        final var result = groupCheck(kafka).check(GROUP, SESSION_TIMEOUT, () -> {
            throw new AssertionError("the marker is not read");
        });

        assertThat(result.outcome()).isEqualTo(GroupCheck.Outcome.EMPTY);
        assertThat(kafka.groupDescribes()).isEqualTo(1);
        assertThat(sleeps).isEmpty();
    }

    @Test
    @DisplayName("waits until the static member of a stopped 1.x instance left the group, and then passes")
    void waitsUntilGroupIsEmpty() {
        final var describes = new AtomicInteger();
        final var kafka = new FakeKafka().members(() -> describes.incrementAndGet() < 3 ? 1 : 0);

        final var result = groupCheck(kafka).check(GROUP, SESSION_TIMEOUT, () -> false);

        assertThat(result.outcome()).isEqualTo(GroupCheck.Outcome.EMPTY);
        assertThat(kafka.groupDescribes()).isEqualTo(3);
        assertThat(sleeps).hasSize(2).allSatisfy(sleep -> assertThat(sleep).isLessThanOrEqualTo(Duration.ofMillis(50)));
    }

    @Test
    @DisplayName("stops after session.timeout.ms and the extra wait when the group keeps its members")
    void stopsWhenMembersStay() {
        final var kafka = new FakeKafka().members(2);
        final var started = System.nanoTime();

        final var result = groupCheck(kafka).check(GROUP, SESSION_TIMEOUT, () -> false);

        final var took = Duration.ofNanos(System.nanoTime() - started);
        assertThat(result.outcome()).isEqualTo(GroupCheck.Outcome.MEMBERS);
        assertThat(result.members()).isEqualTo(2);
        assertThat(took).isBetween(Duration.ofMillis(400), Duration.ofSeconds(3));
        assertThat(result.waited()).isLessThanOrEqualTo(took);
    }

    @Test
    @DisplayName("waits no longer than the time that is left of the startup checks, less the reserve for the checks after it")
    void waitsNoLongerThanDeadline() {
        final var kafka = new FakeKafka().members(1);
        final var check = new GroupCheck(new StartupAdmin(kafka::admin, StartupDeadline.in(Duration.ofMillis(1300))), Duration.ofMillis(50),
                Duration.ofMillis(100), Duration.ofSeconds(1), GroupCheck.Sleeper.THREAD);
        final var started = System.nanoTime();

        final var result = check.check(GROUP, Duration.ofSeconds(45), () -> false);

        assertThat(result.outcome()).isEqualTo(GroupCheck.Outcome.MEMBERS);
        assertThat(Duration.ofNanos(System.nanoTime() - started)).isLessThan(Duration.ofSeconds(1));
    }

    @Test
    @DisplayName("checks the group once without waiting when the reserve takes all the time that is left")
    void checksOnceWithoutTimeLeft() {
        final var kafka = new FakeKafka().members(1);
        final var check = new GroupCheck(new StartupAdmin(kafka::admin, StartupDeadline.in(Duration.ofSeconds(2))), Duration.ofMillis(50),
                Duration.ofMillis(100), Duration.ofSeconds(5), sleeps::add);

        final var result = check.check(GROUP, SESSION_TIMEOUT, () -> false);

        assertThat(result.outcome()).isEqualTo(GroupCheck.Outcome.MEMBERS);
        assertThat(kafka.groupDescribes()).isEqualTo(1);
        assertThat(sleeps).isEmpty();
    }

    @Test
    @DisplayName("finds the marker that another 2.0 instance wrote while it waits, and goes on")
    void findsMarkerWhileWaiting() {
        final var kafka = new FakeKafka().members(1);
        final var reads = new AtomicInteger();

        final var result = groupCheck(kafka).check(GROUP, Duration.ofSeconds(45), () -> reads.incrementAndGet() == 3);

        assertThat(result.outcome()).isEqualTo(GroupCheck.Outcome.MIGRATED);
        assertThat(reads).hasValue(3);
        assertThat(sleeps).hasSize(2);
    }

    @Test
    @DisplayName("asks describeStreamsGroups for a group of group.protocol=streams (KIP-1071), empty and with members")
    void describesStreamsGroup() {
        assertThat(groupCheck(new FakeKafka().streamsGroup().members(0)).check(GROUP, SESSION_TIMEOUT, () -> false).outcome())
                .isEqualTo(GroupCheck.Outcome.EMPTY);
        assertThat(groupCheck(new FakeKafka().streamsGroup().members(1)).check(GROUP, SESSION_TIMEOUT, () -> false))
                .extracting(GroupCheck.Result::outcome, GroupCheck.Result::members)
                .containsExactly(GroupCheck.Outcome.MEMBERS, 1);
    }

    @Test
    @DisplayName("asks describeStreamsGroups when describeConsumerGroups says the group is not a consumer group")
    void describesStreamsGroupWhenNotConsumerGroup() {
        final var kafka = new FakeKafka().streamsGroup().members(1);
        final var admin = kafka.admin();
        final var consumerGroups = new KafkaFutureImpl<org.apache.kafka.clients.admin.ConsumerGroupDescription>();
        consumerGroups.completeExceptionally(new IllegalArgumentException("Group " + GROUP + " is not a consumer group (streams)."));
        when(admin.describeConsumerGroups(anyCollection())).thenReturn(new DescribeConsumerGroupsResult(Map.of(GROUP, consumerGroups)));

        final var result = groupCheck(admin, Duration.ofSeconds(30)).check(GROUP, SESSION_TIMEOUT, () -> false);

        assertThat(result.outcome()).isEqualTo(GroupCheck.Outcome.MEMBERS);
        verify(admin, atLeastOnce()).describeStreamsGroups(anyCollection());
    }

    @Test
    @DisplayName("takes a group that neither call knows as empty")
    void passesWhenGroupDoesNotExist() {
        final var kafka = new FakeKafka().members(0);
        final var admin = kafka.admin();
        final var missing = new KafkaFutureImpl<org.apache.kafka.clients.admin.ConsumerGroupDescription>();
        missing.completeExceptionally(new org.apache.kafka.common.errors.GroupIdNotFoundException("Group " + GROUP + " not found."));
        when(admin.describeConsumerGroups(anyCollection())).thenReturn(new DescribeConsumerGroupsResult(Map.of(GROUP, missing)));

        assertThat(groupCheck(admin, Duration.ofSeconds(30)).check(GROUP, SESSION_TIMEOUT, () -> false).outcome()).isEqualTo(GroupCheck.Outcome.EMPTY);
    }

    @Test
    @DisplayName("takes a group that doesn't exist as empty when the broker has no streams groups (Kafka 4.0, or streams groups off)")
    void passesWhenGroupDoesNotExistAndBrokerHasNoStreamsGroups() {
        final var admin = mock(Admin.class);
        final var missing = new KafkaFutureImpl<org.apache.kafka.clients.admin.ConsumerGroupDescription>();
        missing.completeExceptionally(new org.apache.kafka.common.errors.GroupIdNotFoundException("Group " + GROUP + " not found."));
        when(admin.describeConsumerGroups(anyCollection())).thenReturn(new DescribeConsumerGroupsResult(Map.of(GROUP, missing)));
        final var unsupported = new KafkaFutureImpl<StreamsGroupDescription>();
        unsupported.completeExceptionally(new UnsupportedVersionException("The node does not support STREAMS_GROUP_DESCRIBE"));
        when(admin.describeStreamsGroups(anyCollection())).thenReturn(new DescribeStreamsGroupsResult(Map.of(GROUP, unsupported)));

        assertThat(groupCheck(admin, Duration.ofSeconds(30)).check(GROUP, SESSION_TIMEOUT, () -> false).outcome()).isEqualTo(GroupCheck.Outcome.EMPTY);
        verify(admin, atLeastOnce()).describeStreamsGroups(anyCollection());
    }

    @Test
    @DisplayName("fails when describeStreamsGroups fails with another error")
    void failsOnOtherStreamsGroupErrors() {
        final var admin = mock(Admin.class);
        final var missing = new KafkaFutureImpl<org.apache.kafka.clients.admin.ConsumerGroupDescription>();
        missing.completeExceptionally(new org.apache.kafka.common.errors.GroupIdNotFoundException("Group " + GROUP + " is not a consumer group."));
        when(admin.describeConsumerGroups(anyCollection())).thenReturn(new DescribeConsumerGroupsResult(Map.of(GROUP, missing)));
        final var denied = new KafkaFutureImpl<StreamsGroupDescription>();
        denied.completeExceptionally(new GroupAuthorizationException("Not authorized to access group: " + GROUP));
        when(admin.describeStreamsGroups(anyCollection())).thenReturn(new DescribeStreamsGroupsResult(Map.of(GROUP, denied)));

        final var check = groupCheck(admin, Duration.ofSeconds(30));
        assertThatThrownBy(() -> check.check(GROUP, SESSION_TIMEOUT, () -> false))
                .isInstanceOf(KafkaException.class)
                .hasMessageContaining("Not authorized");
    }

    @Test
    @DisplayName("fails on any other error, and doesn't ask describeStreamsGroups")
    void failsOnOtherErrors() {
        final var admin = mock(Admin.class);
        final var denied = new KafkaFutureImpl<org.apache.kafka.clients.admin.ConsumerGroupDescription>();
        denied.completeExceptionally(new GroupAuthorizationException("Not authorized to access group: " + GROUP));
        when(admin.describeConsumerGroups(anyCollection())).thenReturn(new DescribeConsumerGroupsResult(Map.of(GROUP, denied)));

        final var check = groupCheck(admin, Duration.ofSeconds(30));
        assertThatThrownBy(() -> check.check(GROUP, SESSION_TIMEOUT, () -> false))
                .isInstanceOf(KafkaException.class)
                .hasMessageContaining("Not authorized");
        verify(admin, never()).describeStreamsGroups(anyCollection());
    }

    @Test
    @DisplayName("fails when the group doesn't answer within the time that is left")
    void failsWithoutAnswer() {
        final var admin = mock(Admin.class);
        when(admin.describeConsumerGroups(anyCollection())).thenReturn(new DescribeConsumerGroupsResult(Map.of(GROUP, new KafkaFutureImpl<>())));

        assertThatThrownBy(() -> groupCheck(admin, Duration.ofMillis(200)).check(GROUP, SESSION_TIMEOUT, () -> false))
                .isInstanceOf(org.apache.kafka.common.errors.TimeoutException.class)
                .hasMessageContaining("no answer within");
    }
}
