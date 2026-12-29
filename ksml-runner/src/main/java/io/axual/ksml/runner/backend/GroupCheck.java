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

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.MemberDescription;
import org.apache.kafka.clients.admin.StreamsGroupMemberDescription;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.apache.kafka.common.errors.UnsupportedVersionException;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.function.BooleanSupplier;
import java.util.function.Predicate;
import java.util.stream.Stream;

/**
 * C3: KSML 1.x still runs while the group has members. Checks every {@link #INTERVAL}, for at most
 * {@code session.timeout.ms} + {@link #EXTRA_WAIT} (static members leave late), within the deadline less
 * {@link #RESERVE}. Reads the marker on each check, so a pod that waits on a 2.0 member goes on.
 * <p>
 * When {@code describeConsumerGroups} says "not a consumer group" or "not found", C3 asks {@code describeStreamsGroups}
 * (KIP-1071). The group is empty when the answer has no members, when both say "not found", or when the broker has no
 * streams groups ({@code UnsupportedVersionException}), as then no client can join one.
 */
@Slf4j
final class GroupCheck {
    static final Duration INTERVAL = Duration.ofSeconds(2);
    static final Duration EXTRA_WAIT = Duration.ofSeconds(5);
    // The time of the shared deadline that C3 leaves for the checks after it, such as the read of the marker before a stop
    static final Duration RESERVE = Duration.ofSeconds(5);
    static final Sleeper SLEEP = time -> Thread.sleep(time.toMillis());

    /** What C3 found. */
    enum Outcome {
        /** The group has no members. */
        EMPTY,
        /** Another instance wrote the marker while C3 waited, so the migration is done. */
        MIGRATED,
        /** The group still has members after the wait. */
        MEMBERS
    }

    /**
     * @param outcome what C3 found
     * @param members the number of members at the last check
     * @param waited  how long C3 waited
     */
    record Result(Outcome outcome, int members, Duration waited) {
    }

    /** Sleeps between the checks; tests replace it. */
    @FunctionalInterface
    interface Sleeper {
        void sleep(Duration time) throws InterruptedException;
    }

    private final StartupAdmin admin;
    private final Duration interval;
    private final Duration extraWait;
    private final Duration reserve;
    private final Sleeper sleeper;

    GroupCheck(StartupAdmin admin) {
        this(admin, INTERVAL, EXTRA_WAIT, RESERVE, SLEEP);
    }

    GroupCheck(StartupAdmin admin, Duration interval, Duration extraWait, Duration reserve, Sleeper sleeper) {
        this.admin = admin;
        this.interval = interval;
        this.extraWait = extraWait;
        this.reserve = reserve;
        this.sleeper = sleeper;
    }

    /**
     * Waits until the group is empty, the marker exists, or the wait is over.
     *
     * @param group          the consumer group: the application id
     * @param sessionTimeout the {@code session.timeout.ms} of the consumers
     * @param markerWritten  reads the marker again
     * @return what C3 found
     * @throws KafkaException when it can't describe the group
     */
    Result check(String group, Duration sessionTimeout, BooleanSupplier markerWritten) {
        final var started = System.nanoTime();
        final var left = admin.deadline().remaining().minus(reserve);
        final var wait = left.isNegative() ? Duration.ZERO : min(left, sessionTimeout.plus(extraWait));
        final var end = started + wait.toNanos();
        while (true) {
            final var members = members(group);
            final var waited = Duration.ofNanos(System.nanoTime() - started);
            if (members == 0) return new Result(Outcome.EMPTY, 0, waited);
            if (markerWritten.getAsBoolean()) return new Result(Outcome.MIGRATED, members, waited);
            final var waitLeft = end - System.nanoTime();
            if (waitLeft <= 0) return new Result(Outcome.MEMBERS, members, waited);
            log.info("The consumer group {} still has {} {}, waiting until it is empty", group, members, members == 1 ? "member" : "members");
            try {
                sleeper.sleep(Duration.ofNanos(Math.min(waitLeft, interval.toNanos())));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new org.apache.kafka.common.errors.InterruptException(e);
            }
        }
    }

    private static Duration min(Duration a, Duration b) {
        return a.compareTo(b) <= 0 ? a : b;
    }

    /** The number of members of the group, of a consumer group or a streams group. */
    int members(String group) {
        return members(group, _ -> false);
    }

    /**
     * The number of members of the group, of a consumer group or a streams group, without the members whose
     * {@code group.instance.id} matches.
     *
     * @param group   the consumer group
     * @param skipped the {@code group.instance.id} of the members not to count
     */
    int members(String group, Predicate<String> skipped) {
        try {
            final var description = admin.get(admin.admin().describeConsumerGroups(List.of(group)).all()).get(group);
            return description != null ? count(description.members().stream().map(MemberDescription::groupInstanceId), skipped) : 0;
        } catch (KafkaException e) {
            if (!notAConsumerGroup(e)) throw e;
        }
        try {
            final var description = admin.get(admin.admin().describeStreamsGroups(List.of(group)).all()).get(group);
            return description != null ? count(description.members().stream().map(StreamsGroupMemberDescription::instanceId), skipped) : 0;
        } catch (GroupIdNotFoundException | UnsupportedVersionException e) {
            // The group doesn't exist, or the broker has no streams groups, so no streams group has members
            return 0;
        }
    }

    private static int count(Stream<Optional<String>> instanceIds, Predicate<String> skipped) {
        return (int) instanceIds.filter(id -> id == null || id.isEmpty() || !skipped.test(id.get())).count();
    }

    // describeConsumerGroups fails with "is not a consumer group" for a streams group, or with "group not found"
    private static boolean notAConsumerGroup(KafkaException e) {
        return e instanceof GroupIdNotFoundException
                || e.getCause() instanceof IllegalArgumentException
                || (e.getMessage() != null && e.getMessage().contains("not a consumer group"));
    }
}
