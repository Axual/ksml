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

import io.axual.ksml.generator.ProtobufInternalTopics;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TimeoutException;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;

/**
 * Finds the internal topics that hold Protobuf data that KSML 1.x wrote, so that the start stops. KSML 1.x wrote Protobuf in internal
 * topics in the registry format, which starts with byte 0 or 1. This version writes its own format, which starts with
 * a byte from 2 to 7, and can not read the old data: a store with a Protobuf key would silently start again from zero.
 */
@Slf4j
public final class ProtobufKsml1StateCheck {
    static final Duration TIME_LIMIT = Duration.ofSeconds(5);
    // Records without Protobuf bytes, like tombstones, that the check reads at most per topic
    static final int MAX_RECORDS = 100;

    private enum Verdict { NO_DATA, KSML1, OTHER }

    private ProtobufKsml1StateCheck() {
    }

    /**
     * Reads the oldest records of each topic until one has Protobuf bytes, and gives a problem when they come from
     * KSML 1.x. A topic that can not be read gives a warning, and the start goes on. Each topic gets at most
     * {@link #TIME_LIMIT}, and never more than the time that is left of the startup checks; when that time is up, the
     * topics that are left give a warning too.
     *
     * @param topics          the internal topics with Protobuf data, see {@code TopologyGenerator#protobufInternalTopics()}
     * @param consumerFactory creates the byte array consumer, only when there are topics to check
     * @param deadline        the deadline of the startup checks
     * @return the problem, which needs a reset, or empty
     */
    static Optional<String> check(List<ProtobufInternalTopics.Topic> topics, Supplier<Consumer<byte[], byte[]>> consumerFactory, StartupDeadline deadline) {
        return check(topics, consumerFactory, deadline, TIME_LIMIT);
    }

    static Optional<String> check(List<ProtobufInternalTopics.Topic> topics, Supplier<Consumer<byte[], byte[]>> consumerFactory,
                                  StartupDeadline deadline, Duration timeLimit) {
        if (topics.isEmpty()) return Optional.empty();
        final Consumer<byte[], byte[]> consumer;
        try {
            consumer = consumerFactory.get();
        } catch (RuntimeException e) {
            log.warn("Could not check the internal topics {} for Protobuf data of KSML 1.x, starting anyway: {}",
                    topics.stream().map(ProtobufInternalTopics.Topic::name).toList(), e.getMessage());
            return Optional.empty();
        }
        final var ksml1Topics = new ArrayList<String>();
        try {
            for (final var topic : topics) {
                final var limit = deadline.remaining(timeLimit);
                if (limit.isZero()) {
                    log.warn("Could not check internal topic {} for Protobuf data of KSML 1.x, starting anyway: the startup checks used up {}",
                            topic.name(), deadline.describe());
                    continue;
                }
                try {
                    if (holdsKsml1Data(consumer, topic, limit)) ksml1Topics.add(topic.name());
                } catch (RuntimeException e) {
                    log.warn("Could not check internal topic {} for Protobuf data of KSML 1.x, starting anyway: {}", topic.name(), e.getMessage());
                }
            }
        } finally {
            close(consumer);
        }
        return ksml1Topics.isEmpty() ? Optional.empty() : Optional.of(ksml1DataFound(ksml1Topics));
    }

    private static boolean holdsKsml1Data(Consumer<byte[], byte[]> consumer, ProtobufInternalTopics.Topic topic, Duration timeLimit) {
        final var deadline = System.nanoTime() + timeLimit.toNanos();
        final var partitionInfos = consumer.partitionsFor(topic.name(), remaining(deadline));
        if (partitionInfos == null || partitionInfos.isEmpty()) {
            log.debug("Internal topic {} does not exist, so it has no Protobuf data of KSML 1.x", topic.name());
            return false;
        }
        final var partitions = partitionInfos.stream().map(info -> new TopicPartition(topic.name(), info.partition())).toList();
        final var beginnings = consumer.beginningOffsets(partitions, remaining(deadline));
        final var ends = consumer.endOffsets(partitions, remaining(deadline));
        // The partitions with records, by number, with the offset after their last record
        final var unread = new HashMap<Integer, Long>();
        for (final var partition : partitions) {
            final var beginning = beginnings.get(partition);
            final var end = ends.get(partition);
            if (beginning != null && end != null && end > beginning) unread.put(partition.partition(), end);
        }
        if (unread.isEmpty()) {
            log.debug("Internal topic {} is empty, so it has no Protobuf data of KSML 1.x", topic.name());
            return false;
        }
        final var assigned = unread.keySet().stream().map(partition -> new TopicPartition(topic.name(), partition)).toList();
        consumer.assign(assigned);
        consumer.seekToBeginning(assigned);
        var read = 0;
        while (!unread.isEmpty() && read < MAX_RECORDS) {
            final var left = remaining(deadline);
            if (left.isZero()) throw new TimeoutException("no record was read within " + timeLimit.toMillis() + " ms");
            for (final var consumerRecord : consumer.poll(left)) {
                if (read >= MAX_RECORDS) break;
                final var verdict = verdict(topic, consumerRecord);
                if (verdict != Verdict.NO_DATA) return verdict == Verdict.KSML1;
                read++;
                markRead(unread, consumerRecord);
            }
        }
        log.debug("Internal topic {} has no Protobuf bytes in its first {} records", topic.name(), read);
        return false;
    }

    private static void markRead(Map<Integer, Long> unread, ConsumerRecord<byte[], byte[]> consumerRecord) {
        final var end = unread.get(consumerRecord.partition());
        if (end != null && consumerRecord.offset() + 1 >= end) unread.remove(consumerRecord.partition());
    }

    // Only the Protobuf sides count: the other side can start with any byte
    private static Verdict verdict(ProtobufInternalTopics.Topic topic, ConsumerRecord<byte[], byte[]> consumerRecord) {
        final var key = topic.protobufKey() ? verdict(consumerRecord.key()) : Verdict.NO_DATA;
        final var value = topic.protobufValue() ? verdict(consumerRecord.value()) : Verdict.NO_DATA;
        if (key == Verdict.KSML1 || value == Verdict.KSML1) return Verdict.KSML1;
        return key == Verdict.OTHER || value == Verdict.OTHER ? Verdict.OTHER : Verdict.NO_DATA;
    }

    private static Verdict verdict(byte[] bytes) {
        if (bytes == null || bytes.length == 0) return Verdict.NO_DATA;
        return bytes[0] == 0 || bytes[0] == 1 ? Verdict.KSML1 : Verdict.OTHER;
    }

    private static Duration remaining(long deadline) {
        return Duration.ofNanos(Math.max(0, deadline - System.nanoTime()));
    }

    private static void close(Consumer<byte[], byte[]> consumer) {
        try {
            consumer.close();
        } catch (RuntimeException e) {
            log.debug("Could not close the consumer of the Protobuf check: {}", e.getMessage());
        }
    }

    private static String ksml1DataFound(List<String> topics) {
        final var subject = topics.size() == 1
                ? "Internal topic " + topics.getFirst() + " holds"
                : "Internal topics " + String.join(", ", topics) + " hold";
        return "- " + subject + " Protobuf data that KSML 1.x wrote. KSML 2.0 can not read this data."
                + " Reset the application before you start it with KSML 2.0: run the Kafka Streams application reset tool"
                + " (kafka-streams-application-reset.sh) and delete the local state of the application."
                + " See the guide 'Upgrading to 2.0.0', part 'Protobuf internal topics and stores do not use the registry'.";
    }
}
