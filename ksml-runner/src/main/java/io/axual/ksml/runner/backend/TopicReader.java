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

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;

import java.time.Duration;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.function.Predicate;

/**
 * Reads parts of partitions to their end, for the startup checks that protect data: they stop the start when a read
 * can't finish. The consumer reads with {@code read_committed}, so transaction markers and aborted records don't count
 * as data. The end of each partition comes from the admin client with {@code read_uncommitted}, taken before the read,
 * because a {@code read_committed} consumer would stop at the first open transaction and miss the committed records
 * behind it. Progress means that the position of the consumer moves: markers and aborted records move it without
 * giving records. A read fails when the position doesn't move for the no-progress limit, or when the time of the
 * startup checks is up.
 */
final class TopicReader {
    /** The time that the position of a read may stand still. */
    static final Duration NO_PROGRESS_LIMIT = Duration.ofSeconds(10);
    private static final Duration POLL_TIME = Duration.ofMillis(500);

    /**
     * A part of a partition to read.
     *
     * @param partition the partition
     * @param from      the offset to start at
     * @param end       the offset after the last record, from the admin client with {@code read_uncommitted}
     */
    record Range(TopicPartition partition, long from, long end) {
    }

    /** Why a read could not finish. */
    static final class ReadFailure extends RuntimeException {
        private final String topic;
        private final String reason;
        // The position stands at a transaction that is still open
        private final boolean openTransaction;

        ReadFailure(String topic, String reason, boolean openTransaction, Throwable cause) {
            super("Could not read topic '" + topic + "' to the end: " + reason, cause);
            this.topic = topic;
            this.reason = reason;
            this.openTransaction = openTransaction;
        }

        /** Why the read could not finish, without the topic. */
        String reason() {
            return reason;
        }

        /** The topic that could not be read to the end. */
        String topic() {
            return topic;
        }

        /** Whether the position stands at a transaction that is still open. */
        boolean openTransaction() {
            return openTransaction;
        }
    }

    private TopicReader() {
    }

    /**
     * Reads the ranges until {@code stop} accepts a record or every range is read to its end.
     *
     * @param consumer        the consumer, with {@code read_committed} and without a consumer group
     * @param ranges          the parts of partitions to read
     * @param deadline        the deadline of the startup checks
     * @param noProgressLimit the time that the position may stand still
     * @param stop            tells for each record whether the read can stop
     * @return the record that {@code stop} accepted, or {@code null} when every range was read to its end
     * @throws ReadFailure when the read can't finish
     */
    static ConsumerRecord<byte[], byte[]> read(Consumer<byte[], byte[]> consumer, Collection<Range> ranges, StartupDeadline deadline,
                                               Duration noProgressLimit, Predicate<ConsumerRecord<byte[], byte[]>> stop) {
        final var pending = new LinkedHashMap<TopicPartition, Range>();
        ranges.forEach(range -> {
            if (range.from() < range.end()) pending.put(range.partition(), range);
        });
        if (pending.isEmpty()) return null;
        var current = pending.keySet().iterator().next();
        try {
            consumer.assign(List.copyOf(pending.keySet()));
            // A read before with the same consumer paused these partitions, and assign() keeps the pause
            consumer.resume(pending.keySet());
            pending.values().forEach(range -> consumer.seek(range.partition(), range.from()));
            final var positions = new HashMap<TopicPartition, Long>();
            var lastProgress = System.nanoTime();
            while (!pending.isEmpty()) {
                current = pending.keySet().iterator().next();
                if (deadline.passed()) {
                    throw new ReadFailure(current.topic(), "the startup checks used up " + deadline.describe(), false, null);
                }
                for (final var consumerRecord : consumer.poll(deadline.remaining(POLL_TIME))) {
                    final var range = pending.get(new TopicPartition(consumerRecord.topic(), consumerRecord.partition()));
                    if (range != null && consumerRecord.offset() < range.end() && stop.test(consumerRecord)) return consumerRecord;
                }
                for (final var partition : List.copyOf(pending.keySet())) {
                    final long position = consumer.position(partition, deadline.remaining());
                    final var before = positions.put(partition, position);
                    if (before == null || before != position) lastProgress = System.nanoTime();
                    if (position >= pending.get(partition).end()) {
                        pending.remove(partition);
                        consumer.pause(List.of(partition));
                    }
                }
                if (!pending.isEmpty() && System.nanoTime() - lastProgress > noProgressLimit.toNanos()) {
                    throw noProgress(consumer, pending, positions, deadline, noProgressLimit);
                }
            }
            return null;
        } catch (KafkaException e) {
            throw new ReadFailure(current.topic(), e.getMessage(), false, e);
        }
    }

    // With read_committed, the end offset of the consumer is the start of the first open transaction. When the position
    // stands there, before the end from the admin client, the read waits for a transaction that is still open
    private static ReadFailure noProgress(Consumer<byte[], byte[]> consumer, java.util.Map<TopicPartition, Range> pending,
                                          java.util.Map<TopicPartition, Long> positions, StartupDeadline deadline, Duration noProgressLimit) {
        final var stable = consumer.endOffsets(pending.keySet(), deadline.remaining());
        for (final var partition : pending.keySet()) {
            final var position = positions.get(partition);
            final var stableOffset = stable.get(partition);
            if (position != null && stableOffset != null && stableOffset <= position) {
                return new ReadFailure(partition.topic(), "a transaction at offset " + position + " of partition " + partition.partition()
                        + " is still open", true, null);
            }
        }
        final var partition = pending.keySet().iterator().next();
        return new ReadFailure(partition.topic(), "no progress for " + noProgressLimit.toSeconds() + " seconds", false, null);
    }
}
