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
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ListOffsetsOptions;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;

import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * The admin calls of the startup checks, each within the time that is left of the startup checks. A failed call throws
 * a {@link org.apache.kafka.common.KafkaException} with the reason, so the check that made it can stop the start.
 */
@Slf4j
final class StartupAdmin implements AutoCloseable {
    private final Supplier<Admin> factory;
    private final StartupDeadline deadline;
    private Admin admin;

    StartupAdmin(Supplier<Admin> factory, StartupDeadline deadline) {
        this.factory = factory;
        this.deadline = deadline;
    }

    /** The admin client, made at the first call. */
    Admin admin() {
        if (admin == null) admin = factory.get();
        return admin;
    }

    StartupDeadline deadline() {
        return deadline;
    }

    /** The partitions of the topic, or none when it doesn't exist. */
    List<TopicPartition> partitions(String topic) {
        try {
            final var description = get(admin().describeTopics(List.of(topic)).allTopicNames()).get(topic);
            if (description == null) return List.of();
            return description.partitions().stream().map(info -> new TopicPartition(topic, info.partition())).toList();
        } catch (UnknownTopicOrPartitionException e) {
            return List.of();
        }
    }

    /** The offset of the first record of each partition. */
    Map<TopicPartition, Long> earliest(Collection<TopicPartition> partitions) {
        return offsets(partitions, OffsetSpec.earliest());
    }

    /**
     * The offset after the last record of each partition, with {@code read_uncommitted}: also after the records of
     * open transactions. A {@code read_committed} consumer would stop at the first open transaction instead.
     */
    Map<TopicPartition, Long> latest(Collection<TopicPartition> partitions) {
        return offsets(partitions, OffsetSpec.latest());
    }

    private Map<TopicPartition, Long> offsets(Collection<TopicPartition> partitions, OffsetSpec spec) {
        if (partitions.isEmpty()) return Map.of();
        final var request = new HashMap<TopicPartition, OffsetSpec>();
        partitions.forEach(partition -> request.put(partition, spec));
        final var result = new HashMap<TopicPartition, Long>();
        get(admin().listOffsets(request, new ListOffsetsOptions(IsolationLevel.READ_UNCOMMITTED)).all())
                .forEach((partition, info) -> result.put(partition, info.offset()));
        return result;
    }

    /** The committed offsets of the consumer group, without the partitions that have none. */
    Map<TopicPartition, Long> committed(String group) {
        final var result = new HashMap<TopicPartition, Long>();
        final Map<TopicPartition, OffsetAndMetadata> offsets = get(admin().listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata());
        if (offsets != null) offsets.forEach((partition, offset) -> {
            if (offset != null) result.put(partition, offset.offset());
        });
        return result;
    }

    /**
     * Waits for the future within the time that is left, and throws the error of the admin client, unwrapped.
     *
     * @throws org.apache.kafka.common.KafkaException the error of the call, or a {@link TimeoutException}
     */
    <T> T get(KafkaFuture<T> future) {
        try {
            return future.get(deadline.remaining().toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new org.apache.kafka.common.errors.InterruptException(e);
        } catch (java.util.concurrent.TimeoutException e) {
            throw new TimeoutException("no answer within " + deadline.describe(), e);
        } catch (ExecutionException e) {
            final var cause = e.getCause();
            if (cause instanceof org.apache.kafka.common.KafkaException kafkaException) throw kafkaException;
            throw new org.apache.kafka.common.KafkaException(cause != null ? cause.getMessage() : e.getMessage(), cause != null ? cause : e);
        }
    }

    @Override
    public void close() {
        if (admin == null) return;
        try {
            admin.close();
        } catch (RuntimeException e) {
            log.debug("Could not close the admin client of the startup checks: {}", e.getMessage());
        }
    }
}
