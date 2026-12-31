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

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.internals.AutoOffsetResetStrategy;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TopicReaderTest {
    private static final String TOPIC = "app-myapp_by_region-repartition";
    private static final TopicPartition PARTITION = new TopicPartition(TOPIC, 0);
    private static final Duration NO_PROGRESS = Duration.ofMillis(300);

    private final MockConsumer<byte[], byte[]> consumer = new MockConsumer<>(AutoOffsetResetStrategy.NONE.name());

    private static StartupDeadline deadline() {
        return StartupDeadline.in(Duration.ofSeconds(10));
    }

    // Records at the given offsets, given at the first poll after the partition is assigned
    private void givenRecords(long... offsets) {
        consumer.updateBeginningOffsets(Map.of(PARTITION, 0L));
        consumer.schedulePollTask(() -> {
            for (final var offset : offsets) consumer.addRecord(new ConsumerRecord<>(TOPIC, 0, offset, "k".getBytes(), ("v" + offset).getBytes()));
        });
    }

    @Test
    @DisplayName("reads every record from the start offset to the end, and passes records after the end by")
    void readsToTheEnd() {
        givenRecords(3, 4, 5, 6);
        final var seen = new ArrayList<Long>();

        final var accepted = TopicReader.read(consumer, List.of(new TopicReader.Range(PARTITION, 3, 6)), deadline(), NO_PROGRESS, consumerRecord -> {
            seen.add(consumerRecord.offset());
            return false;
        });

        assertThat(accepted).isNull();
        assertThat(seen).containsExactly(3L, 4L, 5L);
    }

    @Test
    @DisplayName("stops at the first record that the check accepts")
    void stopsAtAcceptedRecord() {
        givenRecords(0, 1, 2);

        final var accepted = TopicReader.read(consumer, List.of(new TopicReader.Range(PARTITION, 0, 3)), deadline(), NO_PROGRESS,
                consumerRecord -> consumerRecord.offset() == 1);

        assertThat(accepted.offset()).isEqualTo(1);
    }

    @Test
    @DisplayName("reads the same partition again with the same consumer, as the state topic does in the wait for the group")
    void readsTheSamePartitionTwice() {
        givenRecords(0, 1, 2);
        consumer.updateEndOffsets(Map.of(PARTITION, 3L));
        final var seen = new ArrayList<Long>();
        TopicReader.read(consumer, List.of(new TopicReader.Range(PARTITION, 0, 3)), deadline(), NO_PROGRESS, consumerRecord -> {
            seen.add(consumerRecord.offset());
            return false;
        });
        givenRecords(0, 1, 2);

        final var accepted = TopicReader.read(consumer, List.of(new TopicReader.Range(PARTITION, 0, 3)), deadline(), NO_PROGRESS, consumerRecord -> {
            seen.add(consumerRecord.offset());
            return false;
        });

        assertThat(accepted).isNull();
        assertThat(seen).containsExactly(0L, 1L, 2L, 0L, 1L, 2L);
    }

    @Test
    @DisplayName("reads nothing when the range is empty")
    void readsNothingForEmptyRange() {
        assertThat(TopicReader.read(consumer, List.of(new TopicReader.Range(PARTITION, 5, 5)), deadline(), NO_PROGRESS, _ -> true)).isNull();
        assertThat(consumer.assignment()).isEmpty();
    }

    @Test
    @DisplayName("passes when only markers or aborted records are left, because the position still moves to the end")
    void passesWhenThePositionReachesTheEnd() {
        // A commit marker at offset 1: the consumer gives no record for it, but its position moves past it
        givenRecords(0);
        consumer.schedulePollTask(() -> consumer.seek(PARTITION, 2));

        assertThat(TopicReader.read(consumer, List.of(new TopicReader.Range(PARTITION, 0, 2)), deadline(), NO_PROGRESS, _ -> false)).isNull();
    }

    @Test
    @DisplayName("fails when the position stands still at a transaction that is still open")
    void failsAtOpenTransaction() {
        givenRecords();
        // With read_committed, the end offset of the consumer is the start of the open transaction
        consumer.updateEndOffsets(Map.of(PARTITION, 0L));

        assertThatThrownBy(() -> TopicReader.read(consumer, List.of(new TopicReader.Range(PARTITION, 0, 4)), deadline(), NO_PROGRESS, _ -> false))
                .isInstanceOfSatisfying(TopicReader.ReadFailure.class, failure -> {
                    assertThat(failure.openTransaction()).isTrue();
                    assertThat(failure.topic()).isEqualTo(TOPIC);
                })
                .hasMessageContaining("a transaction at offset 0 of partition 0 is still open");
    }

    @Test
    @DisplayName("fails when the position stands still for another reason")
    void failsWithoutProgress() {
        givenRecords();
        consumer.updateEndOffsets(Map.of(PARTITION, 4L));

        assertThatThrownBy(() -> TopicReader.read(consumer, List.of(new TopicReader.Range(PARTITION, 0, 4)), deadline(), NO_PROGRESS, _ -> false))
                .isInstanceOfSatisfying(TopicReader.ReadFailure.class, failure -> assertThat(failure.openTransaction()).isFalse())
                .hasMessageContaining("Could not read topic '" + TOPIC + "' to the end: no progress");
    }

    @Test
    @DisplayName("fails when the time of the startup checks is up")
    void failsAfterTheDeadline() {
        givenRecords(0);

        assertThatThrownBy(() -> TopicReader.read(consumer, List.of(new TopicReader.Range(PARTITION, 0, 1)), StartupDeadline.in(Duration.ZERO), NO_PROGRESS, _ -> false))
                .isInstanceOf(TopicReader.ReadFailure.class)
                .hasMessageContaining("the startup checks used up");
    }

    @Test
    @DisplayName("fails with the reason when the consumer can't read")
    void failsOnReadError() {
        givenRecords(0);
        consumer.setPollException(new TopicAuthorizationException(Set.of(TOPIC)));

        assertThatThrownBy(() -> TopicReader.read(consumer, List.of(new TopicReader.Range(PARTITION, 0, 1)), deadline(), NO_PROGRESS, _ -> false))
                .isInstanceOf(TopicReader.ReadFailure.class)
                .hasMessageContaining("Not authorized to access topics");
    }
}
