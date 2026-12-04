package io.axual.ksml.operation;

/*-
 * ========================LICENSE_START=================================
 * KSML
 * %%
 * Copyright (C) 2021 - 2024 Axual B.V.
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

import io.axual.ksml.exception.TopologyException;
import io.axual.ksml.stream.TimeWindowedCogroupedKStreamWrapper;
import io.axual.ksml.stream.TimeWindowedKStreamWrapper;
import org.apache.kafka.streams.kstream.SlidingWindows;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static io.axual.ksml.operation.OperationTestSupport.cogroupedStream;
import static io.axual.ksml.operation.OperationTestSupport.groupedStream;
import static io.axual.ksml.operation.OperationTestSupport.mockContext;
import static io.axual.ksml.operation.OperationTestSupport.operationConfig;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class WindowByTimeOperationTest extends OperationTestBase {

    private static TimeWindows timeWindows() {
        return TimeWindows.ofSizeWithNoGrace(Duration.ofSeconds(1));
    }

    private static SlidingWindows slidingWindows() {
        return SlidingWindows.ofTimeDifferenceWithNoGrace(Duration.ofSeconds(1));
    }

    @Test
    @DisplayName("windowing a grouped stream by time windows produces a time-windowed stream")
    void applyTimeWindowsToGroupedStreamReturnsTimeWindowed() {
        final var operation = new WindowByTimeOperation(operationConfig("windowByTime"), timeWindows());
        assertThat(operation.apply(groupedStream(), mockContext())).isInstanceOf(TimeWindowedKStreamWrapper.class);
    }

    @Test
    @DisplayName("windowing a grouped stream by sliding windows produces a time-windowed stream")
    void applySlidingWindowsToGroupedStreamReturnsTimeWindowed() {
        final var operation = new WindowByTimeOperation(operationConfig("windowByTime"), slidingWindows());
        assertThat(operation.apply(groupedStream(), mockContext())).isInstanceOf(TimeWindowedKStreamWrapper.class);
    }

    @Test
    @DisplayName("time windows give a generated store the window size and retention of Kafka Streams: size, and size + grace")
    void timeWindowsStoreDefaults() {
        final var windows = TimeWindows.ofSizeAndGrace(Duration.ofMinutes(5), Duration.ofSeconds(30)).advanceBy(Duration.ofMinutes(1));
        final var operation = new WindowByTimeOperation(operationConfig("windowByTime"), windows);

        final var result = (TimeWindowedKStreamWrapper) operation.apply(groupedStream(), mockContext());

        assertThat(result.windowSize).isEqualTo(Duration.ofMinutes(5));
        assertThat(result.retention).isEqualTo(Duration.ofMinutes(5).plusSeconds(30));
    }

    @Test
    @DisplayName("sliding windows give a generated store the window size and retention of Kafka Streams: time difference, and 2 * time difference + grace")
    void slidingWindowsStoreDefaults() {
        final var windows = SlidingWindows.ofTimeDifferenceAndGrace(Duration.ofMinutes(2), Duration.ofSeconds(30));
        final var operation = new WindowByTimeOperation(operationConfig("windowByTime"), windows);

        final var result = (TimeWindowedKStreamWrapper) operation.apply(groupedStream(), mockContext());

        assertThat(result.windowSize).isEqualTo(Duration.ofMinutes(2));
        assertThat(result.retention).isEqualTo(Duration.ofMinutes(4).plusSeconds(30));
    }

    @Test
    @DisplayName("windowing a cogrouped stream by time windows produces a time-windowed cogrouped stream")
    void applyTimeWindowsToCogroupedStreamReturnsTimeWindowedCogrouped() {
        final var operation = new WindowByTimeOperation(operationConfig("windowByTime"), timeWindows());
        assertThat(operation.apply(cogroupedStream(), mockContext())).isInstanceOf(TimeWindowedCogroupedKStreamWrapper.class);
    }

    @Test
    @DisplayName("windowing a cogrouped stream keeps the cogrouped stream as its source")
    void applyToCogroupedStreamKeepsSource() {
        final var operation = new WindowByTimeOperation(operationConfig("windowByTime"), timeWindows());
        final var input = cogroupedStream();
        assertThat(((TimeWindowedCogroupedKStreamWrapper) operation.apply(input, mockContext())).source).isSameAs(input);
    }

    @Test
    @DisplayName("windowByTime on a cogrouped stream that another pipeline added a stream to is rejected")
    void applyToExtendedCogroupedStreamIsRejected() {
        final var operation = new WindowByTimeOperation(operationConfig("windowByTime"), timeWindows());
        final var input = cogroupedStream();
        input.markExtended();
        final var context = mockContext();
        assertThatThrownBy(() -> operation.apply(input, context))
                .isInstanceOf(TopologyException.class)
                .hasMessageContaining("already has a stream added by another pipeline");
    }
}
