package io.axual.ksml.runner;

/*-
 * ========================LICENSE_START=================================
 * KSML Runner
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

import io.axual.ksml.runner.backend.KafkaStreamsRunner;
import io.axual.ksml.runner.backend.Runner;
import io.axual.ksml.runner.config.PrometheusConfig;
import io.axual.ksml.runner.exception.RunnerException;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

class KSMLRunnerShutdownTest {
    @Test
    @DisplayName("shutdownRunners stops both runners and waits until they have finished")
    void shutdownRunnersWaitsForRunners() {
        final var producer = mock(Runner.class);
        final var streams = mock(Runner.class);
        final var runnersDone = new CompletableFuture<Void>();
        // The runners finish some time after being stopped, for example while Kafka Streams commits and closes
        CompletableFuture.runAsync(() -> runnersDone.complete(null), CompletableFuture.delayedExecutor(500, TimeUnit.MILLISECONDS));

        KSMLRunner.shutdownRunners(producer, streams, runnersDone, Duration.ofSeconds(10));

        verify(producer).stop();
        verify(streams).stop();
        // If the hook returns before the runners are done, the JVM exits before Kafka Streams is closed
        assertThat(runnersDone).as("shutdownRunners must not return before the runners have finished").isDone();
    }

    @Test
    @DisplayName("shutdownRunners gives up waiting after the timeout")
    void shutdownRunnersGivesUpAfterTimeout() {
        final var streams = mock(Runner.class);
        final var neverDone = new CompletableFuture<Void>();

        final var start = System.nanoTime();
        assertTimeoutPreemptively(Duration.ofSeconds(5),
                () -> KSMLRunner.shutdownRunners(null, streams, neverDone, Duration.ofMillis(200)));
        verify(streams).stop();
        // It must wait the full timeout, not return at once
        assertThat(Duration.ofNanos(System.nanoTime() - start)).isGreaterThanOrEqualTo(Duration.ofMillis(200));
    }

    @Test
    @DisplayName("runRunners propagates a streams runner failure and shuts down its runner threads")
    void runRunnersShutsDownRunnerThreadsOnFailure() {
        final var streams = mock(KafkaStreamsRunner.class);
        final var runnerThread = new AtomicReference<Thread>();
        doAnswer(_ -> {
            runnerThread.set(Thread.currentThread());
            throw new RunnerException("Kafka Streams is in a failed state");
        }).when(streams).run();

        assertThatThrownBy(() -> KSMLRunner.runRunners(null, streams, null, new PrometheusConfig(), Duration.ZERO))
                .hasRootCauseInstanceOf(RunnerException.class);

        // A lingering non-daemon runner thread keeps the JVM alive after a failure
        assertThat(runnerThread.get()).isNotNull();
        Awaitility.await("runner thread terminates")
                .atMost(Duration.ofSeconds(5))
                .untilAsserted(() -> assertThat(runnerThread.get().isAlive()).isFalse());
    }
}
