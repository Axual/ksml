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

import io.axual.ksml.generator.MigrationPlacement;
import io.axual.ksml.store.StoreUpgrade;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.common.KafkaException;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Optional;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;

/**
 * C1 of the migration checks: a store whose step moved to the other side of a repartition topic keeps its 1.x state,
 * which now sits in the wrong partitions. Before the first 2.0 start only 1.x can have written to its changelog, so a
 * record with a value in any partition stops the start. Tombstones don't count. The local files of the store stop
 * the start too, until the state directory has the local marker.
 */
@Slf4j
final class MovedStoreCheck implements AutoCloseable {
    private static final String CHANGELOG_SUFFIX = "-changelog";

    private final StartupAdmin admin;
    private final Supplier<Consumer<byte[], byte[]>> consumerFactory;
    private final String applicationId;
    private final UnaryOperator<String> fullName;
    private final Duration transactionTimeout;
    private Consumer<byte[], byte[]> consumer;

    MovedStoreCheck(StartupAdmin admin, Supplier<Consumer<byte[], byte[]>> consumerFactory, String applicationId, UnaryOperator<String> fullName,
                    Duration transactionTimeout) {
        this.admin = admin;
        this.consumerFactory = consumerFactory;
        this.applicationId = applicationId;
        this.fullName = fullName;
        this.transactionTimeout = transactionTimeout;
    }

    /** The name of the changelog topic of the store inside KSML. */
    static String changelogOf(String applicationId, String store) {
        return applicationId + "-" + store + CHANGELOG_SUFFIX;
    }

    /**
     * Checks the changelog topics of the moved stores for records with a value.
     *
     * @param stores the stores of the steps that moved
     * @param listed the topics in the cluster
     * @return a problem line for each store with records in its changelog, or whose changelog it could not read
     */
    Collection<String> checkChangelogs(Collection<MigrationPlacement.MovedStore> stores, Collection<String> listed) {
        final var problems = new ArrayList<String>();
        for (final var store : stores) {
            final var changelog = changelogOf(applicationId, store.store());
            if (!listed.contains(changelog)) continue;
            checkChangelog(store, changelog).ifPresent(problems::add);
        }
        return problems;
    }

    private Optional<String> checkChangelog(MigrationPlacement.MovedStore store, String changelog) {
        try {
            final var partitions = admin.partitions(changelog);
            if (partitions.isEmpty()) return Optional.empty();
            final var beginnings = admin.earliest(partitions);
            final var ends = admin.latest(partitions);
            final var ranges = new ArrayList<TopicReader.Range>();
            for (final var partition : partitions) {
                final long from = beginnings.getOrDefault(partition, 0L);
                final long end = ends.getOrDefault(partition, 0L);
                if (from < end) ranges.add(new TopicReader.Range(partition, from, end));
            }
            if (ranges.isEmpty()) return Optional.empty();
            final var found = TopicReader.read(consumer(), ranges, admin.deadline(), TopicReader.NO_PROGRESS_LIMIT, consumerRecord -> consumerRecord.value() != null);
            if (found == null) return Optional.empty();
        } catch (TopicReader.ReadFailure e) {
            return Optional.of(readProblem(store, changelog, e));
        } catch (KafkaException e) {
            return Optional.of(readProblem(store, changelog, new TopicReader.ReadFailure(changelog, e.getMessage(), false, e)));
        }
        return Optional.of("- Store '" + store.store() + "' has records in the changelog topic '" + fullName.apply(changelog) + "', written by KSML 1.x"
                + " before its step moved. " + moved(store, fullName) + " To start the store empty, delete the topic. To rebuild it, reset the application.");
    }

    /**
     * Checks the local files of the moved stores, until the state directory has the local marker.
     *
     * @return a problem line for each store with local files
     */
    static Collection<String> checkLocalFiles(Collection<MigrationPlacement.MovedStore> stores, Path applicationDirectory, UnaryOperator<String> fullName) {
        final var problems = new ArrayList<String>();
        if (StoreUpgrade.hasMarker(applicationDirectory)) return problems;
        for (final var store : stores) {
            if (!StoreUpgrade.hasLocalData(applicationDirectory, store.store())) continue;
            problems.add("- Store '" + store.store() + "' has local state in " + applicationDirectory + " that KSML 1.x wrote before its step moved. "
                    + moved(store, fullName) + " To start the store empty, delete the folders '" + store.store() + "' in the task folders under "
                    + applicationDirectory + ". To rebuild it, reset the application and delete the state directory.");
        }
        return problems;
    }

    private static String moved(MigrationPlacement.MovedStore store, UnaryOperator<String> fullName) {
        if (store.topic() == null) return "Its step '" + store.step() + "' now runs on the other side of a repartition topic.";
        return "Its step '" + store.step() + "' now runs " + (store.behind() ? "behind" : "in front of") + " the repartition topic '"
                + fullName.apply(store.topic()) + "'.";
    }

    private String readProblem(MigrationPlacement.MovedStore store, String changelog, TopicReader.ReadFailure failure) {
        final var name = fullName.apply(changelog);
        if (failure.openTransaction()) {
            return "- The changelog topic '" + name + "' of store '" + store.store() + "' has a transaction of KSML 1.x that is still open, so KSML can't"
                    + " check it. Wait transaction.timeout.ms (" + transactionTimeout.toMillis() + " ms) and start again: Kafka then aborts the transaction.";
        }
        final var reason = failure.reason();
        return "- KSML could not read the changelog topic '" + name + "' of store '" + store.store() + "' to the end: " + reason + ". For a very"
                + " large changelog, raise startupProbe.failureThreshold and start again. When you are sure that KSML 1.x left no state in it, write the"
                + " marker by hand, see the note below.";
    }

    private Consumer<byte[], byte[]> consumer() {
        if (consumer == null) consumer = consumerFactory.get();
        return consumer;
    }

    @Override
    public void close() {
        if (consumer == null) return;
        try {
            consumer.close();
        } catch (Exception e) {
            log.debug("Could not close the consumer of the moved store check: {}", e.getMessage());
        }
    }
}
