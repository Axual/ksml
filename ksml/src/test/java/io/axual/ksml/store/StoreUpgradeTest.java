package io.axual.ksml.store;

/*-
 * ========================LICENSE_START=================================
 * KSML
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


import io.axual.ksml.definition.KeyValueStateStoreDefinition;
import io.axual.ksml.definition.StateStoreDefinition;
import io.axual.ksml.definition.WindowStateStoreDefinition;
import io.axual.ksml.exception.ExecutionException;
import io.axual.ksml.store.StoreUpgrade.SharedJoinStore;
import io.axual.ksml.type.UserType;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFileAttributeView;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.function.Supplier;
import java.util.stream.Stream;

import static io.axual.ksml.testutil.LogCapture.stderrOf;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * The one-time check of the local state that KSML 1.x left: it stops when state would be lost, and clears window
 * store state that this version can't read but can restore from the changelog.
 */
class StoreUpgradeTest {
    private static final UserType UNKNOWN = UserType.UNKNOWN;
    private static final String SHARED_JOIN_STORE = "this_store-outer-shared-join-store";

    @TempDir
    Path stateDirectory;

    private static WindowStateStoreDefinition windowStore(String name, boolean persistent, Boolean timestamped, Boolean logging) {
        return new WindowStateStoreDefinition(name, persistent, timestamped, Duration.ofHours(1), Duration.ofMinutes(1), false, UNKNOWN, UNKNOWN, false, logging);
    }

    private static KeyValueStateStoreDefinition keyValueStore(String name, boolean persistent, Boolean logging) {
        return new KeyValueStateStoreDefinition(name, persistent, null, false, null, null, UNKNOWN, UNKNOWN, false, logging);
    }

    // Stores declared in an operation without a name, which KSML 1.x named after the step
    private static KeyValueStateStoreDefinition keyValueStoreWithoutName(String name, String ksml1Name) {
        return new KeyValueStateStoreDefinition(name, true, null, false, null, null, UNKNOWN, UNKNOWN, false, null, true, ksml1Name);
    }

    private static WindowStateStoreDefinition windowStoreWithoutName(String name, String ksml1Name) {
        return new WindowStateStoreDefinition(name, true, null, Duration.ofHours(1), Duration.ofMinutes(1), false, UNKNOWN, UNKNOWN, false, null, true, ksml1Name);
    }

    // The shared store of an outer join of the stores 'this_store' and 'other_store'
    private static SharedJoinStore sharedJoinStore(boolean persistent, Boolean thisLogging, Boolean otherLogging) {
        return new SharedJoinStore(SHARED_JOIN_STORE, windowStore("this_store", persistent, null, thisLogging), windowStore("other_store", persistent, null, otherLogging));
    }

    private Path applicationDirectory() {
        return stateDirectory.resolve("app");
    }

    // Settings of a cluster without topics, so the check finds only local state
    private static StoreUpgrade.Settings settings(boolean wipesTasks, boolean dslStoresInMemory) {
        return new StoreUpgrade.Settings(wipesTasks, dslStoresInMemory, false, List::of);
    }

    private void prepare(List<? extends StateStoreDefinition> stores) {
        // As in a topology where Python functions use every store
        prepare(stores, List.of());
    }

    private void prepare(List<? extends StateStoreDefinition> stores, List<SharedJoinStore> sharedJoinStores) {
        StoreUpgrade.prepare(applicationDirectory(), stores, stores, sharedJoinStores, List.of(), names(topologyStores(stores, sharedJoinStores)), settings(false, false));
    }

    // As in a topology of the namespace 'myapp' with the given stores, each with a changelog topic
    private static StoreUpgrade.TopologyNames names(Collection<String> stores) {
        return new StoreUpgrade.TopologyNames(stores, stores.stream().map(store -> "app-" + store + "-changelog").toList(), List.of("myapp"));
    }

    // As in a topology that has only the given stores
    private static List<String> topologyStores(List<? extends StateStoreDefinition> stores, List<SharedJoinStore> sharedJoinStores) {
        return Stream.concat(stores.stream().map(StateStoreDefinition::name), sharedJoinStores.stream().map(SharedJoinStore::name)).toList();
    }

    // An empty state directory with the given topics in the cluster
    private void prepareWithTopics(List<? extends StateStoreDefinition> stores, List<String> topologyStores, List<String> topics) {
        StoreUpgrade.prepare(applicationDirectory(), stores, List.of(), List.of(), List.of(), names(topologyStores), new StoreUpgrade.Settings(false, false, false, () -> topics));
    }

    private void prepareWithExactlyOnce(List<? extends StateStoreDefinition> stores) {
        prepareWithExactlyOnce(stores, List.of());
    }

    private void prepareWithExactlyOnce(List<? extends StateStoreDefinition> stores, List<SharedJoinStore> sharedJoinStores) {
        StoreUpgrade.prepare(applicationDirectory(), stores, stores, sharedJoinStores, List.of(), names(topologyStores(stores, sharedJoinStores)), settings(true, false));
    }

    private Path createWindowStore(String task, String store) throws IOException {
        final var storeDirectory = applicationDirectory().resolve(task).resolve(store);
        Files.createDirectories(storeDirectory.resolve(store + ".1794319200000"));
        Files.writeString(storeDirectory.resolve(store + ".1794319200000").resolve("000010.sst"), "data");
        Files.writeString(applicationDirectory().resolve(task).resolve(store + ".position"), "position");
        return storeDirectory;
    }

    private Path createKeyValueStore(String task, String store) throws IOException {
        final var storeDirectory = applicationDirectory().resolve(task).resolve("rocksdb").resolve(store);
        Files.createDirectories(storeDirectory);
        Files.writeString(storeDirectory.resolve("000010.sst"), "data");
        return storeDirectory;
    }

    // The files that RocksDB creates when it opens a store, without data, as KSML 1.3.x leaves them after a clean stop
    private static Path createEmptyRocksDb(Path directory) throws IOException {
        Files.createDirectories(directory);
        for (final var file : List.of("000004.log", "CURRENT", "IDENTITY", "LOCK", "LOG", "MANIFEST-000005", "OPTIONS-000007")) {
            Files.writeString(directory.resolve(file), "");
        }
        return directory;
    }

    private Path createCheckpoint(String task) throws IOException {
        Files.createDirectories(applicationDirectory().resolve(task));
        return Files.writeString(applicationDirectory().resolve(task).resolve(".checkpoint"), "checkpoint");
    }

    private Path marker() {
        return applicationDirectory().resolve(StoreUpgrade.MARKER_FILE);
    }

    @Test
    @DisplayName("deletes the timestamped window stores with a changelog of every task, with their position files and the checkpoint of their task")
    void deletesRestorableWindowStoreState() throws IOException {
        createWindowStore("0_0", "window_timestamped");
        createWindowStore("1_2", "window_timestamped");
        final var plain = createWindowStore("0_0", "window_plain");
        final var keyValue = createKeyValueStore("0_0", "key_value");
        final var otherCheckpoint = createCheckpoint("2_0");
        createCheckpoint("0_0");
        createCheckpoint("1_2");
        // Not a task directory
        final var notATask = createWindowStore("other", "window_timestamped");

        prepare(List.of(
                windowStore("window_timestamped", true, true, true),
                // A plain store in KSML 1.x: Kafka Streams converts it itself
                windowStore("window_plain", true, null, true),
                keyValueStore("key_value", true, false)));

        for (final var task : List.of("0_0", "1_2")) {
            assertThat(applicationDirectory().resolve(task).resolve("window_timestamped")).doesNotExist();
            assertThat(applicationDirectory().resolve(task).resolve("window_timestamped.position")).doesNotExist();
            assertThat(applicationDirectory().resolve(task).resolve(".checkpoint")).doesNotExist();
        }
        assertThat(plain).exists();
        assertThat(keyValue).exists();
        assertThat(otherCheckpoint).exists();
        assertThat(notATask).exists();
        assertThat(marker()).exists();
    }

    @Test
    @DisplayName("deletes the checkpoint before the stores, so a stop halfway leaves no old offsets for an empty store")
    void deletesCheckpointFirst() throws IOException {
        final var store = createWindowStore("0_0", "window_timestamped");
        final var checkpoint = createCheckpoint("0_0");
        final var segment = store.resolve("window_timestamped.1794319200000");
        final var stores = List.of(windowStore("window_timestamped", true, true, true));
        // A segment that can't be deleted stops the delete halfway, as a crash would
        assumeTrue(Files.getFileStore(segment).supportsFileAttributeView(PosixFileAttributeView.class));
        final var permissions = Files.getPosixFilePermissions(segment);
        Files.setPosixFilePermissions(segment, PosixFilePermissions.fromString("r-x------"));
        try {
            assumeTrue(!Files.isWritable(segment), "the user can delete files from a read-only directory");

            assertThatThrownBy(() -> prepare(stores)).isInstanceOf(ExecutionException.class);
            assertThat(checkpoint).doesNotExist();
            assertThat(store).exists();
            assertThat(marker()).doesNotExist();
        } finally {
            Files.setPosixFilePermissions(segment, permissions);
        }

        prepare(stores);

        assertThat(store).doesNotExist();
        assertThat(marker()).exists();
    }

    // Runs the check on a store whose segment folder can't be read, which Files.walk reports while it iterates
    private static void withUnreadableSegment(Path segment, Runnable check) throws IOException {
        assumeTrue(Files.getFileStore(segment).supportsFileAttributeView(PosixFileAttributeView.class));
        final var permissions = Files.getPosixFilePermissions(segment);
        Files.setPosixFilePermissions(segment, PosixFilePermissions.fromString("---------"));
        try {
            assumeTrue(!Files.isReadable(segment), "the user can read an unreadable directory");
            check.run();
        } finally {
            Files.setPosixFilePermissions(segment, permissions);
        }
    }

    @Test
    @DisplayName("counts a store with an unreadable segment folder as state, and stops")
    void stopsForUnreadableSegment() throws IOException {
        final var store = applicationDirectory().resolve("0_0").resolve("window_plain");
        final var segment = createEmptyRocksDb(store.resolve("window_plain.1794319200000"));
        final var stores = List.of(windowStore("window_plain", true, null, null));

        withUnreadableSegment(segment, () ->
                assertThatThrownBy(() -> prepare(stores))
                        .isInstanceOf(ExecutionException.class)
                        .hasMessageContaining("Store 'window_plain' has local state in task 0_0"));
        assertThat(segment).exists();
        assertThat(marker()).doesNotExist();
    }

    @Test
    @DisplayName("stops with the KSML error when a segment folder of a store to delete can't be read")
    void stopsWhenSegmentToDeleteIsUnreadable() throws IOException {
        final var store = createWindowStore("0_0", "window_timestamped");
        final var segment = store.resolve("window_timestamped.1794319200000");
        final var stores = List.of(windowStore("window_timestamped", true, true, true));

        withUnreadableSegment(segment, () ->
                assertThatThrownBy(() -> prepare(stores))
                        .isInstanceOf(ExecutionException.class)
                        .hasMessageContaining("Could not check the KSML 1.x store state in"));
        assertThat(segment).exists();
        assertThat(marker()).doesNotExist();
    }

    @Test
    @DisplayName("stops for a persistent store with local state that leaves out logging, and changes nothing")
    void stopsForUnloggedState() throws IOException {
        final var keyValue = createKeyValueStore("0_1", "key_value");
        final var window = createWindowStore("0_0", "window_plain");
        final var restorable = createWindowStore("0_0", "window_timestamped");
        final var checkpoint = createCheckpoint("0_0");
        final var stores = List.of(
                keyValueStore("key_value", true, null),
                windowStore("window_plain", true, null, null),
                windowStore("window_timestamped", true, true, true));

        assertThatThrownBy(() -> prepare(stores))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("Store 'key_value' has local state in task 0_1")
                .hasMessageContaining("Store 'window_plain' has local state in task 0_0")
                .hasMessageContaining("logging: false")
                .hasMessageNotContaining("window_timestamped");
        assertThat(keyValue).exists();
        assertThat(window).exists();
        assertThat(restorable).exists();
        assertThat(checkpoint).exists();
        assertThat(marker()).doesNotExist();
    }

    @Test
    @DisplayName("with exactly-once, says that logging: true deletes the task, with the stores of the task that keep their state")
    void warnsThatExactlyOnceWipesUnloggedTask() throws IOException {
        createKeyValueStore("0_1", "key_value");
        createKeyValueStore("0_1", "key_value_unlogged");
        createKeyValueStore("1_0", "other_task_unlogged");
        final var stores = List.of(
                keyValueStore("key_value", true, null),
                keyValueStore("key_value_unlogged", true, false),
                keyValueStore("other_task_unlogged", true, false));

        assertThatThrownBy(() -> prepareWithExactlyOnce(stores))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("With exactly-once processing, 'logging: true' makes Kafka Streams delete all state of task 0_1,"
                        + " also of 'key_value_unlogged' with 'logging: false', until 'key_value' has written to its new changelog there.")
                .hasMessageContaining("Run with 'processing.guarantee: at_least_once' until then.")
                .hasMessageNotContaining("other_task_unlogged");
        assertThat(marker()).doesNotExist();
    }

    @Test
    @DisplayName("with at-least-once, does not warn that logging: true deletes the task")
    void doesNotWarnAboutWipeWithAtLeastOnce() throws IOException {
        createKeyValueStore("0_1", "key_value");
        createKeyValueStore("0_1", "key_value_unlogged");
        final var stores = List.of(keyValueStore("key_value", true, null), keyValueStore("key_value_unlogged", true, false));

        assertThatThrownBy(() -> prepare(stores))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("Store 'key_value' has local state in task 0_1")
                .hasMessageNotContaining("exactly-once");
    }

    @Test
    @DisplayName("keeps the local state of a store that sets logging explicitly")
    void keepsStateWithExplicitLogging() throws IOException {
        final var unlogged = createKeyValueStore("0_0", "key_value_unlogged");
        final var logged = createKeyValueStore("0_0", "key_value_logged");

        prepare(List.of(keyValueStore("key_value_unlogged", true, false), keyValueStore("key_value_logged", true, true)));

        assertThat(unlogged).exists();
        assertThat(logged).exists();
        assertThat(marker()).exists();
    }

    @Test
    @DisplayName("keeps the local state of a store pinned to a name that Kafka Streams generated in KSML 1.x, which had a changelog")
    void keepsStateOfStorePinnedToGeneratedName() throws IOException {
        final var count = createKeyValueStore("0_0", "KSTREAM-AGGREGATE-STATE-STORE-0000000001");
        final var tableCount = createKeyValueStore("0_0", "KTABLE-AGGREGATE-STATE-STORE-0000000004");
        final var windowedCount = createWindowStore("1_0", "KSTREAM-AGGREGATE-STATE-STORE-0000000005");

        prepare(List.of(
                keyValueStore("KSTREAM-AGGREGATE-STATE-STORE-0000000001", true, null),
                keyValueStore("KTABLE-AGGREGATE-STATE-STORE-0000000004", true, null),
                windowStore("KSTREAM-AGGREGATE-STATE-STORE-0000000005", true, null, null)));

        assertThat(count).exists();
        assertThat(tableCount).exists();
        assertThat(windowedCount).exists();
        assertThat(marker()).exists();
    }

    @Test
    @DisplayName("stops for a store with local state whose name only looks like one that Kafka Streams generated")
    void stopsForUnloggedStateWithNameLikeGenerated() throws IOException {
        createKeyValueStore("0_0", "KSTREAM-my-store");

        assertThatThrownBy(() -> prepare(List.of(keyValueStore("KSTREAM-my-store", true, null))))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("Store 'KSTREAM-my-store' has local state in task 0_0");
    }

    @Test
    @DisplayName("stops for a timestamped window store without a changelog, whatever logging says, and names the files to delete")
    void stopsForUnreadableState() throws IOException {
        final var unset = createWindowStore("0_0", "window_unset");
        final var unlogged = createWindowStore("1_0", "window_unlogged");
        final var stores = List.of(
                windowStore("window_unset", true, true, null),
                windowStore("window_unlogged", true, true, false));

        assertThatThrownBy(() -> prepare(stores))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("Window store 'window_unset' has local state in task 0_0")
                .hasMessageContaining("Window store 'window_unlogged' has local state in task 1_0")
                .hasMessageContaining(unset.toString())
                .hasMessageContaining(unlogged + ".position");
        assertThat(unset).exists();
        assertThat(unlogged).exists();
        assertThat(marker()).doesNotExist();
    }

    @Test
    @DisplayName("stops when a store declared without a name has local state under the name KSML 1.x gave it, and changes nothing (AXPD-12452)")
    void stopsForStateUnderKsml1NameOfStoreDeclaredWithoutName() throws IOException {
        final var keyValue = createKeyValueStore("0_0", "step2");
        final var window = createWindowStore("1_0", "step3");
        final var stores = List.of(
                keyValueStoreWithoutName("myapp_count_pages_count", "step2"),
                windowStoreWithoutName("myapp_count_windows_count", "step3"));

        assertThatThrownBy(() -> prepare(stores))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("Store 'myapp_count_pages_count' is declared without a name. KSML 1.x named it 'step2', which has local state in task 0_0")
                .hasMessageContaining("Set 'name: step2' on the store to keep the data, or delete " + keyValue + " to start it empty.")
                .hasMessageContaining("Store 'myapp_count_windows_count' is declared without a name. KSML 1.x named it 'step3', which has local state in task 1_0")
                .hasMessageContaining("delete " + window + ", " + applicationDirectory().resolve("1_0").resolve("step3.position") + " to start it empty.");
        assertThat(keyValue).exists();
        assertThat(window).exists();
        assertThat(marker()).doesNotExist();
    }

    @Test
    @DisplayName("starts when a store declared without a name has no files under the name KSML 1.x gave it (AXPD-12452)")
    void startsWithoutStateUnderKsml1Name() throws IOException {
        createKeyValueStore("0_0", "other_store");

        prepare(List.of(keyValueStoreWithoutName("myapp_count_pages_count", "step2"), keyValueStore("other_store", true, false)));

        assertThat(marker()).exists();
    }

    @Test
    @DisplayName("stops when a store declared without a name has RocksDB files without data under the name KSML 1.x gave it: its data can be in the changelog only (AXPD-12452)")
    void stopsForFilesWithoutDataUnderKsml1Name() throws IOException {
        final var keyValue = createEmptyRocksDb(applicationDirectory().resolve("0_0").resolve("rocksdb").resolve("step2"));

        assertThatThrownBy(() -> prepare(List.of(keyValueStoreWithoutName("myapp_count_pages_count", "step2"))))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("Store 'myapp_count_pages_count' is declared without a name. KSML 1.x named it 'step2', which has local state in task 0_0")
                .hasMessageContaining("or delete " + keyValue + " to start it empty.");
        assertThat(marker()).doesNotExist();
    }

    @Test
    @DisplayName("stops when a store that Kafka Streams named in KSML 1.x has local state that no store of the topology uses, and changes nothing (AXPD-12452)")
    void stopsForStateOfUnusedGeneratedStore() throws IOException {
        final var keyValue = createKeyValueStore("0_0", "KSTREAM-AGGREGATE-STATE-STORE-0000000003");
        createKeyValueStore("0_1", "KSTREAM-AGGREGATE-STATE-STORE-0000000003");
        final var window = createWindowStore("1_0", "KSTREAM-AGGREGATE-STATE-STORE-0000000007");

        // As for a count without store: its generated store is left out of the stores to check
        assertThatThrownBy(() -> StoreUpgrade.prepare(applicationDirectory(), List.of(), List.of(), List.of(), List.of(), names(List.of("myapp_click_counter")), settings(false, false)))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("Store 'KSTREAM-AGGREGATE-STATE-STORE-0000000003' has local state in task 0_0, 0_1, but no step uses it.")
                .hasMessageContaining("set 'store: { name: KSTREAM-AGGREGATE-STATE-STORE-0000000003, type: ... }' on it to keep the data, or delete "
                        + keyValue + ", " + applicationDirectory().resolve("0_1").resolve("rocksdb").resolve("KSTREAM-AGGREGATE-STATE-STORE-0000000003") + " to start it empty.")
                .hasMessageContaining("Store 'KSTREAM-AGGREGATE-STATE-STORE-0000000007' has local state in task 1_0")
                .hasMessageContaining("delete " + window + ", " + applicationDirectory().resolve("1_0").resolve("KSTREAM-AGGREGATE-STATE-STORE-0000000007.position") + " to start it empty.");
        assertThat(keyValue).exists();
        assertThat(window).exists();
        assertThat(marker()).doesNotExist();
    }

    @Test
    @DisplayName("starts when a store that Kafka Streams named in KSML 1.x is still in the topology (AXPD-12452)")
    void startsForGeneratedStoreInTopology() throws IOException {
        createKeyValueStore("0_0", "KSTREAM-AGGREGATE-STATE-STORE-0000000003");
        // A store whose name only looks like one that Kafka Streams generated
        createKeyValueStore("0_0", "KSTREAM-my-store");
        final var stores = List.of(keyValueStore("KSTREAM-AGGREGATE-STATE-STORE-0000000003", true, null));

        prepare(stores);

        assertThat(marker()).exists();
    }

    @Test
    @DisplayName("stops when a store that Kafka Streams named in KSML 1.x has RocksDB files without data: its data can be in the changelog only (AXPD-12452)")
    void stopsForFilesWithoutDataOfUnusedGeneratedStore() throws IOException {
        final var keyValue = createEmptyRocksDb(applicationDirectory().resolve("0_0").resolve("rocksdb").resolve("KSTREAM-REDUCE-STATE-STORE-0000000005"));
        final var window = Files.createDirectories(applicationDirectory().resolve("1_0").resolve("KSTREAM-AGGREGATE-STATE-STORE-0000000007"));

        assertThatThrownBy(() -> StoreUpgrade.prepare(applicationDirectory(), List.of(), List.of(), List.of(), List.of(), names(List.of("myapp_click_counter")), settings(false, false)))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("Store 'KSTREAM-REDUCE-STATE-STORE-0000000005' has local state in task 0_0, but no step uses it.")
                .hasMessageContaining("Store 'KSTREAM-AGGREGATE-STATE-STORE-0000000007' has local state in task 1_0, but no step uses it.");
        assertThat(keyValue).exists();
        assertThat(window).exists();
        assertThat(marker()).doesNotExist();
    }

    @Test
    @DisplayName("stops when the subscription store of a foreign-key join that KSML 1.x named after its step has local state that no store of the topology uses, and changes nothing (AXPD-12452)")
    void stopsForStateOfUnusedKsml1SubscriptionStore() throws IOException {
        final var subscription = createKeyValueStore("1_0", "myapp_step2-subscription-store");
        final var suffixed = createKeyValueStore("1_0", "myapp_step2_001-subscription-store");

        // As for a foreign-key join without name:, whose subscription store KSML now names after the pipeline
        assertThatThrownBy(() -> StoreUpgrade.prepare(applicationDirectory(), List.of(), List.of(), List.of(), List.of(), names(List.of("myapp_orders_join-subscription-store")), settings(false, false)))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("Store 'myapp_step2-subscription-store' has local state in task 1_0, but no step uses it.")
                .hasMessageContaining("Set 'name: step2' on the join to keep the data, or delete " + subscription + " to start it empty.")
                .hasMessageContaining("Store 'myapp_step2_001-subscription-store' has local state in task 1_0, but no step uses it.")
                .hasMessageContaining("Set 'name: step2_001' on the join to keep the data, or delete " + suffixed + " to start it empty.");
        assertThat(subscription).exists();
        assertThat(suffixed).exists();
        assertThat(marker()).doesNotExist();
    }

    @Test
    @DisplayName("starts when the subscription store that KSML 1.x named is still in the topology, and doesn't check subscription stores that KSML 1.x didn't name (AXPD-12452)")
    void startsForKsml1SubscriptionStoreInTopology() throws IOException {
        createKeyValueStore("1_0", "myapp_step2-subscription-store");
        // Named after a name: in 1.x, or after the pipeline in 2.0, so a missing one is a change of the definition
        createKeyValueStore("1_0", "myapp_enrich-subscription-store");
        createKeyValueStore("1_0", "myapp_orders_join-subscription-store");

        StoreUpgrade.prepare(applicationDirectory(), List.of(), List.of(), List.of(), List.of(), names(List.of("myapp_step2-subscription-store")), settings(false, false));

        // Without persistent stores to check, it changes no state, and marks the tasks
        assertThat(marker()).exists();
    }

    @Test
    @DisplayName("after a start without persistent stores, doesn't take a 2.0 subscription store named after a step for 1.x state")
    void ignoresStepNamedSubscriptionStoreAfterTheFirstStart() throws IOException {
        // A foreign-key join with name: step2 in 2.0, without persistent stores to check
        final var subscription = createKeyValueStore("1_0", "myapp_step2-subscription-store");
        StoreUpgrade.prepare(applicationDirectory(), List.of(), List.of(), List.of(), List.of(), names(List.of("myapp_step2-subscription-store")), settings(false, false));

        // The join is renamed, and its old state is left behind
        StoreUpgrade.prepare(applicationDirectory(), List.of(), List.of(), List.of(), List.of(), names(List.of("myapp_enrich-subscription-store")), settings(false, false));

        assertThat(subscription).exists();
        assertThat(marker()).exists();
    }

    @Test
    @DisplayName("after a first start without tasks, doesn't take a 2.0 subscription store named after a step for 1.x state")
    void ignoresStepNamedSubscriptionStoreAfterAFirstStartWithoutTasks() throws IOException {
        // A new app with a foreign-key join with name: step2 in 2.0: on the first start it has no tasks yet
        StoreUpgrade.prepare(applicationDirectory(), List.of(), List.of(), List.of(), List.of(), names(List.of("myapp_step2-subscription-store")), settings(false, false));
        final var subscription = createKeyValueStore("1_0", "myapp_step2-subscription-store");

        // The join is renamed, and its old state is left behind
        StoreUpgrade.prepare(applicationDirectory(), List.of(), List.of(), List.of(), List.of(), names(List.of("myapp_enrich-subscription-store")), settings(false, false));

        assertThat(subscription).exists();
        assertThat(marker()).exists();
    }

    @Test
    @DisplayName("on a first start without tasks, marks the state directory when the generated stores are persistent")
    void marksFirstStartWithoutTasksWithPersistentGeneratedStores() {
        // A count without store: Kafka Streams makes its generated store persistent by default
        StoreUpgrade.prepare(applicationDirectory(), List.of(), List.of(), List.of(), List.of(), names(List.of("myapp_count_clicks_count")), settings(false, false));

        assertThat(marker()).exists();
    }

    @Test
    @DisplayName("on a first start without tasks, leaves the state directory alone when dsl.store.suppliers.class makes the generated stores in-memory")
    void leavesStateDirectoryAloneWithInMemoryGeneratedStores() {
        StoreUpgrade.prepare(applicationDirectory(), List.of(), List.of(), List.of(), List.of(), names(List.of("myapp_count_clicks_count")), settings(false, true));

        // As Kafka Streams, which makes no state directory for in-memory stores
        assertThat(applicationDirectory()).doesNotExist();
    }

    @Test
    @DisplayName("starts once the user has deleted the state that the check named")
    void startsAfterTheStateIsDeleted() throws IOException {
        createWindowStore("0_0", "window_unlogged");
        final var stores = List.of(windowStore("window_unlogged", true, true, false));
        assertThatThrownBy(() -> prepare(stores)).isInstanceOf(ExecutionException.class);

        Files.delete(applicationDirectory().resolve("0_0").resolve("window_unlogged.position"));
        try (var files = Files.walk(applicationDirectory().resolve("0_0").resolve("window_unlogged"))) {
            files.sorted(Comparator.reverseOrder()).forEach(path -> path.toFile().delete());
        }
        prepare(stores);

        assertThat(marker()).exists();
    }

    @Test
    @DisplayName("with exactly-once, stops when clearing a window store would delete a task with a store that keeps its state")
    void stopsWhenExactlyOnceWipesKeptState() throws IOException {
        final var window = createWindowStore("0_0", "window_timestamped");
        final var kept = createKeyValueStore("0_0", "key_value_unlogged");
        final var checkpoint = createCheckpoint("0_0");
        final var stores = List.of(windowStore("window_timestamped", true, true, true), keyValueStore("key_value_unlogged", true, false));

        assertThatThrownBy(() -> prepareWithExactlyOnce(stores))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("Task 0_0: KSML clears window store 'window_timestamped'")
                .hasMessageContaining("'key_value_unlogged' with 'logging: false'")
                .hasMessageContaining("processing.guarantee: at_least_once");
        assertThat(window).exists();
        assertThat(kept).exists();
        assertThat(checkpoint).exists();
        assertThat(marker()).doesNotExist();
    }

    @Test
    @DisplayName("with exactly-once, clears a window store when no store of its task keeps its state")
    void clearsWithExactlyOnceWithoutKeptStateInTask() throws IOException {
        final var window = createWindowStore("0_0", "window_timestamped");
        final var logged = createKeyValueStore("0_0", "key_value_logged");
        final var otherTask = createKeyValueStore("1_0", "key_value_unlogged");

        prepareWithExactlyOnce(List.of(
                windowStore("window_timestamped", true, true, true),
                keyValueStore("key_value_logged", true, true),
                keyValueStore("key_value_unlogged", true, false)));

        assertThat(window).doesNotExist();
        assertThat(logged).exists();
        assertThat(otherTask).exists();
        assertThat(marker()).exists();
    }

    @Test
    @DisplayName("with at-least-once, clears a window store next to a store that keeps its state")
    void clearsWithAtLeastOnce() throws IOException {
        final var window = createWindowStore("0_0", "window_timestamped");
        final var kept = createKeyValueStore("0_0", "key_value_unlogged");

        prepare(List.of(windowStore("window_timestamped", true, true, true), keyValueStore("key_value_unlogged", true, false)));

        assertThat(window).doesNotExist();
        assertThat(kept).exists();
    }

    @ParameterizedTest(name = "thisStore logging: {0}, otherStore logging: {1}")
    @CsvSource(nullValues = "unset", value = {"unset, unset", "false, unset", "unset, false", "false, true"})
    @DisplayName("stops for the shared store of a join that had no changelog in KSML 1.x and gets one now, and changes nothing")
    void stopsForUnloggedSharedJoinState(Boolean thisLogging, Boolean otherLogging) throws IOException {
        final var shared = createKeyValueStore("0_0", SHARED_JOIN_STORE);
        final var checkpoint = createCheckpoint("0_0");
        final var sharedJoinStores = List.of(sharedJoinStore(true, thisLogging, otherLogging));

        assertThatThrownBy(() -> prepare(List.of(), sharedJoinStores))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("The shared store '" + SHARED_JOIN_STORE + "' of the join of 'this_store' and 'other_store' has local state in task 0_0")
                .hasMessageContaining("Set 'logging: false' on both 'this_store' and 'other_store'")
                .hasMessageContaining("'logging: true' on 'this_store'");
        assertThat(shared).exists();
        assertThat(checkpoint).exists();
        assertThat(marker()).doesNotExist();
    }

    @Test
    @DisplayName("with exactly-once, says that logging: true on thisStore deletes the task of the shared join store")
    void warnsThatExactlyOnceWipesSharedJoinTask() throws IOException {
        createKeyValueStore("1_0", SHARED_JOIN_STORE);
        final var sharedJoinStores = List.of(sharedJoinStore(true, null, null));

        assertThatThrownBy(() -> prepareWithExactlyOnce(List.of(), sharedJoinStores))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("'logging: true' on 'this_store'")
                .hasMessageContaining("With exactly-once processing, 'logging: true' makes Kafka Streams delete all state of task 1_0,"
                        + " until '" + SHARED_JOIN_STORE + "' has written to its new changelog there.");
    }

    @ParameterizedTest(name = "thisStore logging: {0}, otherStore logging: {1}")
    @CsvSource(nullValues = "unset", value = {
            // Logged in KSML 1.x
            "true, unset",
            // Not logged now either
            "false, false"})
    @DisplayName("keeps the local state of a shared join store whose changelog does not change")
    void keepsSharedJoinStateWithoutNewChangelog(Boolean thisLogging, Boolean otherLogging) throws IOException {
        final var shared = createKeyValueStore("0_0", SHARED_JOIN_STORE);

        prepare(List.of(), List.of(sharedJoinStore(true, thisLogging, otherLogging)));

        assertThat(shared).exists();
        assertThat(marker()).exists();
    }

    @Test
    @DisplayName("marks the state directory of an application whose only persistent stores are join stores")
    void marksApplicationWithOnlyJoinStores() throws IOException {
        Files.createDirectories(applicationDirectory().resolve("0_0"));

        prepare(List.of(), List.of(sharedJoinStore(true, null, null)));

        assertThat(marker()).exists();
    }

    @Test
    @DisplayName("with exactly-once, stops when clearing a window store would delete a task with a shared join store that keeps its state")
    void stopsWhenExactlyOnceWipesSharedJoinState() throws IOException {
        final var window = createWindowStore("0_0", "window_timestamped");
        final var shared = createKeyValueStore("0_0", SHARED_JOIN_STORE);

        assertThatThrownBy(() -> prepareWithExactlyOnce(List.of(windowStore("window_timestamped", true, true, true)), List.of(sharedJoinStore(true, false, false))))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("Task 0_0: KSML clears window store 'window_timestamped'")
                .hasMessageContaining("'" + SHARED_JOIN_STORE + "' with 'logging: false'");
        assertThat(window).exists();
        assertThat(shared).exists();
        assertThat(marker()).doesNotExist();
    }

    @Test
    @DisplayName("checks only the window stores of Python functions for the KSML 1.x format")
    void checksOnlyPythonWindowStoresForTheFormat() throws IOException {
        final var dslStore = createWindowStore("0_0", "window_dsl");
        final var store = windowStore("window_dsl", true, true, true);

        StoreUpgrade.prepare(applicationDirectory(), List.of(store), List.of(), List.of(), List.of(), names(List.of(store.name())), settings(false, false));

        assertThat(dslStore).exists();
        assertThat(marker()).exists();
    }

    @Test
    @DisplayName("ignores stores without local state and in-memory stores")
    void ignoresStoresWithoutState() throws IOException {
        Files.createDirectories(applicationDirectory().resolve("0_0"));

        prepare(List.of(
                keyValueStore("key_value", true, null),
                windowStore("window_timestamped", true, true, null),
                keyValueStore("key_value_memory", false, null)));

        assertThat(marker()).exists();
    }

    @Test
    @DisplayName("ignores stores whose RocksDB files hold no data, as KSML 1.3.x leaves them")
    void ignoresStoresWithoutData() throws IOException {
        final var task = applicationDirectory().resolve("0_0");
        final var keyValue = createEmptyRocksDb(task.resolve("rocksdb").resolve("key_value"));
        final var window = createEmptyRocksDb(task.resolve("window_plain").resolve("window_plain.1794319200000"));
        final var unreadable = createEmptyRocksDb(task.resolve("window_unlogged").resolve("window_unlogged.1794319200000"));
        final var shared = createEmptyRocksDb(task.resolve("rocksdb").resolve(SHARED_JOIN_STORE));

        prepare(List.of(
                        keyValueStore("key_value", true, null),
                        windowStore("window_plain", true, null, null),
                        windowStore("window_unlogged", true, true, false)),
                List.of(sharedJoinStore(true, null, null)));

        assertThat(keyValue).exists();
        assertThat(window).exists();
        assertThat(unreadable).exists();
        assertThat(shared).exists();
        assertThat(marker()).exists();
    }

    @Test
    @DisplayName("with exactly-once, clears a window store next to a store that keeps its state but has no data")
    void clearsWithExactlyOnceNextToStoreWithoutData() throws IOException {
        final var window = createWindowStore("0_0", "window_timestamped");
        final var kept = createEmptyRocksDb(applicationDirectory().resolve("0_0").resolve("rocksdb").resolve("key_value_unlogged"));

        prepareWithExactlyOnce(List.of(windowStore("window_timestamped", true, true, true), keyValueStore("key_value_unlogged", true, false)));

        assertThat(window).doesNotExist();
        assertThat(kept).exists();
        assertThat(marker()).exists();
    }

    @Test
    @DisplayName("counts BlobDB files as data")
    void stopsForBlobData() throws IOException {
        final var keyValue = createEmptyRocksDb(applicationDirectory().resolve("0_0").resolve("rocksdb").resolve("key_value"));
        Files.writeString(keyValue.resolve("000012.blob"), "data");
        final var stores = List.of(keyValueStore("key_value", true, null));

        assertThatThrownBy(() -> prepare(stores))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("Store 'key_value' has local state in task 0_0");
        assertThat(marker()).doesNotExist();
    }

    @Test
    @DisplayName("leaves a marked application directory alone, so the check runs once")
    void keepsMarkedState() throws IOException {
        final var stores = List.of(windowStore("window_timestamped", true, true, true), keyValueStore("key_value", true, null));
        createWindowStore("0_0", "window_timestamped");
        prepare(stores);

        // Kafka Streams has written the stores since the check
        final var window = createWindowStore("0_0", "window_timestamped");
        final var keyValue = createKeyValueStore("0_0", "key_value");
        final var checkpoint = createCheckpoint("0_0");
        prepare(stores);

        assertThat(window).exists();
        assertThat(applicationDirectory().resolve("0_0").resolve("window_timestamped.position")).exists();
        assertThat(keyValue).exists();
        assertThat(checkpoint).exists();
    }

    @Test
    @DisplayName("creates and marks a missing application directory")
    void marksNewApplicationDirectory() {
        prepare(List.of(keyValueStore("key_value", true, null)));

        assertThat(marker()).exists();
    }

    @Test
    @DisplayName("leaves the state directory alone without persistent stores")
    void ignoresApplicationWithoutPersistentStores() {
        prepare(List.of(windowStore("window_memory", false, true, null), keyValueStore("key_value_memory", false, null)));
        prepare(List.of());

        assertThat(applicationDirectory()).doesNotExist();
    }

    @Test
    @DisplayName("stops for the changelog topic of a store that Kafka Streams named in KSML 1.x and no store of the topology uses, with an empty state directory (AXPD-12452)")
    void stopsForChangelogOfUnusedGeneratedStore() {
        final var topics = List.of(
                "app-KSTREAM-AGGREGATE-STATE-STORE-0000000003-changelog",
                "app-KSTREAM-AGGREGATE-STATE-STORE-0000000003-repartition",
                "app-myapp_click_counter-changelog",
                "clicks");

        assertThatThrownBy(() -> prepareWithTopics(List.of(), List.of("myapp_click_counter"), topics))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("Store 'KSTREAM-AGGREGATE-STATE-STORE-0000000003' has the changelog topic 'app-KSTREAM-AGGREGATE-STATE-STORE-0000000003-changelog', but no step uses it.")
                .hasMessageContaining("set 'store: { name: KSTREAM-AGGREGATE-STATE-STORE-0000000003, type: ... }' on it to keep the data,"
                        + " or set 'allowUnusedKsml1State: true' in the 'ksml' section of the runner configuration to start it empty.")
                .hasMessageNotContaining("myapp_click_counter'");
        assertThat(marker()).doesNotExist();
    }

    @Test
    @DisplayName("stops for the changelog topics of a store declared without a name and of a subscription store, under the names KSML 1.x gave them (AXPD-12452)")
    void stopsForChangelogsOfRenamedAndSubscriptionStores() {
        final var store = keyValueStoreWithoutName("myapp_count_pages_count", "step2");
        final var topics = List.of("app-step2-changelog", "app-myapp_step4-subscription-store-changelog", "app-myapp_step4-subscription-registration-topic");

        assertThatThrownBy(() -> prepareWithTopics(List.of(store), List.of(store.name(), "myapp_orders_join-subscription-store"), topics))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("Store 'myapp_count_pages_count' is declared without a name. KSML 1.x named it 'step2', which has the changelog topic 'app-step2-changelog'.")
                .hasMessageContaining("Set 'name: step2' on the store to keep the data, or set 'allowUnusedKsml1State: true'")
                .hasMessageContaining("Store 'myapp_step4-subscription-store' has the changelog topic 'app-myapp_step4-subscription-store-changelog', but no step uses it.")
                .hasMessageContaining("Set 'name: step4' on the join to keep the data");
        assertThat(marker()).doesNotExist();
    }

    @Test
    @DisplayName("names a store with both local files and a changelog topic once, with its files (AXPD-12452)")
    void namesStoreWithFilesAndChangelogOnce() throws IOException {
        createKeyValueStore("0_0", "KSTREAM-AGGREGATE-STATE-STORE-0000000003");

        assertThatThrownBy(() -> prepareWithTopics(List.of(), List.of("myapp_click_counter"), List.of("app-KSTREAM-AGGREGATE-STATE-STORE-0000000003-changelog")))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("has local state in task 0_0")
                .hasMessageNotContaining("has the changelog topic");
    }

    @Test
    @DisplayName("starts when the changelog topics of KSML 1.x belong to stores of the topology or to another application (AXPD-12452)")
    void startsForUsedChangelogs() {
        final var topics = List.of(
                "app-KSTREAM-AGGREGATE-STATE-STORE-0000000003-changelog",
                "other-KSTREAM-AGGREGATE-STATE-STORE-0000000001-changelog",
                "app-step2-changelog");

        prepareWithTopics(List.of(), List.of("KSTREAM-AGGREGATE-STATE-STORE-0000000003", "myapp_click_counter"), topics);

        assertThat(marker()).exists();
    }

    @Test
    @DisplayName("lists no topics for a topology without stores and internal topics, and only warns when it can't list them after the first start (AXPD-12452)")
    void listsNoTopicsWithoutStoresAndWarnsWhenMarked() throws Exception {
        final Supplier<Collection<String>> failingTopics = () -> {
            throw new IllegalStateException("can't list the topics");
        };

        StoreUpgrade.prepare(applicationDirectory(), List.of(), List.of(), List.of(), List.of(), names(List.of()), new StoreUpgrade.Settings(false, false, false, failingTopics));
        Files.createDirectories(applicationDirectory());
        Files.writeString(marker(), "checked");
        final var log = stderrOf(() -> StoreUpgrade.prepare(applicationDirectory(), List.of(), List.of(), List.of(), List.of(), names(List.of("myapp_click_counter")),
                new StoreUpgrade.Settings(false, false, false, failingTopics)));

        assertThat(log).contains("WARN").contains("Could not list the topics to look for internal topics that no step uses: can't list the topics");
        assertThat(marker()).exists();
    }

    @Test
    @DisplayName("stops the first start when it can't list the topics, and names the setting that starts without the KSML 1.x state (AXPD-12452)")
    void stopsFirstStartWhenTopicsCantBeListed() {
        final Supplier<Collection<String>> failingTopics = () -> {
            throw new IllegalStateException("can't list the topics");
        };
        final var settings = new StoreUpgrade.Settings(false, false, false, failingTopics);
        final var topology = names(List.of("myapp_click_counter"));

        assertThatThrownBy(() -> StoreUpgrade.prepare(applicationDirectory(), List.of(), List.of(), List.of(), List.of(), topology, settings))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("Could not list the topics to check for the changelog topics of KSML 1.x stores that no step uses.")
                .hasMessageContaining("set 'allowUnusedKsml1State: true' in the 'ksml' section of the runner configuration");
        assertThat(marker()).doesNotExist();
    }

    @Test
    @DisplayName("stops for the changelog topic of the buffer store of a suppress step that KSML 1.x named after its position (AXPD-12452)")
    void stopsForChangelogOfKsml1SuppressStore() {
        final var topics = List.of("app-myapp_pipelines_windowed_via_step4_suppress-store-changelog");

        assertThatThrownBy(() -> prepareWithTopics(List.of(), List.of("myapp_windowed_suppress-store"), topics))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("Store 'myapp_pipelines_windowed_via_step4_suppress-store' has the changelog topic"
                        + " 'app-myapp_pipelines_windowed_via_step4_suppress-store-changelog', but no step uses it.")
                .hasMessageContaining("Set 'name: pipelines_windowed_via_step4_suppress' on the suppress step to keep the data,"
                        + " or set 'allowUnusedKsml1State: true'");
        assertThat(marker()).doesNotExist();
    }

    @Test
    @DisplayName("starts when the KSML 1.x names are of another namespace, or of another application whose id starts with this one (AXPD-12452)")
    void startsForKsml1NamesOfOtherNamespaceOrApplication() throws Exception {
        final var topics = List.of(
                "app-v2-myapp_step2-subscription-store-changelog",
                "app-v2-myapp_pipelines_windowed_via_step4_suppress-store-changelog",
                "app-v2-KSTREAM-AGGREGATE-STATE-STORE-0000000001-changelog",
                "app-other_step2-subscription-store-changelog");

        final var log = stderrOf(() -> prepareWithTopics(List.of(), List.of("myapp_click_counter"), topics));

        // Not 1.x names of this application, so it only warns
        assertThat(log).contains("WARN").contains(String.join(", ", topics.stream().sorted().toList()));
        assertThat(marker()).exists();
    }

    @Test
    @DisplayName("warns once about the internal topics of the application that no step uses, such as the repartition and subscription topics of KSML 1.x (AXPD-12452)")
    void warnsForUnusedInternalTopics() throws Exception {
        final var topics = List.of(
                "app-myapp_step2-repartition",
                "app-KSTREAM-REPARTITION-0000000003-repartition",
                "app-myapp_step4-subscription-registration-topic",
                "app-myapp_step4-subscription-response-topic",
                "app-myapp_click_counter-changelog",
                "app-myapp_old_count-changelog",
                "app-output",
                "other-myapp_step2-repartition");

        final var log = stderrOf(() -> prepareWithTopics(List.of(), List.of("myapp_click_counter"), topics));

        final var warnings = log.lines().filter(line -> line.contains("WARN")).toList();
        assertThat(warnings).hasSize(1);
        assertThat(warnings.getFirst())
                .contains("No step uses the internal topics [app-KSTREAM-REPARTITION-0000000003-repartition, app-myapp_old_count-changelog,"
                        + " app-myapp_step2-repartition, app-myapp_step4-subscription-registration-topic, app-myapp_step4-subscription-response-topic].")
                .contains("Ignore the topics of another application whose application.id starts with 'app-'.");
        assertThat(marker()).exists();
    }

    @Test
    @DisplayName("after the first start, warns about the changelog topic of a store whose pipeline was renamed (AXPD-12452)")
    void warnsForRenamedPipelineAfterTheFirstStart() throws Exception {
        final var topics = List.of("app-myapp_reduced_reduce-changelog");
        final var firstLog = stderrOf(() -> prepareWithTopics(List.of(), List.of("myapp_reduced_reduce"), topics));
        assertThat(marker()).exists();

        final var log = stderrOf(() -> prepareWithTopics(List.of(), List.of("myapp_reduced2_reduce"), topics));

        assertThat(firstLog).doesNotContain("WARN");
        assertThat(log).contains("WARN").contains("No step uses the internal topics [app-myapp_reduced_reduce-changelog].");
    }

    @Test
    @DisplayName("with allowUnusedKsml1State, starts and warns about the changelog topics of the unused KSML 1.x stores (AXPD-12452)")
    void allowUnusedKsml1StateWarnsForUnusedChangelogs() throws Exception {
        final var topics = List.of("app-KSTREAM-AGGREGATE-STATE-STORE-0000000003-changelog");

        final var log = stderrOf(() -> StoreUpgrade.prepare(applicationDirectory(), List.of(), List.of(), List.of(), List.of(), names(List.of("myapp_click_counter")),
                new StoreUpgrade.Settings(false, false, true, () -> topics)));

        assertThat(log).contains("WARN").contains("No step uses the internal topics [app-KSTREAM-AGGREGATE-STATE-STORE-0000000003-changelog].");
        assertThat(marker()).exists();
    }

    @Test
    @DisplayName("with allowUnusedKsml1State, starts without the unused KSML 1.x state, also when it can't list the topics, and still checks the other stores (AXPD-12452)")
    void allowUnusedKsml1StateSkipsOnlyTheUnusedState() throws IOException {
        final var generated = createKeyValueStore("0_0", "KSTREAM-AGGREGATE-STATE-STORE-0000000003");
        final var renamed = createKeyValueStore("0_0", "step2");
        final Supplier<Collection<String>> failingTopics = () -> {
            throw new IllegalStateException("listed the topics");
        };
        final var settings = new StoreUpgrade.Settings(false, false, true, failingTopics);
        final var store = keyValueStoreWithoutName("myapp_count_pages_count", "step2");

        StoreUpgrade.prepare(applicationDirectory(), List.of(store), List.of(), List.of(), List.of(), names(List.of(store.name())), settings);

        assertThat(generated).exists();
        assertThat(renamed).exists();
        assertThat(marker()).exists();

        // The check of a store that keeps its name still runs
        Files.delete(marker());
        createKeyValueStore("1_0", "key_value");
        final var unlogged = keyValueStore("key_value", true, null);
        assertThatThrownBy(() -> StoreUpgrade.prepare(applicationDirectory(), List.of(unlogged), List.of(), List.of(), List.of(), names(List.of(unlogged.name())), settings))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("Store 'key_value' has local state in task 1_0 and leaves out 'logging'.");
    }

    @Test
    @DisplayName("logs which stores it deletes")
    void logsDeletedStores() throws Exception {
        createWindowStore("0_0", "window_timestamped");
        final var stores = List.of(windowStore("window_timestamped", true, true, true));

        final var log = stderrOf(() -> prepare(stores));

        assertThat(log.lines().filter(line -> line.contains("INFO") && line.contains("window_timestamped"))).hasSize(1);
    }

    // As a step that uses the store 'last_order', that optimization moved behind the repartition topic of a groupByKey
    private static final StoreUpgrade.MovedStore MOVED_STORE = new StoreUpgrade.MovedStore("last_order", "myapp_remember", "myapp_group-repartition", StoreUpgrade.MovedStore.Move.BEHIND, true);

    private void prepareWithMovedStore(List<String> topics, boolean allowUnusedKsml1State) {
        prepareWithMovedStore(MOVED_STORE, topics, allowUnusedKsml1State);
    }

    private void prepareWithMovedStore(StoreUpgrade.MovedStore moved, List<String> topics, boolean allowUnusedKsml1State) {
        final var store = keyValueStore("last_order", true, true);
        StoreUpgrade.prepare(applicationDirectory(), List.of(store), List.of(store), List.of(), List.of(moved), names(List.of("last_order")),
                new StoreUpgrade.Settings(false, false, allowUnusedKsml1State, () -> topics));
    }

    @Test
    @DisplayName("stops when a store whose step moved before the repartition topic has local state")
    void stopsForLocalStateOfStoreMovedBeforeTheTopic() throws IOException {
        createKeyValueStore("0_1", "last_order");
        final var moved = new StoreUpgrade.MovedStore("last_order", "myapp_by_user", "myapp_group-repartition", StoreUpgrade.MovedStore.Move.BEFORE, true);

        assertThatThrownBy(() -> prepareWithMovedStore(moved, List.of("app-last_order-changelog"), false))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("its step 'myapp_by_user' now runs before the repartition topic 'myapp_group-repartition'")
                .hasMessageContaining("reprocess the input with the Kafka Streams application reset tool")
                .hasMessageNotContaining("topology.optimization");
        assertThat(marker()).doesNotExist();
    }

    @Test
    @DisplayName("warns, and does not stop, when KSML is not sure that the step of a store with local state moved")
    void warnsForLocalStateOfStoreThatMayHaveMoved() throws Exception {
        final var keyValue = createKeyValueStore("0_1", "last_order");
        final var moved = new StoreUpgrade.MovedStore("last_order", "myapp_remember", "myapp_group-repartition", StoreUpgrade.MovedStore.Move.BEHIND, false);

        final var log = stderrOf(() -> prepareWithMovedStore(moved, List.of("app-last_order-changelog"), false));

        assertThat(log).contains("WARN").contains("KSML may have moved a store.").contains("Store 'last_order' has local state in task 0_1");
        assertThat(keyValue).exists();
        assertThat(marker()).exists();
    }

    @Test
    @DisplayName("stops when a store that optimization moved has local state in a task of its old sub-topology, and names the ways out, but not 'topology.optimization': without the merge, the steps after convertKey and the like move the other way")
    void stopsForLocalStateOfMovedStore() throws IOException {
        final var keyValue = createKeyValueStore("0_1", "last_order");

        assertThatThrownBy(() -> prepareWithMovedStore(List.of("app-last_order-changelog"), false))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("Store 'last_order' has local state in task 0_1, from before its step moved.")
                .hasMessageContaining("its step 'myapp_remember' now runs behind the repartition topic 'myapp_group-repartition'")
                .hasMessageContaining("To start the store empty, delete " + keyValue + " and the topic 'app-last_order-changelog'.")
                .hasMessageContaining("reprocess the input with the Kafka Streams application reset tool")
                .hasMessageContaining("If you are sure that the step did not move, delete the task directories " + applicationDirectory().resolve("0_1") + " but not the topic")
                .hasMessageNotContaining("topology.optimization");
        assertThat(keyValue).exists();
        assertThat(marker()).doesNotExist();
    }

    @Test
    @DisplayName("stops when a store that optimization moved has RocksDB files without data in its old sub-topology: KSML 1.3 left its data in the changelog only")
    void stopsForUnflushedStateOfMovedStore() throws IOException {
        createEmptyRocksDb(applicationDirectory().resolve("0_2").resolve("rocksdb").resolve("last_order"));

        assertThatThrownBy(() -> prepareWithMovedStore(List.of("app-last_order-changelog"), false))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("Store 'last_order' has local state in task 0_2, from before its step moved.");
    }

    @Test
    @DisplayName("allowUnusedKsml1State does not skip the check of a store that optimization moved: the store is used, in another place")
    void allowUnusedDoesNotSkipMovedStore() throws IOException {
        createKeyValueStore("0_1", "last_order");

        assertThatThrownBy(() -> prepareWithMovedStore(List.of(), true))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("Store 'last_order' has local state in task 0_1, from before its step moved.");
    }

    @Test
    @DisplayName("starts when a store that optimization moved has only a changelog topic, as on a new instance: 2.0 writes it under the same name")
    void startsForChangelogOfMovedStore() {
        prepareWithMovedStore(List.of("app-last_order-changelog"), false);

        assertThat(marker()).exists();
    }

    @Test
    @DisplayName("stops when a store that optimization moved has local state in a task with the sub-topology number of its step now: the numbers are counted over the whole topology, so KSML 1.x can have used the same one")
    void stopsForStateOfMovedStoreInItsSubtopology() throws IOException {
        createKeyValueStore("1_0", "last_order");

        assertThatThrownBy(() -> prepareWithMovedStore(List.of("app-last_order-changelog"), false))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("Store 'last_order' has local state in task 1_0, from before its step moved.");
        assertThat(marker()).doesNotExist();
    }

    @Test
    @DisplayName("checks a store that optimization moved once per state directory: a later change of topology.optimization is not checked, as in Kafka Streams")
    void checksMovedStoreOnce() throws IOException {
        prepareWithMovedStore(List.of(), false);
        assertThat(marker()).exists();

        // State that an earlier start wrote in sub-topology 0, as with topology.optimization: none before
        final var keyValue = createKeyValueStore("0_1", "last_order");
        assertThatCode(() -> prepareWithMovedStore(List.of("app-last_order-changelog"), false)).doesNotThrowAnyException();
        assertThat(keyValue).exists();
    }
}
