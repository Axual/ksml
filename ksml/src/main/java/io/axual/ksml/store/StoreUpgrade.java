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

import io.axual.ksml.definition.StateStoreDefinition;
import io.axual.ksml.definition.WindowStateStoreDefinition;
import io.axual.ksml.exception.ExecutionException;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Checks the local state that KSML 1.x left, once per application state directory, before Kafka Streams starts.
 * Stops when state would be lost, and clears 1.x window store state that has a changelog.
 * See "Declared stores use the Kafka Streams defaults" in the migration guide.
 */
@Slf4j
public final class StoreUpgrade {
    /** Marks an application state directory as checked. */
    public static final String MARKER_FILE = ".ksml-store-format";
    private static final String CHECKPOINT_FILE = ".checkpoint";
    private static final String POSITION_FILE_SUFFIX = ".position";
    private static final String SST_FILE_SUFFIX = ".sst";
    private static final String BLOB_FILE_SUFFIX = ".blob";
    private static final String STORE_PROBLEM = "- Store '";
    private static final String TO_START_EMPTY = " to start it empty.";
    // Kafka Streams keeps key-value and versioned stores in this subdirectory of the task, other stores in the task
    private static final String KEY_VALUE_STORE_DIRECTORY = "rocksdb";
    // Kafka Streams names task directories <subtopology>_<partition>
    private static final Pattern TASK_DIRECTORY = Pattern.compile("\\d+_\\d+");
    // Kafka Streams names a store it generates <processor type>-STATE-STORE-<10 digits>, for example
    // KSTREAM-AGGREGATE-STATE-STORE-0000000001, and gives it a changelog
    private static final Pattern GENERATED_STORE_NAME = Pattern.compile("(KSTREAM|KTABLE)-[A-Z-]+-STATE-STORE-\\d{10}");
    // KSML 1.x named a foreign-key join without a name: after its step, with a suffix for the same step in another
    // pipeline, and Kafka Streams named its subscription store after it: myapp_step2_001-subscription-store
    private static final Pattern KSML1_SUBSCRIPTION_STORE_NAME = Pattern.compile(".+_(step\\d+(?:_\\d{3,})?)-subscription-store");

    private StoreUpgrade() {
    }

    /**
     * The shared store of a stream-stream left or outer join. Kafka Streams creates it, names it after
     * {@code thisStore}, and makes it a RocksDB store when {@code thisStore} is persistent.
     *
     * @param name       the name that Kafka Streams gives the store
     * @param thisStore  the declared {@code thisStore} of the join
     * @param otherStore the declared {@code otherStore} of the join
     */
    public record SharedJoinStore(String name, StateStoreDefinition thisStore, StateStoreDefinition otherStore) {
        boolean persistent() {
            return thisStore.persistent();
        }

        // As BaseOperation.streamJoinedOf decides it
        boolean logging() {
            return thisStore.logging() || otherStore.logging();
        }

        // KSML 1.x logged the shared store only when thisStore set logging: true
        boolean loggedInKsml1() {
            return Boolean.TRUE.equals(thisStore.declaredLogging());
        }
    }

    /**
     * Checks the KSML 1.x local state of the stores in every task directory, unless the application state directory
     * is marked already. Throws when state would be lost, and changes nothing then. Otherwise it deletes the 1.x
     * state of timestamped window stores for Python that have a changelog, and marks the directory. Without
     * persistent stores to check it only marks the directory, and only when it has tasks or the topology has stores
     * that may not be in-memory, such as generated stores.
     *
     * @param applicationDirectory the state directory of the application: {@code <state.dir>/<application.id>}
     * @param stores               the stores to check, see {@code TopologyGenerator.upgradeCheckedStores()}
     * @param pythonStores         the stores among them that are built for Python functions
     * @param sharedJoinStores     the shared stores of stream-stream left and outer joins
     * @param topologyStores       the names of all stores of the topology, see {@code TopologyGenerator.storeNames()}:
     *                             state of a store that Kafka Streams named in 1.x, or of the subscription store of a
     *                             foreign-key join without a name:, that is not among them is lost
     * @param wipesTasks           whether Kafka Streams deletes a whole task when a logged store in it has local
     *                             state but no changelog offset: with exactly-once processing, without transactional
     *                             state stores
     * @param dslStoresInMemory    whether the stores that Kafka Streams chooses the type of are in-memory, as
     *                             {@code dsl.store.suppliers.class} or {@code default.dsl.store} can ask for: the
     *                             generated stores of steps without {@code store}, and the stores that Kafka Streams
     *                             makes itself
     */
    public static void prepare(Path applicationDirectory,
                               Collection<? extends StateStoreDefinition> stores,
                               Collection<? extends StateStoreDefinition> pythonStores,
                               Collection<SharedJoinStore> sharedJoinStores,
                               Collection<String> topologyStores,
                               boolean wipesTasks,
                               boolean dslStoresInMemory) {
        final var marker = applicationDirectory.resolve(MARKER_FILE);
        if (Files.exists(marker)) return;
        final List<Path> tasks;
        final Map<String, List<Path>> unusedStores;
        try {
            tasks = taskDirectories(applicationDirectory);
            unusedStores = unusedKsml1Stores(tasks, topologyStores);
        } catch (IOException e) {
            throw new ExecutionException("Could not check the KSML 1.x store state in " + applicationDirectory, e);
        }
        // No 1.x state can exist. Mark the directory, so that the check doesn't later take 2.0 state for 1.x state.
        // The checked stores leave out the stores that Kafka Streams chooses the type of, such as generated stores.
        // Unless dsl.store.suppliers.class makes them in-memory, they are persistent and can get state after a first
        // start without tasks. With only in-memory stores leave the state directory alone, as Kafka Streams does
        if (unusedStores.isEmpty()
                && stores.stream().noneMatch(StateStoreDefinition::persistent)
                && sharedJoinStores.stream().noneMatch(SharedJoinStore::persistent)) {
            final var inMemoryStores = Stream.concat(stores.stream().map(StateStoreDefinition::name), sharedJoinStores.stream().map(SharedJoinStore::name))
                    .collect(Collectors.toSet());
            if (!tasks.isEmpty() || (!dslStoresInMemory && !inMemoryStores.containsAll(topologyStores))) writeMarker(applicationDirectory, marker);
            return;
        }

        final var unreadableStores = pythonStores.stream()
                .filter(WindowStateStoreDefinition.class::isInstance)
                .filter(store -> store.persistent() && Boolean.TRUE.equals(store.declaredTimestamped()))
                .toList();
        final var unreadableNames = unreadableStores.stream().map(StateStoreDefinition::name).collect(Collectors.toSet());
        final var unloggedStores = stores.stream()
                .filter(store -> store.persistent() && store.declaredLogging() == null)
                // A store pinned to the name that Kafka Streams generated for it in 1.x had a changelog then
                .filter(store -> !GENERATED_STORE_NAME.matcher(store.name()).matches())
                .filter(store -> !unreadableNames.contains(store.name()))
                .toList();
        // Declared without a name: KSML 1.x named them after the step, so their 1.x state is under that name
        final var renamedStores = stores.stream().filter(store -> store.ksml1Name() != null).toList();
        final var unloggedSharedJoinStores = sharedJoinStores.stream()
                .filter(store -> store.persistent() && store.logging() && !store.loggedInKsml1())
                .toList();

        try {
            final var restorable = restorableTasks(unreadableStores, tasks);
            final var problems = new ArrayList<String>();
            problems.addAll(unreadableProblems(unreadableStores, tasks));
            problems.addAll(renamedProblems(renamedStores, tasks));
            unusedStores.forEach((store, storeTasks) -> problems.add(unusedProblem(store, storeTasks)));
            final WipeWarning wipeWarning = wipesTasks
                    ? (store, storeTasks) -> wipeWarning(store, storeTasks, stores, sharedJoinStores)
                    : (store, storeTasks) -> "";
            problems.addAll(unloggedProblems(unloggedStores, tasks, wipeWarning));
            problems.addAll(unloggedSharedJoinProblems(unloggedSharedJoinStores, tasks, wipeWarning));
            if (wipesTasks) problems.addAll(wipedTaskProblems(restorable, stores, sharedJoinStores));
            if (!problems.isEmpty()) {
                throw new ExecutionException("KSML 1.x left local state in " + applicationDirectory
                        + " that this version would lose. Nothing was changed. Fix these stores and start again, see the guide 'Upgrading to 2.0.0':\n"
                        + String.join("\n", problems));
            }

            for (final var entry : restorable.entrySet()) {
                deleteWindowState(entry.getKey(), entry.getValue());
            }
        } catch (IOException e) {
            throw new ExecutionException("Could not check the KSML 1.x store state in " + applicationDirectory, e);
        }
        writeMarker(applicationDirectory, marker);
    }

    private static void writeMarker(Path applicationDirectory, Path marker) {
        try {
            Files.createDirectories(applicationDirectory);
            Files.writeString(marker, "KSML 1.x store state checked.\n");
        } catch (IOException e) {
            throw new ExecutionException("Could not check the KSML 1.x store state in " + applicationDirectory, e);
        }
    }

    private static List<Path> taskDirectories(Path applicationDirectory) throws IOException {
        if (!Files.isDirectory(applicationDirectory)) return List.of();
        try (var paths = Files.list(applicationDirectory)) {
            return paths.filter(StoreUpgrade::isTaskDirectory).sorted().toList();
        }
    }

    /**
     * The stores with local state in the tasks that KSML 1.x named after the topology and that the topology no longer
     * has, with their tasks: the stores that Kafka Streams named (KSTREAM-AGGREGATE-STATE-STORE-0000000003), which
     * KSML 1.x let it name for operations without a store, also of steps with a name:, and the subscription stores
     * of foreign-key joins without a name:. KSML now names them after the pipeline or the step.
     */
    private static Map<String, List<Path>> unusedKsml1Stores(List<Path> tasks, Collection<String> topologyStores) throws IOException {
        final var result = new TreeMap<String, List<Path>>();
        for (final var task : tasks) {
            for (final var directory : List.of(task, task.resolve(KEY_VALUE_STORE_DIRECTORY))) {
                if (!Files.isDirectory(directory)) continue;
                try (var paths = Files.list(directory)) {
                    paths.map(path -> path.getFileName().toString())
                            .filter(name -> isKsml1Name(name) && !topologyStores.contains(name))
                            .filter(name -> hasLocalState(task, name))
                            .forEach(name -> result.computeIfAbsent(name, _ -> new ArrayList<>()).add(task));
                }
            }
        }
        result.replaceAll((_, storeTasks) -> storeTasks.stream().distinct().toList());
        return result;
    }

    private static boolean isKsml1Name(String store) {
        return GENERATED_STORE_NAME.matcher(store).matches() || KSML1_SUBSCRIPTION_STORE_NAME.matcher(store).matches();
    }

    private static boolean isTaskDirectory(Path path) {
        return Files.isDirectory(path) && TASK_DIRECTORY.matcher(path.getFileName().toString()).matches();
    }

    // Any files of the store, which the delete before the restore clears
    private static boolean hasWindowState(Path task, String store) {
        return Files.exists(task.resolve(store)) || Files.exists(task.resolve(store + POSITION_FILE_SUFFIX));
    }

    // Data that would be lost. RocksDB creates its other files when it opens a store, also an empty one
    private static boolean hasLocalState(Path task, String store) {
        return hasDataFiles(task.resolve(store)) || hasDataFiles(task.resolve(KEY_VALUE_STORE_DIRECTORY).resolve(store));
    }

    // Kafka Streams turns off the RocksDB write-ahead log, so saved data is always in .sst files, or in .blob files
    // when a rocksdb.config.setter turns on BlobDB
    private static boolean hasDataFiles(Path directory) {
        if (!Files.isDirectory(directory)) return false;
        try (var files = Files.walk(directory)) {
            return files.map(file -> file.getFileName().toString())
                    .anyMatch(name -> name.endsWith(SST_FILE_SUFFIX) || name.endsWith(BLOB_FILE_SUFFIX));
        } catch (IOException | UncheckedIOException _) {
            // If unsure, treat it as state and stop. Files.walk reports an unreadable sub-folder, such as a segment of a
            // window store, as an UncheckedIOException
            return true;
        }
    }

    /** The tasks with 1.x state of unreadable window stores that have a changelog, with those stores. */
    private static Map<Path, List<StateStoreDefinition>> restorableTasks(List<? extends StateStoreDefinition> unreadableStores, List<Path> tasks) {
        final var restorable = new LinkedHashMap<Path, List<StateStoreDefinition>>();
        for (final var store : unreadableStores) {
            if (!Boolean.TRUE.equals(store.declaredLogging())) continue;
            tasks.stream()
                    .filter(task -> hasWindowState(task, store.name()))
                    .forEach(task -> restorable.computeIfAbsent(task, _ -> new ArrayList<>()).add(store));
        }
        return restorable;
    }

    private static List<String> unreadableProblems(List<? extends StateStoreDefinition> unreadableStores, List<Path> tasks) {
        final var problems = new ArrayList<String>();
        for (final var store : unreadableStores) {
            if (Boolean.TRUE.equals(store.declaredLogging())) continue;
            final var storeTasks = tasks.stream().filter(task -> hasLocalState(task, store.name())).toList();
            if (!storeTasks.isEmpty()) problems.add(unreadableProblem(store, storeTasks));
        }
        return problems;
    }

    private static List<String> renamedProblems(List<? extends StateStoreDefinition> renamedStores, List<Path> tasks) {
        final var problems = new ArrayList<String>();
        for (final var store : renamedStores) {
            final var storeTasks = tasks.stream().filter(task -> hasLocalState(task, store.ksml1Name())).toList();
            if (!storeTasks.isEmpty()) problems.add(renamedProblem(store, storeTasks));
        }
        return problems;
    }

    private static List<String> unloggedProblems(List<? extends StateStoreDefinition> unloggedStores, List<Path> tasks, WipeWarning wipeWarning) {
        final var problems = new ArrayList<String>();
        for (final var store : unloggedStores) {
            final var storeTasks = tasks.stream().filter(task -> hasLocalState(task, store.name())).toList();
            if (!storeTasks.isEmpty()) problems.add(unloggedProblem(store, storeTasks) + wipeWarning.of(store.name(), storeTasks));
        }
        return problems;
    }

    private static List<String> unloggedSharedJoinProblems(List<SharedJoinStore> sharedJoinStores, List<Path> tasks, WipeWarning wipeWarning) {
        final var problems = new ArrayList<String>();
        for (final var store : sharedJoinStores) {
            final var storeTasks = tasks.stream().filter(task -> hasLocalState(task, store.name())).toList();
            if (!storeTasks.isEmpty()) problems.add(unloggedSharedJoinProblem(store, storeTasks) + wipeWarning.of(store.name(), storeTasks));
        }
        return problems;
    }

    /** What exactly-once processing deletes when the user chooses a new changelog for a store with local state. */
    @FunctionalInterface
    private interface WipeWarning {
        String of(String store, List<Path> tasks);
    }

    private static List<String> wipedTaskProblems(Map<Path, List<StateStoreDefinition>> restorable,
                                                  Collection<? extends StateStoreDefinition> stores,
                                                  Collection<SharedJoinStore> sharedJoinStores) {
        final var problems = new ArrayList<String>();
        for (final var entry : restorable.entrySet()) {
            final var task = entry.getKey();
            final var keptStores = keptStores(List.of(task), stores, sharedJoinStores);
            if (!keptStores.isEmpty()) problems.add(wipedTaskProblem(task, entry.getValue(), keptStores));
        }
        return problems;
    }

    /** The stores with 'logging: false' that have local state in the tasks, which a wipe of the tasks loses. */
    private static List<String> keptStores(List<Path> tasks,
                                           Collection<? extends StateStoreDefinition> stores,
                                           Collection<SharedJoinStore> sharedJoinStores) {
        return Stream.concat(
                        stores.stream()
                                .filter(store -> store.persistent() && !store.logging())
                                .map(StateStoreDefinition::name),
                        sharedJoinStores.stream()
                                .filter(store -> store.persistent() && !store.logging())
                                .map(SharedJoinStore::name))
                .filter(name -> tasks.stream().anyMatch(task -> hasLocalState(task, name)))
                .distinct()
                .toList();
    }

    // Kafka Streams has no changelog offset for the store until it writes to its new changelog in a task, and with
    // exactly-once it wipes a task where a logged store has local state but no offset
    private static String wipeWarning(String store, List<Path> tasks,
                                      Collection<? extends StateStoreDefinition> stores,
                                      Collection<SharedJoinStore> sharedJoinStores) {
        final var keptStores = keptStores(tasks, stores, sharedJoinStores);
        return " With exactly-once processing, 'logging: true' makes Kafka Streams delete all state of task " + taskNames(tasks)
                + (keptStores.isEmpty() ? "" : ", also of " + quoted(keptStores) + " with 'logging: false'")
                + ", until '" + store + "' has written to its new changelog there."
                + " Run with 'processing.guarantee: at_least_once' until then.";
    }

    private static String unloggedProblem(StateStoreDefinition store, List<Path> tasks) {
        return STORE_PROBLEM + store.name() + "'" + hasLocalStateIn(tasks)
                + " and leaves out 'logging'. In KSML 1.x it had no changelog, now it gets a new, empty one."
                + " Set 'logging: false' to keep the KSML 1.x behavior, or 'logging: true' to accept a changelog without the old data.";
    }

    private static String renamedProblem(StateStoreDefinition store, List<Path> tasks) {
        final var ksml1Name = store.ksml1Name();
        final var paths = storePaths(ksml1Name, tasks);
        return STORE_PROBLEM + store.name() + "' is declared without a name. KSML 1.x named it '" + ksml1Name + "', which"
                + hasLocalStateIn(tasks) + ". KSML now names it after the pipeline, so it would start empty."
                + " Set 'name: " + ksml1Name + "' on the store to keep the data, or delete " + paths + TO_START_EMPTY;
    }

    private static String unusedProblem(String store, List<Path> tasks) {
        final var subscriptionStore = KSML1_SUBSCRIPTION_STORE_NAME.matcher(store);
        if (subscriptionStore.matches()) {
            final var ksml1Name = subscriptionStore.group(1);
            return STORE_PROBLEM + store + "'" + hasLocalStateIn(tasks) + ", but no step uses it."
                    + " KSML 1.x gave this name to the subscription store of the foreign-key join at " + ksml1Name + " without a 'name:'."
                    + " KSML now names it after the pipeline, so it would start empty, and updates of the other table would miss the records that joined before."
                    + " Set 'name: " + ksml1Name + "' on the join to keep the data, or delete " + storePaths(store, tasks) + TO_START_EMPTY;
        }
        return STORE_PROBLEM + store + "'" + hasLocalStateIn(tasks) + ", but no step uses it."
                + " Kafka Streams gave this name in KSML 1.x to the store of a step without 'store', also when the step has a 'name:'."
                + " KSML now names the store after the pipeline or the step, so it would start empty."
                + " Find the step of the store in the topology log of KSML 1.x and set 'store: { name: " + store + ", type: ... }' on it"
                + " to keep the data, or delete " + storePaths(store, tasks) + TO_START_EMPTY;
    }

    // The files of the store in the tasks, for the user to delete
    private static String storePaths(String store, List<Path> tasks) {
        return tasks.stream()
                .flatMap(task -> Stream.of(task.resolve(store), task.resolve(store + POSITION_FILE_SUFFIX), task.resolve(KEY_VALUE_STORE_DIRECTORY).resolve(store)))
                .filter(Files::exists)
                .map(Path::toString)
                .collect(Collectors.joining(", "));
    }

    private static String unreadableProblem(StateStoreDefinition store, List<Path> tasks) {
        final var paths = tasks.stream()
                .flatMap(task -> Stream.of(task.resolve(store.name()), task.resolve(store.name() + POSITION_FILE_SUFFIX)))
                .map(Path::toString)
                .collect(Collectors.joining(", "));
        return "- Window store '" + store.name() + "'" + hasLocalStateIn(tasks)
                + " that KSML 1.x wrote in a format this version can't read, and no changelog to restore it from."
                + " Delete " + paths + " (the data is lost), give the store a new name, or set 'logging: true' on KSML 1.x first.";
    }

    private static String unloggedSharedJoinProblem(SharedJoinStore store, List<Path> tasks) {
        final var thisStore = store.thisStore().name();
        final var otherStore = store.otherStore().name();
        return "- The shared store '" + store.name() + "' of the join of '" + thisStore + "' and '" + otherStore
                + "'" + hasLocalStateIn(tasks)
                + ". In KSML 1.x it had no changelog, now it gets a new, empty one."
                + " Set 'logging: false' on both '" + thisStore + "' and '" + otherStore + "' to keep the KSML 1.x behavior,"
                + " or 'logging: true' on '" + thisStore + "' to accept a changelog without the old data.";
    }

    private static String wipedTaskProblem(Path task, List<? extends StateStoreDefinition> deletedStores, List<String> keptStores) {
        return "- Task " + task.getFileName() + ": KSML clears window store "
                + quoted(deletedStores.stream().map(StateStoreDefinition::name).toList())
                + ", and with exactly-once processing Kafka Streams then deletes the whole task, also the state of "
                + quoted(keptStores) + " with 'logging: false'."
                + " Start once with 'processing.guarantee: at_least_once', then switch back.";
    }

    private static String quoted(List<String> names) {
        return names.stream().map(name -> "'" + name + "'").collect(Collectors.joining(", "));
    }

    private static String hasLocalStateIn(List<Path> tasks) {
        return " has local state in task " + taskNames(tasks);
    }

    private static String taskNames(List<Path> tasks) {
        return tasks.stream().map(task -> task.getFileName().toString()).collect(Collectors.joining(", "));
    }

    private static void deleteWindowState(Path task, List<StateStoreDefinition> stores) throws IOException {
        // Kafka Streams would load the offsets of the deleted stores from the checkpoint and skip their restore.
        // Deleted first, so a crash halfway leaves the stores, which the next start finds and deletes again.
        Files.deleteIfExists(task.resolve(CHECKPOINT_FILE));
        for (final var store : stores) {
            deleteRecursively(task.resolve(store.name()));
            Files.deleteIfExists(task.resolve(store.name() + POSITION_FILE_SUFFIX));
            log.info("Deleted the KSML 1.x local state of window store '{}' in task '{}': Kafka Streams restores it from the changelog",
                    store.name(), task.getFileName());
        }
    }

    private static void deleteRecursively(Path path) throws IOException {
        if (!Files.exists(path)) return;
        try (var paths = Files.walk(path)) {
            for (final var file : paths.sorted(Comparator.reverseOrder()).toList()) {
                Files.delete(file);
            }
        } catch (UncheckedIOException e) {
            // An unreadable sub-folder
            throw e.getCause();
        }
    }
}
