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
import org.apache.kafka.streams.StreamsConfig;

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
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Checks the state that KSML 1.x left, local and in changelog topics, once per application state directory, before
 * Kafka Streams starts. Stops when state would be lost, and clears 1.x window store state that has a changelog.
 * On every start it also warns about the internal topics of the application that no step uses.
 * See "Declared stores use the Kafka Streams defaults" in the migration guide.
 */
@Slf4j
public final class StoreUpgrade {
    /** Marks an application state directory as checked. */
    public static final String MARKER_FILE = ".ksml-store-format";
    /** The runner setting that starts without the KSML 1.x state that no store uses. */
    public static final String ALLOW_UNUSED_KSML1_STATE = "allowUnusedKsml1State";
    /** The topology optimization without the merge of repartition topics, the only optimization that moves steps. */
    public static final String OPTIMIZATION_WITHOUT_MERGE = StreamsConfig.REUSE_KTABLE_SOURCE_TOPICS + "," + StreamsConfig.SINGLE_STORE_SELF_JOIN;
    private static final String CHECKPOINT_FILE = ".checkpoint";
    private static final String POSITION_FILE_SUFFIX = ".position";
    private static final String SST_FILE_SUFFIX = ".sst";
    private static final String BLOB_FILE_SUFFIX = ".blob";
    private static final String STORE_PROBLEM = "- Store '";
    private static final String TO_START_EMPTY = " to start it empty.";
    private static final String CHANGELOG_SUFFIX = "-changelog";
    private static final List<String> INTERNAL_TOPIC_SUFFIXES = List.of(CHANGELOG_SUFFIX, "-repartition", "-subscription-registration-topic", "-subscription-response-topic");
    // Kafka Streams keeps key-value and versioned stores in this subdirectory of the task, other stores in the task
    private static final String KEY_VALUE_STORE_DIRECTORY = "rocksdb";
    // Kafka Streams names task directories <subtopology>_<partition>
    private static final Pattern TASK_DIRECTORY = Pattern.compile("\\d+_\\d+");
    // Kafka Streams names a store it generates <processor type>-STATE-STORE-<10 digits>, for example
    // KSTREAM-AGGREGATE-STATE-STORE-0000000001, and gives it a changelog
    private static final Pattern GENERATED_STORE_NAME = Pattern.compile("(KSTREAM|KTABLE)-[A-Z-]+-STATE-STORE-\\d{10}");
    // KSML 1.x named a foreign-key join without a name: after its step, with a suffix for the same step in another
    // pipeline, and Kafka Streams named its subscription store after it: myapp_step2_001-subscription-store
    private static final String KSML1_SUBSCRIPTION_STORE_NAME = "(step\\d+(?:_\\d{3,})?)-subscription-store";
    // KSML 1.x named a suppress without a name: after its position, and Kafka Streams named its buffer store after it:
    // myapp_pipelines_windowed_via_step4_suppress-store
    private static final String KSML1_SUPPRESS_STORE_NAME = "(pipelines_.+_via_step\\d+_suppress)-store";
    // Matches no name, for a topology without namespaces
    private static final Pattern NO_NAME = Pattern.compile("[^\\s\\S](.)");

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
     * The names of the topology that the check compares with the state that KSML 1.x left.
     *
     * @param stores         the names of all stores of the topology, see {@code TopologyGenerator.storeNames()}: state
     *                       of a store that Kafka Streams or KSML 1.x named, that is not among them, is lost
     * @param internalTopics every internal topic that Kafka Streams may create for the topology, with the application
     *                       id, without the prefix of the topic pattern: a topic of the application that is not among
     *                       them belongs to no step
     * @param namespaces     the namespaces of the definitions, which start the names that KSML 1.x gave
     */
    public record TopologyNames(Collection<String> stores, Collection<String> internalTopics, Collection<String> namespaces) {
    }

    /**
     * A store of a Python function whose step topology optimization put on another side of a repartition topic than in
     * KSML 1.x, so its 1.x state is partitioned by another key than the records that reach it now.
     *
     * @param store            the name of the store
     * @param step             the processor of the step that uses it
     * @param repartitionTopic the repartition topic, without the application id
     * @param move             where the step runs now
     * @param sure             whether KSML is sure of the move. It is not for a pipeline with a merge, or with steps
     *                         that more than one repartition topic reads. Such a store only gets a warning
     */
    public record MovedStore(String store, String step, String repartitionTopic, Move move, boolean sure) {
        /** Where the step of a moved store runs now. */
        public enum Move {
            /** Behind the repartition topic, before it in KSML 1.x */
            BEHIND,
            /** Before the repartition topic, behind it in KSML 1.x */
            BEFORE,
            /** Behind the repartition topic after a later key change, behind the topic after an earlier one in KSML 1.x */
            LATER_KEY
        }
    }

    /**
     * How the runner starts, as it resolves it from its configuration.
     *
     * @param wipesTasks            whether Kafka Streams deletes a whole task when a logged store in it has local
     *                              state but no changelog offset: with exactly-once processing, without transactional
     *                              state stores
     * @param dslStoresInMemory     whether the stores that Kafka Streams chooses the type of are in-memory, as
     *                              {@code dsl.store.suppliers.class} or {@code default.dsl.store} can ask for: the
     *                              generated stores of steps without {@code store}, and the stores that Kafka Streams
     *                              makes itself
     * @param allowUnusedKsml1State whether the start goes on when KSML 1.x left state, local or in a changelog topic,
     *                              under a store name that no store of the topology uses. That state is then lost
     * @param topics                lists the topics of the cluster, without the prefix of the topic pattern; throws
     *                              when it can't list. Not called for a topology without stores and internal topics
     */
    public record Settings(boolean wipesTasks, boolean dslStoresInMemory, boolean allowUnusedKsml1State, Supplier<Collection<String>> topics) {
    }

    /**
     * Checks the KSML 1.x state of the stores, unless the application state directory is marked already: the local
     * state in every task directory, and the changelog topics of stores that KSML 1.x named and the topology no
     * longer has. Throws when state would be lost, and changes nothing then. Otherwise it deletes the 1.x state of
     * timestamped window stores for Python that have a changelog, and marks the directory. Without persistent stores
     * to check it only marks the directory, and only when it has tasks or the topology has stores that may not be
     * in-memory, such as generated stores.
     * <p>
     * On every start that it doesn't stop, also when the directory is marked, it logs a warning for the internal
     * topics of the application that no step uses, such as the repartition topics of KSML 1.x, or the changelog
     * topic of a pipeline that was renamed.
     *
     * @param applicationDirectory the state directory of the application: {@code <state.dir>/<application.id>}
     * @param stores               the stores to check, see {@code TopologyGenerator.upgradeCheckedStores()}
     * @param pythonStores         the stores among them that are built for Python functions
     * @param sharedJoinStores     the shared stores of stream-stream left and outer joins
     * @param movedStores          the stores that optimization moved across a repartition topic, see
     *                             {@code TopologyGenerator.movedStores()}. Their local 1.x state, in any task, stops the
     *                             start, also with {@code allowUnusedKsml1State}, because it is in other partitions than
     *                             their records. A store that KSML is not sure of only gets a warning. Their changelog
     *                             topic is no evidence: 2.0 writes it under the same name
     * @param topology             the names of the topology, see {@code TopologyGenerator.upgradeTopologyNames()}
     * @param settings             how the runner starts
     */
    @SuppressWarnings("java:S107") // The lists of the topology generator, and the settings of the check
    public static void prepare(Path applicationDirectory,
                               Collection<? extends StateStoreDefinition> stores,
                               Collection<? extends StateStoreDefinition> pythonStores,
                               Collection<SharedJoinStore> sharedJoinStores,
                               Collection<MovedStore> movedStores,
                               TopologyNames topology,
                               Settings settings) {
        final var applicationId = applicationDirectory.getFileName().toString();
        final var firstStart = !Files.exists(applicationDirectory.resolve(MARKER_FILE));
        // A topology without stores loses no state. With an empty or a new state directory the changelog topics are
        // the only place that still has the 1.x state, so the first start stops when it can't list them
        final var checksChangelogs = firstStart && !settings.allowUnusedKsml1State() && !topology.stores().isEmpty();
        final var topics = checksChangelogs ? listTopics(settings) : listTopicsOrWarn(topology, settings);
        if (firstStart) check(applicationDirectory, stores, pythonStores, sharedJoinStores, movedStores, topology, settings, checksChangelogs ? topics : List.of());
        warnUnusedTopics(applicationId, topology, topics);
    }

    private static Collection<String> listTopics(Settings settings) {
        try {
            return settings.topics().get();
        } catch (RuntimeException e) {
            throw new ExecutionException("Could not list the topics to check for the changelog topics of KSML 1.x stores that no step uses."
                    + " Check that KSML can reach Kafka, or set '" + ALLOW_UNUSED_KSML1_STATE + ": true' in the 'ksml' section of the runner"
                    + " configuration to start without that state.", e);
        }
    }

    // Only for the warning: a start that can't list the topics goes on without it
    private static Collection<String> listTopicsOrWarn(TopologyNames topology, Settings settings) {
        if (topology.stores().isEmpty() && topology.internalTopics().isEmpty()) return List.of();
        try {
            return settings.topics().get();
        } catch (RuntimeException e) {
            log.warn("Could not list the topics to look for internal topics that no step uses: {}", e.getMessage());
            return List.of();
        }
    }

    /**
     * Warns about the topics of the application with the suffix of an internal topic that the topology doesn't
     * create. Kafka Streams doesn't read them, so their data is lost to the application. A changelog topic that the
     * check stops for is not among them: the start stops first.
     */
    private static void warnUnusedTopics(String applicationId, TopologyNames topology, Collection<String> topics) {
        final var prefix = applicationId + "-";
        final var internalTopics = Set.copyOf(topology.internalTopics());
        final var unused = topics.stream()
                .filter(topic -> topic.startsWith(prefix) && INTERNAL_TOPIC_SUFFIXES.stream().anyMatch(topic::endsWith))
                .filter(topic -> !internalTopics.contains(topic))
                .sorted()
                .toList();
        if (unused.isEmpty()) return;
        log.warn("No step uses the internal topics {}. KSML 1.x may have left them, or a step, pipeline or store was renamed or removed."
                        + " A store whose changelog topic is among them started empty, and records left in a repartition or subscription topic are not read."
                        + " To keep the data, set the old name on the step or store, see the guide 'Upgrading to 2.0.0'. Otherwise delete the topics once you"
                        + " no longer need them. Ignore the topics of another application whose application.id starts with '{}'.",
                unused, prefix);
    }

    private static void check(Path applicationDirectory,
                              Collection<? extends StateStoreDefinition> stores,
                              Collection<? extends StateStoreDefinition> pythonStores,
                              Collection<SharedJoinStore> sharedJoinStores,
                              Collection<MovedStore> movedStores,
                              TopologyNames topology,
                              Settings settings,
                              Collection<String> topics) {
        final var marker = applicationDirectory.resolve(MARKER_FILE);
        final var allowUnused = settings.allowUnusedKsml1State();
        final var topologyStores = topology.stores();
        final var ksml1Names = Ksml1Names.of(topology.namespaces());
        // Declared without a name: KSML 1.x named them after the step, so their 1.x state is under that name
        final List<StateStoreDefinition> renamedStores = allowUnused
                ? List.of()
                : stores.stream().filter(store -> store.ksml1Name() != null).map(StateStoreDefinition.class::cast).toList();
        final List<Path> tasks;
        final Map<String, List<Path>> unusedStores;
        try {
            tasks = taskDirectories(applicationDirectory);
            unusedStores = allowUnused ? Map.of() : unusedKsml1Stores(tasks, topologyStores, ksml1Names);
        } catch (IOException e) {
            throw new ExecutionException("Could not check the KSML 1.x store state in " + applicationDirectory, e);
        }
        final var unusedChangelogs = unusedKsml1Changelogs(applicationDirectory.getFileName().toString(), topics, topologyStores, ksml1Names, renamedStores, tasks);
        final var movedProblems = movedProblems(movedStores, applicationDirectory.getFileName().toString(), tasks);
        // No 1.x state can exist. Mark the directory, so that the check doesn't later take 2.0 state for 1.x state.
        // The checked stores leave out the stores that Kafka Streams chooses the type of, such as generated stores.
        // Unless dsl.store.suppliers.class makes them in-memory, they are persistent and can get state after a first
        // start without tasks. With only in-memory stores leave the state directory alone, as Kafka Streams does
        if (unusedStores.isEmpty() && unusedChangelogs.isEmpty() && movedProblems.isEmpty()
                && stores.stream().noneMatch(StateStoreDefinition::persistent)
                && sharedJoinStores.stream().noneMatch(SharedJoinStore::persistent)) {
            final var inMemoryStores = Stream.concat(stores.stream().map(StateStoreDefinition::name), sharedJoinStores.stream().map(SharedJoinStore::name))
                    .collect(Collectors.toSet());
            if (!tasks.isEmpty() || (!settings.dslStoresInMemory() && !inMemoryStores.containsAll(topologyStores))) writeMarker(applicationDirectory, marker);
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
        final var unloggedSharedJoinStores = sharedJoinStores.stream()
                .filter(store -> store.persistent() && store.logging() && !store.loggedInKsml1())
                .toList();

        try {
            final var restorable = restorableTasks(unreadableStores, tasks);
            final var problems = new ArrayList<String>();
            problems.addAll(unreadableProblems(unreadableStores, tasks));
            problems.addAll(renamedProblems(renamedStores, tasks));
            problems.addAll(movedProblems);
            unusedStores.forEach((store, storeTasks) -> problems.add(unusedProblem(store, storeTasks, ksml1Names)));
            unusedChangelogs.forEach((store, topic) -> problems.add(unusedChangelogProblem(store, topic, renamedStores, ksml1Names)));
            final WipeWarning wipeWarning = settings.wipesTasks()
                    ? (store, storeTasks) -> wipeWarning(store, storeTasks, stores, sharedJoinStores)
                    : (store, storeTasks) -> "";
            problems.addAll(unloggedProblems(unloggedStores, tasks, wipeWarning));
            problems.addAll(unloggedSharedJoinProblems(unloggedSharedJoinStores, tasks, wipeWarning));
            if (settings.wipesTasks()) problems.addAll(wipedTaskProblems(restorable, stores, sharedJoinStores));
            if (!problems.isEmpty()) {
                throw new ExecutionException("KSML 1.x left state that this version would lose, in " + applicationDirectory
                        + " or in changelog topics. Nothing was changed. Fix these stores and start again, see the guide 'Upgrading to 2.0.0':\n"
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
     * The store names that KSML 1.x gave after the topology, which KSML now gives after the pipeline or the step: the
     * stores that Kafka Streams named (KSTREAM-AGGREGATE-STATE-STORE-0000000003), which KSML 1.x let it name for
     * operations without a store, also of steps with a name:, and the subscription stores of foreign-key joins and
     * the buffer stores of suppress steps without a name:, which start with the namespace.
     */
    private record Ksml1Names(Pattern subscriptionStore, Pattern suppressStore) {
        static Ksml1Names of(Collection<String> namespaces) {
            if (namespaces.isEmpty()) return new Ksml1Names(NO_NAME, NO_NAME);
            final var namespace = namespaces.stream().sorted().map(Pattern::quote).collect(Collectors.joining("|", "(?:", ")_"));
            return new Ksml1Names(Pattern.compile(namespace + KSML1_SUBSCRIPTION_STORE_NAME), Pattern.compile(namespace + KSML1_SUPPRESS_STORE_NAME));
        }

        boolean matches(String store) {
            return GENERATED_STORE_NAME.matcher(store).matches()
                    || subscriptionStore.matcher(store).matches()
                    || suppressStore.matcher(store).matches();
        }
    }

    /**
     * The stores with local files in the tasks that KSML 1.x named after the topology and that the topology no longer
     * has, with their tasks, see {@link Ksml1Names}.
     */
    private static Map<String, List<Path>> unusedKsml1Stores(List<Path> tasks, Collection<String> topologyStores, Ksml1Names ksml1Names) throws IOException {
        final var result = new TreeMap<String, List<Path>>();
        for (final var task : tasks) {
            for (final var directory : List.of(task, task.resolve(KEY_VALUE_STORE_DIRECTORY))) {
                if (!Files.isDirectory(directory)) continue;
                try (var paths = Files.list(directory)) {
                    paths.map(path -> path.getFileName().toString())
                            .filter(name -> ksml1Names.matches(name) && !topologyStores.contains(name))
                            .forEach(name -> result.computeIfAbsent(name, _ -> new ArrayList<>()).add(task));
                }
            }
        }
        result.replaceAll((_, storeTasks) -> storeTasks.stream().distinct().toList());
        return result;
    }

    /**
     * The changelog topics of the stores that KSML 1.x named and that the topology no longer has, by store: the
     * stores of {@link #unusedKsml1Stores}, and the stores declared without a name. Leaves out the stores with local
     * files, which the local check names with their files.
     */
    private static Map<String, String> unusedKsml1Changelogs(String applicationId, Collection<String> topics, Collection<String> topologyStores,
                                                             Ksml1Names ksml1Names, List<StateStoreDefinition> renamedStores, List<Path> tasks) {
        final var renamedNames = renamedStores.stream().map(StateStoreDefinition::ksml1Name).collect(Collectors.toSet());
        final var prefix = applicationId + "-";
        final var result = new TreeMap<String, String>();
        for (final var topic : topics) {
            if (!topic.startsWith(prefix) || !topic.endsWith(CHANGELOG_SUFFIX)) continue;
            final var store = topic.substring(prefix.length(), topic.length() - CHANGELOG_SUFFIX.length());
            if ((ksml1Names.matches(store) || renamedNames.contains(store))
                    && !topologyStores.contains(store)
                    && tasks.stream().noneMatch(task -> hasStoreFiles(task, store))) {
                result.put(store, topic);
            }
        }
        return result;
    }

    private static boolean isTaskDirectory(Path path) {
        return Files.isDirectory(path) && TASK_DIRECTORY.matcher(path.getFileName().toString()).matches();
    }

    // Any files of the store, which the delete before the restore clears
    private static boolean hasWindowState(Path task, String store) {
        return Files.exists(task.resolve(store)) || Files.exists(task.resolve(store + POSITION_FILE_SUFFIX));
    }

    // Any files of a store that the topology doesn't use, also without data: its data can be in the changelog only
    private static boolean hasStoreFiles(Path task, String store) {
        return Files.exists(task.resolve(store)) || Files.exists(task.resolve(KEY_VALUE_STORE_DIRECTORY).resolve(store));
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
            final var storeTasks = tasks.stream().filter(task -> hasStoreFiles(task, store.ksml1Name())).toList();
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
        return renamedProblem(store, hasLocalStateIn(tasks), "delete " + storePaths(store.ksml1Name(), tasks));
    }

    private static String renamedProblem(StateStoreDefinition store, String state, String toStartEmpty) {
        final var ksml1Name = store.ksml1Name();
        return STORE_PROBLEM + store.name() + "' is declared without a name. KSML 1.x named it '" + ksml1Name + "', which"
                + state + ". KSML now names it after the pipeline, so it would start empty."
                + " Set 'name: " + ksml1Name + "' on the store to keep the data, or " + toStartEmpty + TO_START_EMPTY;
    }

    private static String unusedProblem(String store, List<Path> tasks, Ksml1Names ksml1Names) {
        return unusedProblem(store, hasLocalStateIn(tasks), "delete " + storePaths(store, tasks), ksml1Names);
    }

    private static String unusedProblem(String store, String state, String toStartEmpty, Ksml1Names ksml1Names) {
        final var suppressStore = ksml1Names.suppressStore().matcher(store);
        if (suppressStore.matches()) {
            final var ksml1Name = suppressStore.group(1);
            return STORE_PROBLEM + store + "'" + state + ", but no step uses it."
                    + " KSML 1.x gave this name to the buffer store of a suppress step without a 'name:'."
                    + " KSML now names it after the pipeline, so it would start empty, and the results it holds back would be lost."
                    + " Set 'name: " + ksml1Name + "' on the suppress step to keep the data, or " + toStartEmpty + TO_START_EMPTY;
        }
        final var subscriptionStore = ksml1Names.subscriptionStore().matcher(store);
        if (subscriptionStore.matches()) {
            final var ksml1Name = subscriptionStore.group(1);
            return STORE_PROBLEM + store + "'" + state + ", but no step uses it."
                    + " KSML 1.x gave this name to the subscription store of the foreign-key join at " + ksml1Name + " without a 'name:'."
                    + " KSML now names it after the pipeline, so it would start empty, and updates of the other table would miss the records that joined before."
                    + " Set 'name: " + ksml1Name + "' on the join to keep the data, or " + toStartEmpty + TO_START_EMPTY;
        }
        return STORE_PROBLEM + store + "'" + state + ", but no step uses it."
                + " Kafka Streams gave this name in KSML 1.x to the store of a step without 'store', also when the step has a 'name:'."
                + " KSML now names the store after the pipeline or the step, so it would start empty."
                + " Find the step of the store in the topology log of KSML 1.x and set 'store: { name: " + store + ", type: ... }' on it"
                + " to keep the data, or " + toStartEmpty + TO_START_EMPTY;
    }

    // The 1.x state is only in the changelog topic, for example with a new or an emptyDir state directory
    private static String unusedChangelogProblem(String store, String topic, List<StateStoreDefinition> renamedStores, Ksml1Names ksml1Names) {
        final var state = " has the changelog topic '" + topic + "'";
        final var toStartEmpty = "set '" + ALLOW_UNUSED_KSML1_STATE + ": true' in the 'ksml' section of the runner configuration";
        return renamedStores.stream()
                .filter(renamed -> store.equals(renamed.ksml1Name()))
                .findFirst()
                .map(renamed -> renamedProblem(renamed, state, toStartEmpty))
                .orElseGet(() -> unusedProblem(store, state, toStartEmpty, ksml1Names));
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

    /**
     * The moved stores with KSML 1.x state: files of the store, also without data, in any task. The check runs before the
     * first start of this version in the directory, so only state from before the move can be there. That includes the
     * tasks of the sub-topology the step runs in now: sub-topologies are numbered over the whole topology, so the step
     * can have the same number as in KSML 1.x. Unflushed RocksDB state of KSML 1.3 leaves the directories without data
     * files, with its data in the changelog topic, which this version restores.
     */
    private static List<String> movedProblems(Collection<MovedStore> movedStores, String applicationId, List<Path> tasks) {
        final var result = new ArrayList<String>();
        for (final var moved : movedStores) {
            final var storeTasks = tasks.stream()
                    .filter(task -> hasStoreFiles(task, moved.store()))
                    .toList();
            if (storeTasks.isEmpty()) continue;
            final var problem = movedProblem(moved, applicationId, storeTasks);
            if (moved.sure()) {
                result.add(problem);
            } else {
                log.warn("KSML may have moved a store. Check the pipeline, and handle the state as the message says when the step moved: {}", problem.substring(2));
            }
        }
        return result;
    }

    private static String movedProblem(MovedStore moved, String applicationId, List<Path> storeTasks) {
        final var changelog = applicationId + "-" + moved.store() + CHANGELOG_SUFFIX;
        final var where = switch (moved.move()) {
            case BEHIND -> "now runs behind the repartition topic '" + moved.repartitionTopic() + "', on records partitioned by the new key";
            case BEFORE -> "now runs before the repartition topic '" + moved.repartitionTopic() + "', on records partitioned by an older key";
            case LATER_KEY -> "now runs behind the repartition topic '" + moved.repartitionTopic() + "' after a later key change, on records partitioned by that key";
        };
        // Without the merge the topic is directly before the groupByKey or join, where only a step that ran before it in 1.x stays
        final var withoutOptimization = moved.move() == MovedStore.Move.BEHIND
                ? " To keep the KSML 1.x placement of the step, set 'topology.optimization: " + OPTIMIZATION_WITHOUT_MERGE + "' in the 'kafka' section of the runner configuration."
                : "";
        return STORE_PROBLEM + moved.store() + "' has local state in task " + taskNames(storeTasks) + ", from before its step moved."
                + " With topology optimization, its step '" + moved.step() + "' " + where + ", but KSML 1.x wrote this state, and its changelog topic '" + changelog + "',"
                + " on records partitioned by another key, so the step would read it from the wrong partitions."
                + " To start the store empty, delete " + storePaths(moved.store(), storeTasks) + " and the topic '" + changelog + "'."
                + " To rebuild it, reprocess the input with the Kafka Streams application reset tool."
                + withoutOptimization;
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
