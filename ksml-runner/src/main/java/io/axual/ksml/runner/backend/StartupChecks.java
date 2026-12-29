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

import io.axual.ksml.TopologyGenerator;
import io.axual.ksml.generator.MigrationPlacement;
import io.axual.ksml.exception.ExecutionException;
import io.axual.ksml.runner.KsmlInfo;
import io.axual.ksml.store.StoreUpgrade;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.streams.StreamsConfig;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import java.util.regex.Pattern;

/**
 * Runs the startup checks before Kafka Streams starts, in this order (see the design of AXPD-13074):
 * <ol>
 *     <li>All checks that can stop the start. Their problems go into one message, see {@link StartupProblems}.</li>
 *     <li>The Protobuf descriptor check, which runs only when step 1 found no problem, and writes its descriptors
 *     only when its own compare passed.</li>
 *     <li>The steps that change state, so a stop in step 1 or 2 changes nothing.</li>
 * </ol>
 * The topics are listed once, before the checks, and every check uses that list. All checks share one deadline.
 */
@Slf4j
final class StartupChecks {
    /**
     * The Kafka clients and the deadline of the startup checks. Tests replace them.
     *
     * @param adminFactory    creates the admin client
     * @param consumerFactory creates the byte array consumer that reads topics without a consumer group
     * @param producerFactory creates the byte array producer
     * @param deadline        gives the deadline that all startup checks share
     */
    record Setup(Function<StreamsConfig, Admin> adminFactory,
                 Function<StreamsConfig, Consumer<byte[], byte[]>> consumerFactory,
                 Function<StreamsConfig, Producer<byte[], byte[]>> producerFactory,
                 Supplier<StartupDeadline> deadline) {
        /**
         * The clients of the client supplier of Kafka Streams, and the deadline after the start of the JVM.
         *
         * @param limit the time from the start of the JVM to the end of the startup checks
         */
        static Setup kafka(Duration limit) {
            return new Setup(KafkaStreamsRunner::createAdmin, KafkaStreamsRunner::createConsumer, KafkaStreamsRunner::createProducer,
                    () -> StartupDeadline.fromJvmStart(limit));
        }
    }

    private final StreamsConfig streamsConfig;
    private final String applicationId;
    private final TopologyGenerator topology;
    private final boolean allowUnusedKsml1State;
    private final Setup setup;
    private final UnaryOperator<String> resolveTopic;

    /**
     * @param streamsConfig         the validated Kafka Streams configuration
     * @param applicationId         the application id
     * @param topology              the generator of the topology, after it created the topology
     * @param allowUnusedKsml1State whether to start without the KSML 1.x state that no store of the topology uses
     * @param setup                 the Kafka clients and the deadline
     * @param resolveTopic          gives the name of a topic in the cluster, as the topic pattern makes it, for messages
     */
    StartupChecks(StreamsConfig streamsConfig, String applicationId, TopologyGenerator topology, boolean allowUnusedKsml1State, Setup setup,
                  UnaryOperator<String> resolveTopic) {
        this.streamsConfig = streamsConfig;
        this.applicationId = applicationId;
        this.topology = topology;
        this.allowUnusedKsml1State = allowUnusedKsml1State;
        this.setup = setup;
        this.resolveTopic = resolveTopic;
    }

    // The default of session.timeout.ms in the consumer
    static final Duration DEFAULT_SESSION_TIMEOUT = Duration.ofSeconds(45);
    // The default of transaction.timeout.ms in the producer
    static final Duration DEFAULT_TRANSACTION_TIMEOUT = Duration.ofMinutes(1);
    // The time of the shared deadline that the wait for the old members of this instance leaves for the lag read and the
    // checks after it
    static final Duration LAG_CHECK_RESERVE = Duration.ofSeconds(20);
    static final String MIGRATED_DURING_CHECKS = "Another instance migrated the application during the checks. Start again.";

    /** The name of the state topic inside KSML, without the prefix of the topic pattern. */
    static String stateTopicName(String applicationId) {
        return applicationId + KafkaStateTopic.TOPIC_SUFFIX;
    }

    /** Runs the checks, and throws when the start must stop. Changes state only when every check passed. */
    void run() {
        final var deadline = setup.deadline().get();
        final var topics = KafkaStreamsRunner.listTopics(streamsConfig, setup.adminFactory(), deadline);
        try (final var admin = new StartupAdmin(() -> setup.adminFactory().apply(streamsConfig), deadline);
             final var stateTopic = new KafkaStateTopic(admin, () -> setup.consumerFactory().apply(streamsConfig),
                     () -> setup.producerFactory().apply(streamsConfig), KafkaStreamsRunner.descriptorTopicSettings(streamsConfig),
                     stateTopicName(applicationId), resolveTopic.apply(stateTopicName(applicationId)))) {
            run(topics, admin, stateTopic);
        }
    }

    private void run(Collection<String> topics, StartupAdmin admin, KafkaStateTopic stateTopic) {
        final var deadline = admin.deadline();
        // Before the checks, so that a team that writes the marker by hand finds the topic with the right settings
        stateTopic.prepare(topics.contains(stateTopic.topic()));
        var migrated = readMarker(stateTopic);
        // Whether to write the marker in step 3: when no instance wrote it, also when 2.0 ran before and the marker was lost
        var writeMarker = !migrated;
        if (migrated) log.info("The topic {} has the marker of the migration to KSML 2.0, so the checks of KSML 1.x state in Kafka are skipped", stateTopic.fullName());
        final var offsets = new CommittedOffsets(admin, applicationId);
        if (!migrated) migrated = ranOn2(offsets, stateTopic.fullName());

        // Step 1: the checks that can stop the start, C3 first
        final var problems = new StartupProblems();
        // Whether a check on Kafka state found a problem: C1, C2 on the topics that 2.0 reads, and C3
        var kafkaStateProblem = false;
        if (!migrated) {
            final GroupCheck.Result group;
            try {
                group = new GroupCheck(admin).check(applicationId, sessionTimeout(), () -> readMarker(stateTopic));
            } catch (KafkaException e) {
                throw new ExecutionException("KSML could not describe the consumer group '" + applicationId + "' to check that KSML 1.x stopped: "
                        + e.getMessage() + ". KSML needs the right Describe on the group; the next start tries again.", e);
            }
            switch (group.outcome()) {
                case EMPTY -> log.info("The consumer group {} has no members, so KSML 1.x doesn't run", applicationId);
                case MIGRATED -> {
                    migrated = true;
                    writeMarker = false;
                    log.info("Another instance wrote the marker of the migration to KSML 2.0 while the consumer group {} had members, so the checks of"
                            + " KSML 1.x state in Kafka are skipped", applicationId);
                }
                case MEMBERS -> {
                    kafkaStateProblem = true;
                    problems.add(groupProblem(applicationId, group.waited()));
                }
            }
        }
        final var groupHasMembers = kafkaStateProblem;
        final var placement = topology.migrationPlacement();
        final var movedStores = distinctStores(placement.movedStores());
        final var movedTopics = migrated ? List.<String>of() : placement.movedTopics().stream().sorted().toList();
        if (!migrated && !placement.unplaced().isEmpty()) warnUnplaced(placement);

        // C1: the local files of moved stores until the local marker exists, also while 1.x runs
        problems.addAll(MovedStoreCheck.checkLocalFiles(movedStores, applicationDirectory(), resolveTopic));
        // C1: the changelogs of moved stores, only when 1.x stopped: their advice to delete a changelog would break 1.x
        if (!migrated && !groupHasMembers && !movedStores.isEmpty()) {
            try (final var storeCheck = new MovedStoreCheck(admin, () -> setup.consumerFactory().apply(streamsConfig), applicationId, resolveTopic,
                    transactionTimeout())) {
                final var changelogProblems = storeCheck.checkChangelogs(movedStores, topics);
                if (!changelogProblems.isEmpty()) kafkaStateProblem = true;
                problems.addAll(changelogProblems);
            }
        }

        // C2 on the topics that no step reads, on every start: the marker doesn't cover them. And on the repartition
        // topics with moved steps, until the marker exists
        final var unusedTopics = LagCheck.unusedTopics(applicationId, topology.upgradeTopologyNames().namespaces(),
                topology.upgradeTopologyNames().internalTopics(), topics);
        if (migrated && !unusedTopics.isEmpty() && otherInstancesRun(admin)) {
            // A rolling upgrade of a migrated application: the pods of the older 2.x version can still read and write a topic
            // that this version doesn't read, so its lag is normal. The first 2.0 start already checked the records of 1.x
            log.warn("Other instances are in the consumer group {}, so KSML doesn't check the lag of the topics {}, which this version"
                            + " doesn't read. Records left there are lost. Before you delete these topics, check that their lag is 0.",
                    applicationId, unusedTopics.stream().map(resolveTopic).toList());
        } else if (groupHasMembers) {
            // 1.x still runs, so the lag still changes: name the topics to drain before 1.x stops, without reading them
            final var atRisk = new TreeSet<String>(unusedTopics);
            atRisk.addAll(movedTopics);
            if (!atRisk.isEmpty()) problems.add(drainProblem(atRisk.stream().map(resolveTopic).toList()));
        } else if (!unusedTopics.isEmpty() || !movedTopics.isEmpty()) {
            try (final var lagCheck = new LagCheck(admin, () -> setup.consumerFactory().apply(streamsConfig), applicationId, resolveTopic, transactionTimeout())) {
                problems.addAll(lagCheck.check(unusedTopics, LagCheck.Kind.UNUSED, offsets.get()));
                final var movedProblems = lagCheck.check(movedTopics, LagCheck.Kind.MOVED, offsets.get());
                if (!movedProblems.isEmpty()) kafkaStateProblem = true;
                problems.addAll(movedProblems);
            }
        }

        final var storeCheck = KafkaStreamsRunner.checkKsml1StoreState(streamsConfig, applicationId, topology.upgradeCheckedStores(),
                topology.userStateStores(), topology.sharedJoinStores(), topology.upgradeTopologyNames(), allowUnusedKsml1State, topics);
        problems.addAll(storeCheck.problems());
        // The lines of the local store check name the task, not the state directory, which the header named before
        if (!storeCheck.problems().isEmpty()) problems.addNote("The local state of this instance is in " + applicationDirectory() + ".");
        ProtobufKsml1StateCheck.check(topology.protobufInternalTopics(), () -> setup.consumerFactory().apply(streamsConfig), deadline)
                .ifPresent(problems::addReset);
        if (kafkaStateProblem) {
            // Another instance can have migrated the application during the checks: then the problems are 2.0 state
            if (readMarker(stateTopic)) throw new ExecutionException(MIGRATED_DURING_CHECKS);
            problems.addNote(markerByHand(stateTopic.fullName()));
        }
        problems.throwIfAny();

        // Step 2: the descriptor check of the Protobuf state
        final var applicationDirectory = applicationDirectory();
        ProtobufDescriptorTopicCheck.check(applicationId, topology.protobufState(), () -> KafkaStreamsRunner.createDescriptorTopic(streamsConfig, deadline),
                store -> StoreUpgrade.hasLocalData(applicationDirectory, store));

        // Step 3: the steps that change state. The marker comes last, so a failure before it leaves the checks on
        StoreUpgrade.apply(storeCheck.plan());
        if (writeMarker) writeMarker(stateTopic);
    }

    // Whether other instances of the application run. A stopped instance stays a member until session.timeout.ms. With
    // static membership (group.instance.id, as the KSML Helm chart sets) the old members of this pod have its id, so they
    // don't count. Without it, more members than the threads of this instance mean other instances; else KSML waits for
    // the old members to leave, and keeps time for the lag read. When KSML can't describe the group, it checks the lag
    private boolean otherInstancesRun(StartupAdmin admin) {
        try {
            final var groupCheck = new GroupCheck(admin, GroupCheck.INTERVAL, GroupCheck.EXTRA_WAIT, LAG_CHECK_RESERVE, GroupCheck.SLEEP);
            final var ownId = ownInstanceId();
            if (ownId != null) {
                // Kafka Streams adds "-<thread>" to the id of each main consumer
                return groupCheck.members(applicationId, Pattern.compile(Pattern.quote(ownId) + "(-\\d+)?").asMatchPredicate()) > 0;
            }
            final var members = groupCheck.members(applicationId);
            if (members == 0) return false;
            if (members > streamsConfig.getInt(StreamsConfig.NUM_STREAM_THREADS_CONFIG)) return true;
            return groupCheck.check(applicationId, sessionTimeout(), () -> false).outcome() != GroupCheck.Outcome.EMPTY;
        } catch (KafkaException e) {
            log.warn("KSML could not describe the consumer group {}, so it checks the lag of the topics that this version doesn't read: {}",
                    applicationId, e.getMessage());
            return false;
        }
    }

    /**
     * Committed offsets of the group on a topic that only KSML 2.0 names mean that 2.0 already ran, and that the
     * marker was lost. Then the checks would take 2.0 state for 1.x state, so they are skipped and the marker is
     * written again.
     */
    private boolean ranOn2(CommittedOffsets offsets, String fullStateTopic) {
        final var generated = topology.generatedTopics();
        if (generated.isEmpty()) return false;
        final var topics = offsets.get().keySet().stream().map(TopicPartition::topic).filter(generated::contains).distinct().sorted().toList();
        if (topics.isEmpty()) return false;
        log.warn("The topic {} has no marker of the migration to KSML 2.0, but the consumer group {} has committed offsets on {}, which only KSML 2.0"
                        + " names. So KSML 2.0 already ran: KSML skips the checks of KSML 1.x state in Kafka and writes the marker again.",
                fullStateTopic, applicationId, topics.stream().map(resolveTopic).toList());
        return true;
    }

    // A store can belong to more than one processor of a moved step
    private static List<MigrationPlacement.MovedStore> distinctStores(List<MigrationPlacement.MovedStore> stores) {
        final var result = new LinkedHashMap<String, MigrationPlacement.MovedStore>();
        stores.forEach(store -> result.putIfAbsent(store.store(), store));
        return List.copyOf(result.values());
    }

    // A merge between the key change and the step that repartitions makes the rule of Kafka Streams complex
    private void warnUnplaced(MigrationPlacement placement) {
        final var steps = placement.unplaced().stream().map(step -> "pipeline '" + step.pipeline() + "' step '" + step.stepName() + "'").distinct().toList();
        final var state = placement.unplacedState().stream().map(resolveTopic).toList();
        log.warn("KSML can't tell whether these steps run on the same side of a repartition topic as in KSML 1.x, because of a merge between the key change"
                        + " and the step that repartitions: {}. So the checks don't cover their stores and topics {}. Before the first start of this version,"
                        + " make sure that KSML 1.x left no records after the committed offset in these topics, and no state in these stores, see the guide"
                        + " 'Upgrading to 2.0.0'.", steps, state);
    }

    /** The line of C2 when C3 stops: the topics at risk to drain before 1.x stops. */
    static String drainProblem(Collection<String> fullTopicNames) {
        return "- Before you stop KSML 1.x, stop the producers and wait until these topics have no lag: "
                + String.join(", ", fullTopicNames.stream().map(topic -> "'" + topic + "'").toList()) + ".";
    }

    /** The {@code transaction.timeout.ms} of the producers of Kafka Streams. */
    Duration transactionTimeout() {
        final var value = streamsConfig.getProducerConfigs(applicationId + "-ksml-check").get(ProducerConfig.TRANSACTION_TIMEOUT_CONFIG);
        return millis(value, DEFAULT_TRANSACTION_TIMEOUT);
    }

    /** The committed offsets of the group, read once when a check needs them. */
    private static final class CommittedOffsets {
        private final StartupAdmin admin;
        private final String group;
        private Map<TopicPartition, Long> offsets;

        CommittedOffsets(StartupAdmin admin, String group) {
            this.admin = admin;
            this.group = group;
        }

        Map<TopicPartition, Long> get() {
            if (offsets == null) {
                try {
                    offsets = admin.committed(group);
                } catch (KafkaException e) {
                    throw new ExecutionException("KSML could not read the committed offsets of the consumer group '" + group + "': " + e.getMessage()
                            + ". KSML needs the right Read on the group; the next start tries again.", e);
                }
            }
            return offsets;
        }
    }

    private static boolean readMarker(KafkaStateTopic stateTopic) {
        return StateRecords.of(stateTopic.read(), stateTopic.fullName()).migrated();
    }

    /** The problem line of C3. */
    static String groupProblem(String group, Duration waited) {
        return "- The consumer group '" + group + "' still has members after " + Math.max(0, Math.round(waited.toMillis() / 1000.0)) + " seconds,"
                + " so KSML 1.x still runs. Stop all KSML 1.x instances and wait until the group is empty. With the KSML Helm chart, scale the"
                + " StatefulSet to 0 replicas, wait until the group is empty, then run 'helm upgrade'.";
    }

    /** The way out when KSML takes 2.0 state for 1.x state, because the state topic was lost. */
    static String markerByHand(String fullStateTopic) {
        return "If this application already ran on KSML 2.0, did not run KSML 1.x since, and only lost its state topic '" + fullStateTopic + "',"
                + " this is not 1.x state: don't delete anything. Write the marker '" + StateRecords.MARKER_KEY + "' to '" + fullStateTopic
                + "' by hand, " + StartupProblems.GUIDE + ", and start again. The marker doesn't cover topics that no step reads: delete those if"
                + " you don't need their records.";
    }

    /** The {@code session.timeout.ms} of the main consumer of Kafka Streams. */
    // The group.instance.id of this instance, without the "-0" that Kafka Streams adds for thread 0, or null without one
    private String ownInstanceId() {
        final var value = streamsConfig.getMainConsumerConfigs(applicationId, applicationId + "-ksml-check", 0).get(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG);
        return value instanceof String id && id.endsWith("-0") ? id.substring(0, id.length() - 2) : null;
    }

    Duration sessionTimeout() {
        final var value = streamsConfig.getMainConsumerConfigs(applicationId, applicationId + "-ksml-check", 0).get(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG);
        return millis(value, DEFAULT_SESSION_TIMEOUT);
    }

    // A config value in milliseconds, as a number or a text, or the fallback when it is not set
    private static Duration millis(Object value, Duration fallback) {
        if (value instanceof Number number) return Duration.ofMillis(number.longValue());
        if (value instanceof String text && !text.isBlank()) return Duration.ofMillis(Long.parseLong(text.trim()));
        return fallback;
    }

    private static void writeMarker(KafkaStateTopic stateTopic) {
        stateTopic.write(StateRecords.MARKER_KEY, StateRecords.markerValue(KsmlInfo.APP_VERSION, Instant.now()));
        log.info("Wrote the marker '{}' to the topic {}: later starts skip the checks of KSML 1.x state in Kafka", StateRecords.MARKER_KEY, stateTopic.fullName());
    }

    private Path applicationDirectory() {
        return Path.of(streamsConfig.getString(StreamsConfig.STATE_DIR_CONFIG), applicationId);
    }
}
