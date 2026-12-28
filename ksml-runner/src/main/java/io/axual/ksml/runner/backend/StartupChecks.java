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
import io.axual.ksml.runner.KsmlInfo;
import io.axual.ksml.store.StoreUpgrade;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.streams.StreamsConfig;

import java.nio.file.Path;
import java.time.Instant;
import java.util.Collection;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;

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
        /** The clients of the client supplier of Kafka Streams, and the deadline after the start of the JVM. */
        static Setup kafka() {
            return new Setup(KafkaStreamsRunner::createAdmin, KafkaStreamsRunner::createConsumer, KafkaStreamsRunner::createProducer,
                    StartupDeadline::fromJvmStart);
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
            run(topics, deadline, stateTopic);
        }
    }

    private void run(Collection<String> topics, StartupDeadline deadline, KafkaStateTopic stateTopic) {
        // Before the checks, so that a team that writes the marker by hand finds the topic with the right settings
        stateTopic.prepare(topics.contains(stateTopic.topic()));
        final var state = StateRecords.of(stateTopic.read(), stateTopic.fullName());
        if (state.migrated()) log.info("The topic {} has the marker of the migration to KSML 2.0, so the checks of KSML 1.x state in Kafka are skipped", stateTopic.fullName());

        // Step 1: the checks that can stop the start
        final var problems = new StartupProblems();
        final var storeCheck = KafkaStreamsRunner.checkKsml1StoreState(streamsConfig, applicationId, topology.upgradeCheckedStores(),
                topology.userStateStores(), topology.sharedJoinStores(), topology.upgradeTopologyNames(), allowUnusedKsml1State, topics);
        problems.addAll(storeCheck.problems());
        // The lines of the local store check name the task, not the state directory, which the header named before
        if (!storeCheck.problems().isEmpty()) problems.addNote("The local state of this instance is in " + applicationDirectory() + ".");
        ProtobufKsml1StateCheck.check(topology.protobufInternalTopics(), () -> setup.consumerFactory().apply(streamsConfig), deadline)
                .ifPresent(problems::addReset);
        problems.throwIfAny();

        // Step 2: the descriptor check of the Protobuf state
        final var applicationDirectory = applicationDirectory();
        ProtobufDescriptorTopicCheck.check(applicationId, topology.protobufState(), () -> KafkaStreamsRunner.createDescriptorTopic(streamsConfig, deadline),
                store -> StoreUpgrade.hasLocalData(applicationDirectory, store));

        // Step 3: the steps that change state. The marker comes last, so a failure before it leaves the checks on
        StoreUpgrade.apply(storeCheck.plan());
        if (!state.migrated()) writeMarker(stateTopic);
    }

    private static void writeMarker(KafkaStateTopic stateTopic) {
        stateTopic.write(StateRecords.MARKER_KEY, StateRecords.markerValue(KsmlInfo.APP_VERSION, Instant.now()));
        log.info("Wrote the marker '{}' to the topic {}: later starts skip the checks of KSML 1.x state in Kafka", StateRecords.MARKER_KEY, stateTopic.fullName());
    }

    private Path applicationDirectory() {
        return Path.of(streamsConfig.getString(StreamsConfig.STATE_DIR_CONFIG), applicationId);
    }
}
