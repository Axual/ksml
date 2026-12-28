package io.axual.ksml.runner.backend;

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

import io.axual.ksml.client.admin.ResolvingListTopicsResult;
import io.axual.ksml.client.resolving.ResolvingClientConfig;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.CreateTopicsResult;
import org.apache.kafka.clients.admin.DescribeConfigsResult;
import org.apache.kafka.clients.admin.DescribeConsumerGroupsResult;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsResult;
import org.apache.kafka.clients.admin.ListOffsetsOptions;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.ListTopicsResult;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.admin.TopicListing;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.internals.AutoOffsetResetStrategy;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.GroupState;
import org.apache.kafka.common.GroupType;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.internals.KafkaFutureImpl;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.streams.StreamsConfig;

import java.time.Duration;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Admin clients for the startup checks of the runner, which list the topics of the cluster. */
final class TestAdmins {
    private TestAdmins() {
    }

    // The clients of the startup checks with the given admin clients, a consumer and a producer that need no broker,
    // and a deadline that leaves the checks enough time
    static StartupChecks.Setup setup(Function<StreamsConfig, Admin> admins) {
        return setup(admins, producer());
    }

    // As above, with the producer that writes the records of the state topic
    static StartupChecks.Setup setup(Function<StreamsConfig, Admin> admins, MockProducer<byte[], byte[]> producer) {
        return new StartupChecks.Setup(admins,
                _ -> new MockConsumer<>(AutoOffsetResetStrategy.NONE.name()),
                _ -> producer,
                () -> StartupDeadline.in(Duration.ofSeconds(30)));
    }

    static MockProducer<byte[], byte[]> producer() {
        return new MockProducer<>(true, null, new ByteArraySerializer(), new ByteArraySerializer());
    }

    /**
     * Answers the admin calls of the startup checks other than the topic listing, as a cluster where the state topic
     * can be created and the topics are empty: a created topic with cleanup.policy=compact, no topic to describe, no
     * records, and an empty consumer group without offsets.
     */
    static void answerStartupChecks(Admin admin) {
        final var create = mock(CreateTopicsResult.class);
        when(create.all()).thenReturn(KafkaFuture.completedFuture(null));
        when(admin.createTopics(anyCollection())).thenReturn(create);
        when(admin.describeConfigs(anyCollection())).thenAnswer(invocation -> {
            final Collection<ConfigResource> resources = invocation.getArgument(0);
            final var configs = new HashMap<ConfigResource, Config>();
            resources.forEach(resource -> configs.put(resource, new Config(List.of(new ConfigEntry(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_COMPACT)))));
            final var result = mock(DescribeConfigsResult.class);
            when(result.all()).thenReturn(KafkaFuture.completedFuture(configs));
            return result;
        });
        when(admin.describeTopics(anyCollection())).thenAnswer(_ -> {
            final var result = mock(DescribeTopicsResult.class);
            final var unknown = new KafkaFutureImpl<Map<String, TopicDescription>>();
            unknown.completeExceptionally(new UnknownTopicOrPartitionException("This server does not host this topic-partition."));
            when(result.allTopicNames()).thenReturn(unknown);
            return result;
        });
        when(admin.listOffsets(anyMap(), any(ListOffsetsOptions.class))).thenAnswer(invocation -> {
            final Map<TopicPartition, OffsetSpec> request = invocation.getArgument(0);
            final var offsets = new HashMap<TopicPartition, KafkaFuture<ListOffsetsResult.ListOffsetsResultInfo>>();
            request.keySet().forEach(partition -> offsets.put(partition, KafkaFuture.completedFuture(new ListOffsetsResult.ListOffsetsResultInfo(0, -1, Optional.empty()))));
            return new ListOffsetsResult(offsets);
        });
        when(admin.describeConsumerGroups(anyCollection())).thenAnswer(invocation -> {
            final Collection<String> groups = invocation.getArgument(0);
            final var descriptions = new HashMap<String, KafkaFuture<ConsumerGroupDescription>>();
            groups.forEach(group -> descriptions.put(group, KafkaFuture.completedFuture(new ConsumerGroupDescription(group, false, List.of(), "",
                    GroupType.CLASSIC, GroupState.EMPTY, Node.noNode(), Set.of(), Optional.empty(), Optional.empty()))));
            return new DescribeConsumerGroupsResult(descriptions);
        });
        when(admin.listConsumerGroupOffsets(anyString())).thenAnswer(_ -> {
            final var result = mock(ListConsumerGroupOffsetsResult.class);
            when(result.partitionsToOffsetAndMetadata()).thenReturn(KafkaFuture.completedFuture(Map.of()));
            return result;
        });
    }

    // An admin client of a cluster with the given topics
    static Function<StreamsConfig, Admin> withTopics(Collection<String> topics) {
        return _ -> {
            final var admin = mock(Admin.class);
            final var result = mock(ListTopicsResult.class);
            when(result.names()).thenReturn(KafkaFuture.completedFuture(Set.copyOf(topics)));
            when(admin.listTopics()).thenReturn(result);
            answerStartupChecks(admin);
            return admin;
        };
    }

    // An admin client of a cluster with the given topics, which removes the prefix of the topic pattern from them as
    // the ResolvingAdmin of the client supplier does. KafkaStreamsRunnerTest checks that createAdmin makes that one.
    static Function<StreamsConfig, Admin> withPatternTopics(Collection<String> topics) {
        return config -> {
            final var resolver = new ResolvingClientConfig(config.getAdminConfigs("test")).topicResolver();
            final var listings = topics.stream()
                    .collect(Collectors.toMap(topic -> topic, topic -> new TopicListing(topic, Uuid.randomUuid(), false)));
            final var admin = mock(Admin.class);
            final var result = new ResolvingListTopicsResult(KafkaFuture.completedFuture(listings), resolver);
            when(admin.listTopics()).thenReturn(result);
            answerStartupChecks(admin);
            return admin;
        };
    }

    // An admin client of a cluster without topics
    static Function<StreamsConfig, Admin> withoutTopics() {
        return withTopics(Set.of());
    }
}
