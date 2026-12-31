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

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.CreateTopicsResult;
import org.apache.kafka.clients.admin.DescribeConfigsResult;
import org.apache.kafka.clients.admin.DescribeConsumerGroupsResult;
import org.apache.kafka.clients.admin.DescribeStreamsGroupsResult;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsResult;
import org.apache.kafka.clients.admin.ListOffsetsOptions;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.ListTopicsResult;
import org.apache.kafka.clients.admin.MemberAssignment;
import org.apache.kafka.clients.admin.MemberDescription;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.StreamsGroupDescription;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.internals.AutoOffsetResetStrategy;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.GroupState;
import org.apache.kafka.common.GroupType;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.internals.KafkaFutureImpl;
import org.apache.kafka.common.serialization.ByteArraySerializer;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntSupplier;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * A cluster in memory for the startup checks of the runner: topics with records, the consumer group of the
 * application with its members and committed offsets, and topic configs. It gives an admin client, a consumer and a
 * producer that work on it. Records that the producer writes are added to their topic.
 */
final class FakeKafka {
    private static final Node NODE = new Node(1, "broker", 9092);

    // The records of each partition of each topic, by offset
    private final Map<String, List<TreeMap<Long, ConsumerRecord<byte[], byte[]>>>> topics = new ConcurrentHashMap<>();
    // The offset after the last record of a partition, also after markers and aborted records
    private final Map<TopicPartition, Long> ends = new ConcurrentHashMap<>();
    // The first offset of a partition, after Kafka removed older records (retention)
    private final Map<TopicPartition, Long> starts = new ConcurrentHashMap<>();
    // The start of an open transaction, where a read_committed consumer stops
    private final Map<TopicPartition, Long> openTransactions = new ConcurrentHashMap<>();
    private final Map<String, String> policies = new ConcurrentHashMap<>();
    private final Map<TopicPartition, Long> committed = new ConcurrentHashMap<>();
    private final Set<String> createdTopics = ConcurrentHashMap.newKeySet();
    // Gives the number of members of the group at each describe, so a test can let members leave
    private IntSupplier members = () -> 0;
    private boolean streamsGroup = false;
    private boolean configsReadable = true;
    // The error of describeConsumerGroups, when the group can't be described
    private Throwable groupError = null;
    private final AtomicInteger groupDescribes = new AtomicInteger();
    // The error of describeTopics per topic, when the topic can't be described
    private final Map<String, Throwable> describeErrors = new ConcurrentHashMap<>();
    // Actions to run at the n-th describe of a topic, which each read of a topic starts with
    private final Map<String, Map<Integer, Runnable>> onDescribe = new ConcurrentHashMap<>();
    private final Map<String, AtomicInteger> topicDescribes = new ConcurrentHashMap<>();
    private final MockProducer<byte[], byte[]> producer = new MockProducer<>(true, null, new ByteArraySerializer(), new ByteArraySerializer()) {
        @Override
        public synchronized java.util.concurrent.Future<org.apache.kafka.clients.producer.RecordMetadata> send(
                org.apache.kafka.clients.producer.ProducerRecord<byte[], byte[]> producerRecord) {
            addRecord(producerRecord.topic(), 0, producerRecord.key(), producerRecord.value());
            return super.send(producerRecord);
        }
    };

    /** Adds a topic with empty partitions. */
    FakeKafka topic(String topic, int partitions) {
        final var list = new ArrayList<TreeMap<Long, ConsumerRecord<byte[], byte[]>>>();
        for (var partition = 0; partition < partitions; partition++) {
            list.add(new TreeMap<>());
            ends.putIfAbsent(new TopicPartition(topic, partition), 0L);
        }
        topics.putIfAbsent(topic, list);
        return this;
    }

    /** Adds a record at the end of the partition, and adds the topic with one partition when it is missing. */
    FakeKafka withRecord(String topic, int partition, String key, String value) {
        addRecord(topic, partition, bytes(key), bytes(value));
        return this;
    }

    private synchronized void addRecord(String topic, int partition, byte[] key, byte[] value) {
        if (!topics.containsKey(topic)) topic(topic, partition + 1);
        final var topicPartition = new TopicPartition(topic, partition);
        final long offset = ends.getOrDefault(topicPartition, 0L);
        topics.get(topic).get(partition).put(offset, new ConsumerRecord<>(topic, partition, offset, key, value));
        ends.put(topicPartition, offset + 1);
    }

    /** Adds offsets without records at the end of the partition: transaction markers or aborted records. */
    FakeKafka markers(String topic, int partition, int count) {
        final var topicPartition = new TopicPartition(topic, partition);
        ends.merge(topicPartition, (long) count, Long::sum);
        return this;
    }

    /** Removes the records before the offset, as retention does: the partition then starts at that offset. */
    FakeKafka deleteBefore(String topic, int partition, long offset) {
        final var topicPartition = new TopicPartition(topic, partition);
        topics.get(topic).get(partition).headMap(offset).clear();
        starts.put(topicPartition, offset);
        return this;
    }

    /** Opens a transaction at the end of the partition, with the given number of records that are not committed. */
    FakeKafka openTransaction(String topic, int partition, int records) {
        final var topicPartition = new TopicPartition(topic, partition);
        openTransactions.put(topicPartition, ends.getOrDefault(topicPartition, 0L));
        return markers(topic, partition, records);
    }

    FakeKafka policy(String topic, String policy) {
        policies.put(topic, policy);
        return this;
    }

    /** Makes describeConfigs fail, as with the resolving admin of Axual. */
    FakeKafka configsNotReadable() {
        configsReadable = false;
        return this;
    }

    FakeKafka committed(String topic, int partition, long offset) {
        committed.put(new TopicPartition(topic, partition), offset);
        return this;
    }

    FakeKafka members(int count) {
        return members(() -> count);
    }

    FakeKafka members(IntSupplier count) {
        members = count;
        return this;
    }

    /** Makes the group of the application a streams group (KIP-1071), which describeConsumerGroups can't describe. */
    FakeKafka streamsGroup() {
        streamsGroup = true;
        return this;
    }

    /** Runs the action at the n-th describe of the topic, counted from 1, before the answer. */
    FakeKafka onDescribe(String topic, int nth, Runnable action) {
        onDescribe.computeIfAbsent(topic, _ -> new ConcurrentHashMap<>()).put(nth, action);
        return this;
    }

    /** Makes describeTopics of the topic fail with the error. */
    FakeKafka describeError(String topic, Throwable error) {
        describeErrors.put(topic, error);
        return this;
    }

    /** Makes describeConsumerGroups fail with the error. */
    FakeKafka groupError(Throwable error) {
        groupError = error;
        return this;
    }

    int groupDescribes() {
        return groupDescribes.get();
    }

    Set<String> createdTopics() {
        return createdTopics;
    }

    boolean hasTopic(String topic) {
        return topics.containsKey(topic);
    }

    /** The records that the producer wrote. */
    MockProducer<byte[], byte[]> producer() {
        return producer;
    }

    /** The values of each key of the topic, the last one wins, without tombstones. */
    Map<String, String> values(String topic) {
        final var result = new HashMap<String, String>();
        topics.getOrDefault(topic, List.of()).forEach(partition -> partition.values().forEach(consumerRecord -> {
            final var key = new String(consumerRecord.key(), StandardCharsets.UTF_8);
            if (consumerRecord.value() == null) result.remove(key);
            else result.put(key, new String(consumerRecord.value(), StandardCharsets.UTF_8));
        }));
        return result;
    }

    /** The clients of the startup checks on this cluster, with the given deadline. */
    StartupChecks.Setup setup(Duration deadline) {
        return new StartupChecks.Setup(_ -> admin(), _ -> consumer(), _ -> producer, () -> StartupDeadline.in(deadline));
    }

    StartupChecks.Setup setup() {
        return setup(Duration.ofSeconds(30));
    }

    private static byte[] bytes(String text) {
        return text == null ? null : text.getBytes(StandardCharsets.UTF_8);
    }

    private static <T> KafkaFuture<T> failed(Throwable error) {
        final var future = new KafkaFutureImpl<T>();
        future.completeExceptionally(error);
        return future;
    }

    /** A consumer that reads the records of this cluster with read_committed. */
    MockConsumer<byte[], byte[]> consumer() {
        final var consumer = new MockConsumer<byte[], byte[]>(AutoOffsetResetStrategy.NONE.name()) {
            @Override
            public synchronized ConsumerRecords<byte[], byte[]> poll(Duration timeout) {
                // As a consumer with auto.offset.reset=none, fail on a position before the first offset
                for (final var partition : assignment()) {
                    final long start = starts.getOrDefault(partition, 0L);
                    if (position(partition) < start) {
                        throw new org.apache.kafka.clients.consumer.OffsetOutOfRangeException(Map.of(partition, position(partition)));
                    }
                }
                // MockConsumer drops what it buffered after each poll, so add the records from the position on each time
                for (final var partition : assignment()) {
                    if (paused().contains(partition)) continue;
                    final var stable = openTransactions.getOrDefault(partition, Long.MAX_VALUE);
                    final var partitions = topics.get(partition.topic());
                    if (partitions == null || partition.partition() >= partitions.size()) continue;
                    final var from = position(partition);
                    partitions.get(partition.partition()).tailMap(from).values().stream()
                            .filter(consumerRecord -> consumerRecord.offset() < stable)
                            .forEach(this::addRecord);
                }
                final var result = super.poll(timeout);
                // Past the records, the position moves over markers and aborted records, up to an open transaction
                for (final var partition : assignment()) {
                    if (paused().contains(partition)) continue;
                    final var limit = Math.min(ends.getOrDefault(partition, 0L), openTransactions.getOrDefault(partition, Long.MAX_VALUE));
                    final var partitions = topics.get(partition.topic());
                    final var lastRecord = partitions == null || partition.partition() >= partitions.size() || partitions.get(partition.partition()).isEmpty()
                            ? -1L : partitions.get(partition.partition()).lastKey();
                    if (result.isEmpty() && position(partition) > lastRecord && position(partition) < limit) seek(partition, limit);
                }
                return result;
            }

            @Override
            public synchronized Map<TopicPartition, Long> endOffsets(Collection<TopicPartition> partitions, Duration timeout) {
                final var result = new HashMap<TopicPartition, Long>();
                partitions.forEach(partition -> result.put(partition,
                        Math.min(ends.getOrDefault(partition, 0L), openTransactions.getOrDefault(partition, Long.MAX_VALUE))));
                return result;
            }
        };
        final var beginnings = new HashMap<TopicPartition, Long>();
        ends.keySet().forEach(partition -> beginnings.put(partition, starts.getOrDefault(partition, 0L)));
        consumer.updateBeginningOffsets(beginnings);
        return consumer;
    }

    /** An admin client of this cluster. */
    Admin admin() {
        final var admin = mock(Admin.class);
        when(admin.listTopics()).thenAnswer(_ -> {
            final var result = mock(ListTopicsResult.class);
            when(result.names()).thenReturn(KafkaFuture.completedFuture(Set.copyOf(topics.keySet())));
            return result;
        });
        when(admin.createTopics(anyCollection())).thenAnswer(invocation -> {
            final Collection<NewTopic> newTopics = invocation.getArgument(0);
            final var result = mock(CreateTopicsResult.class);
            KafkaFuture<Void> outcome = KafkaFuture.completedFuture(null);
            for (final var newTopic : newTopics) {
                if (topics.containsKey(newTopic.name())) {
                    outcome = failed(new TopicExistsException("Topic '" + newTopic.name() + "' already exists."));
                } else {
                    topic(newTopic.name(), newTopic.numPartitions());
                    createdTopics.add(newTopic.name());
                    policies.put(newTopic.name(), newTopic.configs().getOrDefault(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_DELETE));
                }
            }
            when(result.all()).thenReturn(outcome);
            return result;
        });
        when(admin.describeConfigs(anyCollection())).thenAnswer(invocation -> {
            if (!configsReadable) throw new UnsupportedOperationException("describeConfigs is not supported");
            final Collection<ConfigResource> resources = invocation.getArgument(0);
            final var configs = new HashMap<ConfigResource, Config>();
            resources.forEach(resource -> configs.put(resource, new Config(List.of(new ConfigEntry(TopicConfig.CLEANUP_POLICY_CONFIG,
                    policies.getOrDefault(resource.name(), TopicConfig.CLEANUP_POLICY_DELETE))))));
            final var result = mock(DescribeConfigsResult.class);
            when(result.all()).thenReturn(KafkaFuture.completedFuture(configs));
            return result;
        });
        when(admin.describeTopics(anyCollection())).thenAnswer(invocation -> {
            final Collection<String> names = invocation.getArgument(0);
            final var result = mock(DescribeTopicsResult.class);
            final var descriptions = new HashMap<String, TopicDescription>();
            KafkaFuture<Map<String, TopicDescription>> outcome = null;
            for (final var name : names) {
                final var count = topicDescribes.computeIfAbsent(name, _ -> new AtomicInteger()).incrementAndGet();
                final var action = onDescribe.getOrDefault(name, Map.of()).get(count);
                if (action != null) action.run();
                if (describeErrors.containsKey(name)) {
                    outcome = failed(describeErrors.get(name));
                    break;
                }
                final var partitions = topics.get(name);
                if (partitions == null) {
                    outcome = failed(new UnknownTopicOrPartitionException("This server does not host this topic-partition."));
                    break;
                }
                final var infos = new ArrayList<TopicPartitionInfo>();
                for (var partition = 0; partition < partitions.size(); partition++) {
                    infos.add(new TopicPartitionInfo(partition, NODE, List.of(NODE), List.of(NODE)));
                }
                descriptions.put(name, new TopicDescription(name, false, infos));
            }
            when(result.allTopicNames()).thenReturn(outcome != null ? outcome : KafkaFuture.completedFuture(descriptions));
            return result;
        });
        when(admin.listOffsets(anyMap(), any(ListOffsetsOptions.class))).thenAnswer(invocation -> {
            final Map<TopicPartition, OffsetSpec> request = invocation.getArgument(0);
            final var offsets = new HashMap<TopicPartition, KafkaFuture<ListOffsetsResult.ListOffsetsResultInfo>>();
            request.forEach((partition, spec) -> {
                final long offset = spec instanceof OffsetSpec.EarliestSpec ? starts.getOrDefault(partition, 0L) : ends.getOrDefault(partition, 0L);
                offsets.put(partition, KafkaFuture.completedFuture(new ListOffsetsResult.ListOffsetsResultInfo(offset, -1, Optional.empty())));
            });
            return new ListOffsetsResult(offsets);
        });
        when(admin.describeConsumerGroups(anyCollection())).thenAnswer(invocation -> {
            final Collection<String> groups = invocation.getArgument(0);
            final var descriptions = new HashMap<String, KafkaFuture<ConsumerGroupDescription>>();
            groupDescribes.incrementAndGet();
            final var count = members.getAsInt();
            groups.forEach(group -> descriptions.put(group, groupError != null ? failed(groupError) : streamsGroup
                    ? failed(new GroupIdNotFoundException("Group " + group + " not found."))
                    : KafkaFuture.completedFuture(new ConsumerGroupDescription(group, false, memberDescriptions(count), "",
                    GroupType.CLASSIC, count > 0 ? GroupState.STABLE : GroupState.EMPTY, NODE, Set.of(), Optional.empty(), Optional.empty()))));
            return new DescribeConsumerGroupsResult(descriptions);
        });
        when(admin.describeStreamsGroups(anyCollection())).thenAnswer(invocation -> {
            final Collection<String> groups = invocation.getArgument(0);
            final var descriptions = new HashMap<String, KafkaFuture<StreamsGroupDescription>>();
            final var count = members.getAsInt();
            groups.forEach(group -> {
                if (!streamsGroup) {
                    descriptions.put(group, failed(new GroupIdNotFoundException("Group " + group + " not found.")));
                    return;
                }
                final var description = mock(StreamsGroupDescription.class);
                final var memberList = new ArrayList<org.apache.kafka.clients.admin.StreamsGroupMemberDescription>();
                for (var i = 0; i < count; i++) memberList.add(mock(org.apache.kafka.clients.admin.StreamsGroupMemberDescription.class));
                when(description.members()).thenReturn(memberList);
                descriptions.put(group, KafkaFuture.completedFuture(description));
            });
            return new DescribeStreamsGroupsResult(descriptions);
        });
        when(admin.listConsumerGroupOffsets(anyString())).thenAnswer(_ -> {
            final var result = mock(ListConsumerGroupOffsetsResult.class);
            final var offsets = new HashMap<TopicPartition, OffsetAndMetadata>();
            committed.forEach((partition, offset) -> offsets.put(partition, new OffsetAndMetadata(offset)));
            when(result.partitionsToOffsetAndMetadata()).thenReturn(KafkaFuture.completedFuture(offsets));
            return result;
        });
        return admin;
    }

    private static List<MemberDescription> memberDescriptions(int count) {
        final var result = new ArrayList<MemberDescription>();
        for (var i = 0; i < count; i++) {
            result.add(new MemberDescription("member-" + i, Optional.of("ksml-" + i), Optional.empty(), "client-" + i, "host-" + i,
                    new MemberAssignment(Set.of()), Optional.empty(), Optional.empty(), Optional.empty()));
        }
        return result;
    }
}
