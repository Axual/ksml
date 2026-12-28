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

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import java.util.regex.Pattern;

/**
 * C2 of the migration checks: a topic at risk has records after the committed offset of the group. 2.0 never reads
 * these records as 1.x would have, so they would be lost. A topic is at risk when no step of the 2.0 topology reads
 * it (an unused topic), or when it is a repartition topic with steps that moved behind it.
 * <p>
 * The lag from the Admin client counts transaction markers and aborted records too, so C2 reads from the committed
 * offset with {@code read_committed} and stops only for a real record.
 */
@Slf4j
final class LagCheck implements AutoCloseable {
    // The suffixes of repartition and subscription topics, which a group reads; changelog topics are not read by the group
    private static final List<String> READ_TOPIC_SUFFIXES = List.of("-repartition", "-subscription-registration-topic", "-subscription-response-topic");

    /** Why a topic is at risk. */
    enum Kind {
        /** No step of the topology reads the topic. */
        UNUSED,
        /** A repartition topic with steps that moved behind it. */
        MOVED
    }

    private final StartupAdmin admin;
    private final Supplier<Consumer<byte[], byte[]>> consumerFactory;
    private final String group;
    private final UnaryOperator<String> fullName;
    private final Duration transactionTimeout;
    private Consumer<byte[], byte[]> consumer;

    /**
     * @param admin              the admin client with the deadline of the startup checks
     * @param consumerFactory    creates the consumer that reads the topics, with {@code read_committed}
     * @param group              the consumer group of the application
     * @param fullName           gives the name of a topic in the cluster, for the messages
     * @param transactionTimeout the {@code transaction.timeout.ms} of the producers of the application, for the message
     *                           on a transaction that is still open
     */
    LagCheck(StartupAdmin admin, Supplier<Consumer<byte[], byte[]>> consumerFactory, String group, UnaryOperator<String> fullName,
             Duration transactionTimeout) {
        this.admin = admin;
        this.consumerFactory = consumerFactory;
        this.group = group;
        this.fullName = fullName;
        this.transactionTimeout = transactionTimeout;
    }

    /**
     * The repartition and subscription topics in the cluster that belong to the definitions of the application and
     * that no step of the topology reads: they start with {@code <app id>-<namespace>_}, or are a repartition topic that
     * Kafka Streams named in KSML 1.x ({@code <app id>-KSTREAM-REPARTITION-<number>-repartition}).
     *
     * @param applicationId  the application id
     * @param namespaces     the namespaces of the definitions
     * @param internalTopics every internal topic of the topology, with the application id
     * @param listed         the topics in the cluster
     */
    static List<String> unusedTopics(String applicationId, Collection<String> namespaces, Collection<String> internalTopics, Collection<String> listed) {
        final var prefixes = namespaces.stream().map(namespace -> applicationId + "-" + namespace + "_").toList();
        final var kafkaStreamsName = Pattern.compile(Pattern.quote(applicationId + "-") + "KSTREAM-REPARTITION-\\d+-repartition");
        final var used = Set.copyOf(internalTopics);
        return listed.stream()
                .filter(topic -> READ_TOPIC_SUFFIXES.stream().anyMatch(topic::endsWith))
                .filter(topic -> prefixes.stream().anyMatch(topic::startsWith) || kafkaStreamsName.matcher(topic).matches())
                .filter(topic -> !used.contains(topic))
                .sorted()
                .toList();
    }

    /**
     * Checks the topics for records after the committed offsets.
     *
     * @param topics    the topics at risk
     * @param kind      why they are at risk
     * @param committed the committed offsets of the group, of all its topics
     * @return a problem line for each topic with records after the committed offset, or that it could not read to the
     * end
     */
    List<String> check(Collection<String> topics, Kind kind, Map<TopicPartition, Long> committed) {
        final var problems = new ArrayList<String>();
        for (final var topic : topics) {
            check(topic, kind, committed).ifPresent(problems::add);
        }
        return problems;
    }

    private Optional<String> check(String topic, Kind kind, Map<TopicPartition, Long> committed) {
        try {
            final var partitions = admin.partitions(topic);
            if (partitions.isEmpty()) return Optional.empty();
            final var ends = admin.latest(partitions);
            // Without any offset of the group, records in an unused topic can't be told apart from records that 1.x read
            final var noOffsetsAtAll = committed.isEmpty();
            final var ranges = new ArrayList<TopicReader.Range>();
            final var lag = new TreeMap<Integer, Long>();
            final var withoutOffset = new ArrayList<Integer>();
            // Kafka can have removed records before the committed offset (retention), so a read starts at the first offset at the earliest
            final var beginnings = admin.earliest(partitions);
            final var removed = new TreeMap<Integer, Long>();
            for (final var partition : partitions) {
                final long end = ends.getOrDefault(partition, 0L);
                final var offset = committed.get(partition);
                if (offset != null) {
                    final long first = beginnings.getOrDefault(partition, 0L);
                    if (offset < first) removed.put(partition.partition(), Math.min(first, end) - offset);
                    final long from = Math.max(offset, first);
                    if (from < end) {
                        ranges.add(new TopicReader.Range(partition, from, end));
                        lag.put(partition.partition(), end - from);
                    }
                } else if (noOffsetsAtAll && kind == Kind.UNUSED) {
                    final long from = beginnings.getOrDefault(partition, 0L);
                    if (from < end) ranges.add(new TopicReader.Range(partition, from, end));
                } else {
                    withoutOffset.add(partition.partition());
                }
            }
            if (!removed.isEmpty()) {
                log.warn("Kafka removed records of the topic {} after the committed offsets of the consumer group {}, so KSML 1.x never read them"
                        + " (offsets per partition: {}). They are lost already; KSML checks only the records that are left.", fullName.apply(topic), group, removed);
            }
            if (!withoutOffset.isEmpty()) {
                log.warn("The consumer group {} has no committed offset for {} {} of the topic {}, so KSML can't check whether KSML 1.x left records"
                                + " there that this version doesn't read. If KSML 1.x read the topic, check its lag by hand.", group,
                        withoutOffset.size() == 1 ? "partition" : "partitions", withoutOffset, fullName.apply(topic));
            }
            if (ranges.isEmpty()) return Optional.empty();
            if (TopicReader.read(consumer(), ranges, admin.deadline(), TopicReader.NO_PROGRESS_LIMIT, consumerRecord -> true) == null) {
                return Optional.empty();
            }
            return Optional.of(noOffsetsAtAll && kind == Kind.UNUSED ? noOffsetsProblem(topic) : lagProblem(topic, kind, lag));
        } catch (TopicReader.ReadFailure e) {
            return Optional.of(readProblem(topic, kind, e));
        } catch (KafkaException e) {
            return Optional.of(readProblem(topic, kind, new TopicReader.ReadFailure(topic, e.getMessage(), false, e)));
        }
    }

    private String lagProblem(String topic, Kind kind, Map<Integer, Long> lag) {
        final var total = lag.values().stream().mapToLong(Long::longValue).sum();
        final var where = (lag.size() == 1 ? "partition " : "partitions ") + String.join(", ", lag.keySet().stream().map(String::valueOf).toList());
        final var drain = "start KSML 1.x again, stop the producers, wait until the lag is 0, stop KSML 1.x, then start this version.";
        return switch (kind) {
            case MOVED -> "- Repartition topic '" + fullName.apply(topic) + "' has a lag of " + total + " that KSML 1.x did not read (" + where + "),"
                    + " and steps that read it moved in this version. Start KSML 1.x again, stop the producers, wait until the lag is 0, stop KSML 1.x,"
                    + " then start this version.";
            case UNUSED -> "- " + topicKind(topic) + " '" + fullName.apply(topic) + "' has a lag of " + total + " (" + where + "), and no step reads it"
                    + " anymore. If KSML 1.x left these records, " + drain + " If you renamed a step or pipeline in 2.x, the records are lost anyway:"
                    + " delete the topic.";
        };
    }

    private String noOffsetsProblem(String topic) {
        return "- " + topicKind(topic) + " '" + fullName.apply(topic) + "' has records, and no step reads it anymore. The consumer group '" + group
                + "' has no committed offsets at all, so KSML can't tell whether KSML 1.x read them: Kafka removes the offsets of a group after"
                + " 7 days without members. Start KSML 1.x once, so that it commits its offsets again, wait until the lag is 0, stop KSML 1.x, then"
                + " start this version, or reset the application. If you renamed a step or pipeline in 2.x, the records are lost anyway: delete"
                + " the topic.";
    }

    private String readProblem(String topic, Kind kind, TopicReader.ReadFailure failure) {
        final var name = fullName.apply(topic);
        if (failure.openTransaction()) {
            return "- " + topicKind(topic) + " '" + name + "' has a transaction of KSML 1.x that is still open, so KSML can't check its lag. Wait"
                    + " transaction.timeout.ms (" + transactionTimeout.toMillis() + " ms) and start again: Kafka then aborts the transaction.";
        }
        final var reason = failure.reason();
        return "- KSML could not read the " + topicKind(topic).toLowerCase() + " '" + name + "' to the end to check its lag: " + reason + "."
                + " For a very large topic, raise startupProbe.failureThreshold and start again. "
                + (kind == Kind.UNUSED
                ? "No step reads this topic anymore: when you are sure that KSML 1.x left no records in it, delete the topic."
                : "When you are sure that KSML 1.x left no records in it, write the marker by hand, see the note below.");
    }

    private static String topicKind(String topic) {
        return topic.endsWith("-repartition") ? "Repartition topic" : "Subscription topic";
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
            log.debug("Could not close the consumer of the lag check: {}", e.getMessage());
        }
    }
}
