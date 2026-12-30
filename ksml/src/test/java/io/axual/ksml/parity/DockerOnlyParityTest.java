package io.axual.ksml.parity;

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

import io.axual.ksml.testutil.KSMLTestExtension;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.errors.LogAndContinueExceptionHandler;
import org.apache.kafka.streams.errors.LogAndContinueProcessingExceptionHandler;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.Joined;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.Repartitioned;
import org.apache.kafka.streams.kstream.TableJoined;
import org.apache.kafka.streams.processor.StreamPartitioner;
import org.apache.kafka.streams.state.KeyValueStore;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import java.util.Optional;
import java.util.Set;

import static java.nio.charset.StandardCharsets.UTF_8;

/**
 * Parity cases that only make sense on real Kafka: restarts, several partitions, partitioners, and the error
 * handling of the KSML runner.
 */
@ExtendWith(KSMLTestExtension.class)
class DockerOnlyParityTest {
    private static final Consumed<String, String> CONSUMED = Consumed.with(Serdes.String(), Serdes.String());
    private static final Produced<String, String> PRODUCED = Produced.with(Serdes.String(), Serdes.String());
    private static final Produced<String, Long> PRODUCED_LONG = Produced.with(Serdes.String(), Serdes.Long());
    private static final Grouped<String, String> GROUPED = Grouped.with(Serdes.String(), Serdes.String());
    // Reads a JSON value as a string, and fails like the KSML JSON deserializer on a value that is not JSON
    private static final Deserializer<String> JSON_DESERIALIZER = (topic, data) -> {
        if (data == null) return null;
        final var text = new String(data, UTF_8);
        try {
            Json.obj(text);
        } catch (RuntimeException e) {
            throw new SerializationException("Value is not JSON: " + text, e);
        }
        return text;
    };
    private static final Serde<String> JSON = Serdes.serdeFrom(new StringSerializer(), JSON_DESERIALIZER);
    private static final String DEAD_LETTER_TOPIC = "dlq";
    private static final String F20 = "KSML replaces the Kafka Streams exception handlers, so the dead letter topic"
            + " of errors.dead.letter.queue.topic.name stays empty";

    private static void countReference(StreamsBuilder builder) {
        builder.stream("in", CONSUMED)
                .groupByKey(GROUPED)
                .count(Materialized.<String, Long, KeyValueStore<Bytes, byte[]>>as("count_store")
                        .withKeySerde(Serdes.String()).withValueSerde(Serdes.Long()))
                .toStream()
                .to("out", PRODUCED_LONG);
    }

    private static ParityCase countAcrossRestart(String id, String title, String ksml) {
        return ParityCase.of(id, title)
                .input("in").output("out", Format.STRING, Format.LONG)
                .dockerOnly()
                .reference(DockerOnlyParityTest::countReference)
                .ksml(ksml)
                .pipe("in", "a", "{\"n\":1}", 1000)
                .pipe("in", "b", "{\"n\":2}", 2000)
                .pipe("in", "a", "{\"n\":3}", 3000)
                .restartAfter(3)
                .pipe("in", "a", "{\"n\":4}", 4000)
                .pipe("in", "b", "{\"n\":5}", 5000);
    }

    @Test
    void c44aCountAcrossRestartWithDefaultStore() {
        countAcrossRestart("C44a", "count survives a restart: KSML store with default options", "parity/c12-count.yaml").check();
    }

    @Test
    void c44bCountAcrossRestartWithKafkaStreamsLikeStore() {
        countAcrossRestart("C44b", "count survives a restart: KSML store with persistent, logging and timestamped",
                "parity/c44b-count-store-like-kafka-streams.yaml").check();
    }

    @Test
    void c44cCountAcrossRestartWithoutStore() {
        countAcrossRestart("C44c", "count survives a restart: no KSML store definition", "parity/c44c-count-no-store.yaml").check();
    }

    @Test
    void c44dStreamTableJoinAcrossRestart() {
        ParityCase.of("C44d", "stream-table join still finds the table rows after a restart")
                .input("s_in").input("t_tab").output("out_join").output("out_left")
                .dockerOnly()
                .reference(builder -> {
                    final var customers = builder.table("t_tab", CONSUMED);
                    final var orders = builder.stream("s_in", CONSUMED);
                    final var joined = Joined.with(Serdes.String(), Serdes.String(), Serdes.String());
                    orders.join(customers, DockerOnlyParityTest::streamTableJoined, joined).to("out_join", PRODUCED);
                    orders.leftJoin(customers, DockerOnlyParityTest::streamTableJoined, joined).to("out_left", PRODUCED);
                })
                .ksml("parity/c33-stream-table-join.yaml")
                .pipe("t_tab", "k1", "{\"name\":\"Ann\"}", 1000)
                .pipe("s_in", "k1", "{\"v\":1}", 2000)
                .restartAfter(2)
                .pipe("s_in", "k1", "{\"v\":2}", 3000)
                .check();
    }

    private static String streamTableJoined(String key, String order, String customer) {
        final var result = Json.obj();
        if (key == null) result.putNull("key");
        else result.put("key", key);
        if (order == null) result.putNull("order");
        else result.set("order", Json.obj(order).get("v"));
        if (customer == null) result.putNull("customer");
        else result.put("customer", Json.text(customer, "name"));
        return Json.str(result);
    }

    private static final StreamPartitioner<String, String> BY_REGION = (topic, key, value, partitions) -> {
        final var region = Json.text(value, "region");
        return Optional.of(Set.of("eu".equals(region) ? 0 : "us".equals(region) ? 1 : 2));
    };

    @Test
    void c45ToWithPartitioner() {
        ParityCase.of("C45", "to with a partitioner on a topic with 3 partitions")
                .input("in").output("out").partitions("out", 3)
                .dockerOnly()
                .reference(builder -> builder.stream("in", CONSUMED)
                        .to("out", Produced.with(Serdes.String(), Serdes.String()).withStreamPartitioner(BY_REGION)))
                .ksml("parity/c45-to-partitioner.yaml")
                .pipe("in", "k1", "{\"region\":\"eu\"}", 1000)
                .pipe("in", "k2", "{\"region\":\"us\"}", 2000)
                .pipe("in", "k3", "{\"region\":\"apac\"}", 3000)
                .pipe("in", "k4", "{\"region\":\"eu\"}", 4000)
                .check();
    }

    @Test
    void c46RepartitionWithPartitioner() {
        ParityCase.of("C46", "repartition with numberOfPartitions and a partitioner, output on 3 partitions")
                .input("in").output("out").partitions("out", 3)
                // Each repartition partition has its own task, and the tasks run in any order
                .anyOrderInDocker()
                .dockerOnly()
                .reference(builder -> builder.stream("in", CONSUMED)
                        .repartition(Repartitioned.with(Serdes.String(), Serdes.String()).withNumberOfPartitions(3).withStreamPartitioner(BY_REGION))
                        .peek((k, v) -> System.out.println("after repartition " + k + " " + v))
                        .to("out", PRODUCED))
                .ksml("parity/c46-repartition-partitioner.yaml")
                .pipe("in", "k1", "{\"region\":\"eu\"}", 1000)
                .pipe("in", "k2", "{\"region\":\"us\"}", 2000)
                .pipe("in", "k3", "{\"region\":\"apac\"}", 3000)
                .pipe("in", "k4", "{\"region\":\"eu\"}", 4000)
                .check();
    }

    @Test
    void c47GroupByAcrossPartitions() {
        ParityCase.of("C47", "groupBy + count with 3 input and 3 output partitions (repartition between tasks)")
                .input("in").output("out", Format.STRING, Format.LONG).partitions("in", 3).partitions("out", 3).compareFinalValues()
                .dockerOnly()
                .reference(builder -> builder.stream("in", CONSUMED)
                        .groupBy((k, v) -> Json.text(v, "user"), GROUPED)
                        .count(Materialized.with(Serdes.String(), Serdes.Long()))
                        .toStream()
                        .to("out", PRODUCED_LONG))
                .ksml("parity/c13-group-by-count.yaml")
                .pipe("in", "k1", "{\"user\":\"alice\"}", 1000)
                .pipe("in", "k2", "{\"user\":\"bob\"}", 2000)
                .pipe("in", "k3", "{\"user\":\"alice\"}", 3000)
                .pipe("in", "k4", "{\"user\":\"carol\"}", 4000)
                .pipe("in", "k5", "{\"user\":\"bob\"}", 5000)
                .pipe("in", "k6", "{\"user\":\"alice\"}", 6000)
                .check();
    }

    // "o<n>" goes to partition n, "c<n>" to partition n + 1: each input topic of C36f has its own partitioning
    private static final StreamPartitioner<String, Void> ORDER_PARTITION =
            (topic, key, value, partitions) -> Optional.of(Set.of(Integer.parseInt(key.substring(1)) % partitions));
    // A leftJoin calls the otherPartitioner without a key when an order is deleted; any partition works for that
    private static final StreamPartitioner<String, Void> CUSTOMER_PARTITION =
            (topic, key, value, partitions) -> Optional.of(Set.of(key == null ? 0 : (Integer.parseInt(key.substring(1)) + 1) % partitions));

    private static String enrich(String order, String customer) {
        final var result = Json.obj();
        result.put("amount", Json.num(order, "amount"));
        if (customer == null) result.putNull("name");
        else result.put("name", Json.text(customer, "name"));
        return Json.str(result);
    }

    @Test
    void c36fForeignKeyJoinWithPartitionersOnSeveralPartitions() {
        ParityCase.of("C36f", "foreign-key join and leftJoin with a partitioner and otherPartitioner, orders on 3 and customers on 2 partitions")
                .input("t_orders").input("t_customers").output("out_fk").output("out_fk_left")
                .partitions("t_orders", 3).partitions("t_customers", 2)
                // The order and customer tasks run in any order, so only the last value per order is the same
                .compareFinalValues()
                .dockerOnly()
                .reference(builder -> {
                    final var orders = builder.table("t_orders", CONSUMED);
                    final var customers = builder.table("t_customers", CONSUMED);
                    final var tableJoined = TableJoined.with(ORDER_PARTITION, CUSTOMER_PARTITION);
                    orders.join(customers, (String v) -> Json.text(v, "customer"), DockerOnlyParityTest::enrich, tableJoined)
                            .toStream().to("out_fk", PRODUCED);
                    orders.leftJoin(customers, (String v) -> Json.text(v, "customer"), DockerOnlyParityTest::enrich, tableJoined)
                            .toStream().to("out_fk_left", PRODUCED);
                })
                .ksml("parity/c36f-fk-join-partitioners-several-partitions.yaml")
                .pipeToPartition("t_customers", 0, "c1", "{\"name\":\"Ann\"}", 1000)
                .pipeToPartition("t_customers", 1, "c2", "{\"name\":\"Bob\"}", 1100)
                .pipeToPartition("t_orders", 1, "o1", "{\"customer\":\"c1\",\"amount\":10}", 2000)
                .pipeToPartition("t_orders", 2, "o2", "{\"customer\":\"c2\",\"amount\":5}", 2100)
                .pipeToPartition("t_orders", 0, "o3", "{\"customer\":\"c1\",\"amount\":7}", 2200)
                // c3 does not exist yet: only the leftJoin writes o4 now
                .pipeToPartition("t_orders", 1, "o4", "{\"customer\":\"c3\",\"amount\":1}", 2300)
                .pipeToPartition("t_customers", 0, "c3", "{\"name\":\"Cy\"}", 3000)
                // A customer update goes back to the orders of c1 on partitions 0 and 1
                .pipeToPartition("t_customers", 0, "c1", "{\"name\":\"Anna\"}", 4000)
                // o2 moves from c2 to c1
                .pipeToPartition("t_orders", 2, "o2", "{\"customer\":\"c1\",\"amount\":6}", 5000)
                .pipeToPartition("t_orders", 0, "o3", null, 6000)
                .check();
    }

    // A Kafka Streams app that names its stores keeps them when a part is added to its topology. KSML gives a store
    // without a name a name from its pipeline, so it does the same (AXPD-12452). Without names Kafka Streams would
    // number the store in topology order, and the added part would rename it.
    private static void countClicksReference(StreamsBuilder builder) {
        builder.stream("in", CONSUMED)
                .groupByKey(GROUPED)
                .count(Materialized.<String, Long, KeyValueStore<Bytes, byte[]>>as("click_counts")
                        .withKeySerde(Serdes.String()).withValueSerde(Serdes.Long()))
                .toStream()
                .to("out", PRODUCED_LONG);
    }

    @Test
    void c48PipelineAddedAboveKeepsState() {
        ParityCase.of("C48", "a pipeline added above a count without a store, at a restart: the count goes on")
                .input("in").input("pages").output("out", Format.STRING, Format.LONG).output("out_pages", Format.STRING, Format.LONG)
                .dockerOnly()
                .reference(DockerOnlyParityTest::countClicksReference)
                .ksml("parity/c48-pipeline-added-before.yaml")
                .pipe("in", "a", "{\"n\":1}", 1000)
                .pipe("in", "b", "{\"n\":2}", 2000)
                .pipe("in", "a", "{\"n\":3}", 3000)
                .restartAfter(3)
                .changeAtRestart("parity/c48-pipeline-added-after.yaml", builder -> {
                    builder.stream("pages", CONSUMED)
                            .groupByKey(GROUPED)
                            .count(Materialized.<String, Long, KeyValueStore<Bytes, byte[]>>as("page_counts")
                                    .withKeySerde(Serdes.String()).withValueSerde(Serdes.Long()))
                            .toStream()
                            .to("out_pages", PRODUCED_LONG);
                    countClicksReference(builder);
                })
                .pipe("pages", "home", "{\"n\":4}", 4000)
                .pipe("in", "a", "{\"n\":5}", 5000)
                .pipe("in", "b", "{\"n\":6}", 6000)
                .check();
    }

    private static ParityCase deadLetterCase(String id, String title) {
        return ParityCase.of(id, title)
                .input("in").output("out").output(DEAD_LETTER_TOPIC, Format.STRING, Format.STRING)
                .dockerOnly()
                .compareHeaders()
                .config(StreamsConfig.ERRORS_DEAD_LETTER_QUEUE_TOPIC_NAME_CONFIG, DEAD_LETTER_TOPIC);
    }

    @Test
    void c61DeadLetterForConsumeErrorWithContinue() {
        deadLetterCase("C61", "a value that is not JSON goes to the dead letter topic with continueOnFail, the next records are copied")
                .config(StreamsConfig.DESERIALIZATION_EXCEPTION_HANDLER_CLASS_CONFIG, LogAndContinueExceptionHandler.class.getName())
                .ksmlErrorHandler("consume", "continueOnFail")
                .reference(builder -> builder.stream("in", Consumed.with(Serdes.String(), JSON)).to("out", PRODUCED))
                .ksml("parity/c61-dead-letter-consume.yaml")
                .knownDifference("F20", F20)
                .pipe("in", "k1", "{\"amount\":1}", 1000)
                .pipe("in", "k2", "this is not json", 2000)
                .pipe("in", null, "{\"amount\":3}", 3000)
                .pipe("in", "k4", null, 4000)
                .pipe("in", "k5", "{\"amount\":5}", 5000)
                .check();
    }

    @Test
    void c61bDeadLetterForProcessErrorWithContinue() {
        deadLetterCase("C61b", "a record whose function fails goes to the dead letter topic with continueOnFail, the next records are processed")
                .config(StreamsConfig.PROCESSING_EXCEPTION_HANDLER_CLASS_CONFIG, LogAndContinueProcessingExceptionHandler.class.getName())
                .ksmlErrorHandler("process", "continueOnFail")
                .reference(builder -> builder.stream("in", CONSUMED)
                        .mapValues(v -> {
                            if (Json.num(v, "amount") < 0) throw new IllegalArgumentException("amount must not be negative");
                            return v;
                        })
                        .to("out", PRODUCED))
                .ksml("parity/c61b-dead-letter-process.yaml")
                .knownDifference("F20", F20)
                .pipe("in", "k1", "{\"amount\":1}", 1000)
                .pipe("in", "k2", "{\"amount\":-2}", 2000)
                .pipe("in", "k3", "{\"amount\":3}", 3000)
                .check();
    }

    @Test
    void c61cDeadLetterForConsumeErrorWithStop() {
        // stopOnFail and LogAndFailExceptionHandler are the defaults of both sides
        deadLetterCase("C61c", "a value that is not JSON goes to the dead letter topic with stopOnFail, then the app stops")
                .reference(builder -> builder.stream("in", Consumed.with(Serdes.String(), JSON)).to("out", PRODUCED))
                .ksml("parity/c61-dead-letter-consume.yaml")
                .knownDifference("F20", F20)
                .pipe("in", "k1", "{\"amount\":1}", 1000)
                .pipe("in", "k2", "this is not json", 2000)
                .pipe("in", "k3", "{\"amount\":3}", 3000)
                .check();
    }
}
