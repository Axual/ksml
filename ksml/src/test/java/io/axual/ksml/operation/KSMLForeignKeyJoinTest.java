package io.axual.ksml.operation;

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

import io.axual.ksml.testutil.KSMLTest;
import io.axual.ksml.testutil.KSMLTestExtension;
import io.axual.ksml.testutil.KSMLTopic;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.extension.ExtendWith;

import static org.assertj.core.api.Assertions.assertThat;

// Joins with a foreignKeyExtractor: table-table joins where the two tables have different key types, and a stream input
@ExtendWith(KSMLTestExtension.class)
class KSMLForeignKeyJoinTest {

    @KSMLTopic(topic = "orders_topic", keySerde = KSMLTopic.SerdeType.LONG)
    TestInputTopic<Long, String> orders;

    @KSMLTopic(topic = "customers_topic")
    TestInputTopic<String, String> customers;

    @KSMLTopic(topic = "joined_orders_topic", keySerde = KSMLTopic.SerdeType.LONG)
    TestOutputTopic<Long, String> joined;

    @KSMLTopic(topic = "left_joined_orders_topic", keySerde = KSMLTopic.SerdeType.LONG)
    TestOutputTopic<Long, String> leftJoined;

    @KSMLTopic(topic = "joined_orders_partitioner_only_topic", keySerde = KSMLTopic.SerdeType.LONG)
    TestOutputTopic<Long, String> joinedPartitionerOnly;

    @KSMLTopic(topic = "left_joined_orders_partitioner_only_topic", keySerde = KSMLTopic.SerdeType.LONG)
    TestOutputTopic<Long, String> leftJoinedPartitionerOnly;

    @KSMLTopic(topic = "stream_orders_topic")
    TestInputTopic<String, String> streamOrders;

    @KSMLTopic(topic = "stream_joined_orders_topic")
    TestOutputTopic<String, String> streamJoined;

    @KSMLTopic(topic = "stream_left_joined_orders_topic")
    TestOutputTopic<String, String> streamLeftJoined;

    @KSMLTest(topology = "pipelines/test-join-foreign-key.yaml")
    @DisplayName("join and leftJoin find the other table's row by the key that the foreignKeyExtractor returns, with a partitioner for the order key and an otherPartitioner for the customer key")
    void testForeignKeyJoins() {
        customers.pipeInput("cust1", "Alice");
        orders.pipeInput(1L, "{\"customer_id\": \"cust1\", \"item\": \"book\"}");
        orders.pipeInput(2L, "{\"customer_id\": \"cust2\", \"item\": \"pen\"}");

        assertThat(joined.readKeyValuesToList()).containsExactly(new KeyValue<>(1L, "book@Alice"));
        assertThat(leftJoined.readKeyValuesToList()).containsExactly(
                new KeyValue<>(1L, "book@Alice"),
                new KeyValue<>(2L, "pen@unknown"));
        assertThat(joinedPartitionerOnly.readKeyValuesToList()).containsExactly(new KeyValue<>(1L, "book@Alice"));
        assertThat(leftJoinedPartitionerOnly.readKeyValuesToList()).containsExactly(
                new KeyValue<>(1L, "book@Alice"),
                new KeyValue<>(2L, "pen@unknown"));
    }

    @KSMLTest(topology = "pipelines/test-join-foreign-key-stream.yaml")
    @DisplayName("a stream with a foreignKeyExtractor starts, ignores the extractor and joins on the record key")
    void testForeignKeyExtractorOnStreamIsIgnored() {
        customers.pipeInput("cust1", "Alice");
        streamOrders.pipeInput("cust1", "{\"customer_id\": \"cust2\", \"item\": \"book\"}");
        streamOrders.pipeInput("cust2", "{\"customer_id\": \"cust1\", \"item\": \"pen\"}");

        assertThat(streamJoined.readKeyValuesToList()).containsExactly(new KeyValue<>("cust1", "book@Alice"));
        assertThat(streamLeftJoined.readKeyValuesToList()).containsExactly(
                new KeyValue<>("cust1", "book@Alice"),
                new KeyValue<>("cust2", "pen@unknown"));
    }
}
