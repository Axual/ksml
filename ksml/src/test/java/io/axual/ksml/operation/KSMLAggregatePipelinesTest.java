package io.axual.ksml.operation;

/*-
 * ========================LICENSE_START=================================
 * KSML
 * %%
 * Copyright (C) 2021 - 2025 Axual B.V.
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

import io.axual.ksml.testutil.KSMLDriver;
import io.axual.ksml.testutil.KSMLTopic;
import io.axual.ksml.testutil.KSMLTopologyTest;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.state.KeyValueStore;
import org.junit.jupiter.api.DisplayName;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

public class KSMLAggregatePipelinesTest {

    @KSMLDriver
    TopologyTestDriver testDriver;

    @KSMLTopic(topic = "input_topic", valueSerde = KSMLTopic.SerdeType.LONG)
    TestInputTopic<String, Long> inputTopic;

    @KSMLTopic(topic = "output_topic", valueSerde = KSMLTopic.SerdeType.LONG)
    TestOutputTopic<String, Long> outputTopic;

    @KSMLTopic(topic = "orders_topic")
    TestInputTopic<String, String> ordersTopic;

    @KSMLTopic(topic = "count_topic", valueSerde = KSMLTopic.SerdeType.LONG)
    TestOutputTopic<String, Long> countTopic;

    @KSMLTopic(topic = "users_topic")
    TestInputTopic<String, String> usersTopic;

    @KSMLTopic(topic = "region_sums_topic", valueSerde = KSMLTopic.SerdeType.LONG)
    TestOutputTopic<String, Long> regionSumsTopic;

    @KSMLTopologyTest(topologies = "pipelines/test-aggregate-tombstone.yaml")
    @DisplayName("aggregate should skip tombstones, like Kafka Streams")
    void testAggregateSkipsTombstones() {
        // given a tombstone between three orders, on a json topic
        ordersTopic.pipeInput("a", "{\"amount\": 1}");
        ordersTopic.pipeInput("a", "{\"amount\": 2}");
        ordersTopic.pipeInput("a", (String) null);
        ordersTopic.pipeInput("a", "{\"amount\": 4}");

        // the aggregator should not be called for the tombstone
        assertThat(outputTopic.readKeyValuesToList()).containsExactly(
                new KeyValue<>("a", 1L),
                new KeyValue<>("a", 3L),
                new KeyValue<>("a", 7L));
    }

    @KSMLTopologyTest(topologies = "pipelines/test-aggregate-none.yaml")
    @DisplayName("an aggregator that returns None should delete the key, like Kafka Streams")
    void testAggregatorNoneDeletesKey() {
        // given that the aggregator returns None for an amount of 0
        ordersTopic.pipeInput("a", "{\"amount\": 1}");
        ordersTopic.pipeInput("a", "{\"amount\": 2}");
        ordersTopic.pipeInput("a", "{\"amount\": 0}");

        // the None deletes the key from the store
        final KeyValueStore<String, Object> store = testDriver.getKeyValueStore("sum_store");
        assertThat(store.get("a")).isNull();

        // and the next step gets a tombstone, so the count of the results skips it
        ordersTopic.pipeInput("a", "{\"amount\": 5}");
        assertThat(countTopic.readKeyValuesToList()).containsExactly(
                new KeyValue<>("a", 1L),
                new KeyValue<>("a", 2L),
                new KeyValue<>("a", 3L));
    }

    @KSMLTopologyTest(topologies = {"pipelines/test-aggregate-store.yaml", "pipelines/test-aggregate-inline.yaml"})
    @DisplayName("aggregate should work with a named or inline keyValue store")
    void testAggregate() {
        // given that we send some numbers with the same key
        inputTopic.pipeInput("key1", 1L);
        inputTopic.pipeInput("key1", 2L);
        inputTopic.pipeInput("key1", 3L);

        // the table as a topic should show the values aggregagting
        List<KeyValue<String, Long>> keyValues = outputTopic.readKeyValuesToList();
        assertThat(keyValues).contains(
                new KeyValue<>("key1", 1L),
                new KeyValue<>("key1", 3L),
                new KeyValue<>("key1", 6L)
        );

        // and the named keyvalue store should have the final result
        KeyValueStore<String, Long> aggregateStore = testDriver.getKeyValueStore("aggregate_store");
        assertThat(aggregateStore.get("key1")).isEqualTo(6L);
    }

    @KSMLTopologyTest(topologies = "pipelines/test-aggregate-table-subtractor.yaml")
    @DisplayName("aggregate on a table should subtract the old value when a value moves to another group or is deleted")
    void testTableAggregateWithSubtractor() {
        // given two users in eu, one of them moves to us, then the other one is deleted
        usersTopic.pipeInput("u1", "{\"region\": \"eu\", \"amount\": 10}");
        usersTopic.pipeInput("u2", "{\"region\": \"eu\", \"amount\": 5}");
        usersTopic.pipeInput("u1", "{\"region\": \"us\", \"amount\": 10}");
        usersTopic.pipeInput("u2", (String) null);

        // the subtractor takes the old value from its old region, and the adder adds it to the new one
        assertThat(regionSumsTopic.readKeyValuesToList()).containsExactly(
                new KeyValue<>("eu", 10L),
                new KeyValue<>("eu", 15L),
                new KeyValue<>("eu", 5L),
                new KeyValue<>("us", 10L),
                new KeyValue<>("eu", 0L));
    }
}
