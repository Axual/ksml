package io.axual.ksml.docs.examples.intermediate_tutorial.aggregations;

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

/**
 * Test for the table aggregate example: the monthly revenue per plan, from a table of user subscriptions.
 */
@ExtendWith(KSMLTestExtension.class)
@SuppressWarnings("java:S2187")
class TableAggregateTest {

    private static final String TOPOLOGY = "docs-examples/intermediate-tutorial/aggregations/processor-table-aggregate.yaml";

    @KSMLTopic(topic = "user_subscriptions")
    TestInputTopic<String, String> subscriptions;

    @KSMLTopic(topic = "plan_revenue")
    TestOutputTopic<String, String> planRevenue;

    @KSMLTest(topology = TOPOLOGY)
    @DisplayName("A user who changes plan moves their fee from the old plan to the new plan")
    void planChangeMovesTheFee() {
        subscriptions.pipeInput("alice", subscription("alice", "basic", 10));
        subscriptions.pipeInput("bob", subscription("bob", "basic", 10));
        subscriptions.pipeInput("alice", subscription("alice", "premium", 40));

        assertThat(planRevenue.readKeyValuesToList()).containsExactly(
                new KeyValue<>("basic", "10"),
                new KeyValue<>("basic", "20"),
                new KeyValue<>("basic", "10"),
                new KeyValue<>("premium", "40"));
    }

    @KSMLTest(topology = TOPOLOGY)
    @DisplayName("A user who cancels removes their fee from the plan")
    void cancelRemovesTheFee() {
        subscriptions.pipeInput("alice", subscription("alice", "standard", 20));
        subscriptions.pipeInput("bob", subscription("bob", "standard", 20));
        subscriptions.pipeInput("alice", (String) null);

        assertThat(planRevenue.readKeyValuesToList()).containsExactly(
                new KeyValue<>("standard", "20"),
                new KeyValue<>("standard", "40"),
                new KeyValue<>("standard", "20"));
    }

    private static String subscription(String userId, String plan, int monthlyFee) {
        return "{\"user_id\": \"%s\", \"plan\": \"%s\", \"monthly_fee\": %d}".formatted(userId, plan, monthlyFee);
    }
}
