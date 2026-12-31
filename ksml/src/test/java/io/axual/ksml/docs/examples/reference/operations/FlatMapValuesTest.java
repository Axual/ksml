package io.axual.ksml.docs.examples.reference.operations;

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
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.extension.ExtendWith;
import tools.jackson.databind.ObjectMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

// The flatMapValues example from the operation reference: a shopping cart split into one record per product
@ExtendWith(KSMLTestExtension.class)
class FlatMapValuesTest {

    private static final String TOPOLOGY = "docs-examples/reference/operations/flatmapvalues-processor.yaml";

    private final ObjectMapper objectMapper = new ObjectMapper();

    @KSMLTopic(topic = "shopping_carts")
    TestInputTopic<String, String> carts;

    @KSMLTopic(topic = "cart_items")
    TestOutputTopic<String, String> items;

    @KSMLTest(topology = TOPOLOGY)
    @DisplayName("a cart with two products gives two records, both with the key of the cart")
    void testCartSplitIntoProducts() {
        carts.pipeInput("alice", "{\"products\": [\"laptop\", \"mouse\"]}");

        final var records = items.readKeyValuesToList();
        assertThat(records)
                .extracting(kv -> kv.key, kv -> objectMapper.readTree(kv.value).get("product").asString())
                .containsExactly(tuple("alice", "laptop"), tuple("alice", "mouse"));
    }

    @KSMLTest(topology = TOPOLOGY)
    @DisplayName("an empty cart gives no records")
    void testEmptyCart() {
        carts.pipeInput("bob", "{\"products\": []}");

        assertThat(items.isEmpty()).isTrue();
    }
}
