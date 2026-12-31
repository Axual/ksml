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

// The toTable example from the operation reference: order lines priced with the latest price of their product
@ExtendWith(KSMLTestExtension.class)
class ToTableTest {

    private static final String TOPOLOGY = "docs-examples/reference/operations/totable-processor.yaml";

    private final ObjectMapper objectMapper = new ObjectMapper();

    @KSMLTopic(topic = "price_updates")
    TestInputTopic<String, String> priceUpdates;

    @KSMLTopic(topic = "order_lines")
    TestInputTopic<String, String> orderLines;

    @KSMLTopic(topic = "priced_order_lines")
    TestOutputTopic<String, String> pricedOrderLines;

    @KSMLTest(topology = TOPOLOGY)
    @DisplayName("an order line gets the latest price of its product")
    void testOrderLineGetsLatestPrice() {
        priceUpdates.pipeInput("laptop", "{\"price\": 900.0}");
        priceUpdates.pipeInput("laptop", "{\"price\": 1000.0}");
        orderLines.pipeInput("laptop", "{\"quantity\": 2}");

        final var result = pricedOrderLines.readKeyValue();
        assertThat(result.key).isEqualTo("laptop");
        final var value = objectMapper.readTree(result.value);
        assertThat(value.get("price").asDouble()).isEqualTo(1000.0);
        assertThat(value.get("total").asDouble()).isEqualTo(2000.0);
    }

    @KSMLTest(topology = TOPOLOGY)
    @DisplayName("an order line for a product without a price is not sent")
    void testOrderLineWithoutPrice() {
        orderLines.pipeInput("mouse", "{\"quantity\": 1}");

        assertThat(pricedOrderLines.isEmpty()).isTrue();
    }
}
