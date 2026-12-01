package io.axual.ksml.generator;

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

import io.axual.ksml.dsl.KSMLDSL;
import io.axual.ksml.metric.MetricTags;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** Finds the operation of a store or internal topic by its name (AXPD-12452). */
class StoreOperationIndexTest {
    private static MetricTags tags(String pipeline, String step) {
        return new MetricTags().append(KSMLDSL.PIPELINE, pipeline).append("step", step);
    }

    @Test
    @DisplayName("A store or topic belongs to the operation it is named after")
    void ownerIsTheOperation() {
        final var index = new StoreOperationIndex();
        index.addOperation("myapp_orders_join", "orders_join", "join", tags("orders", "step2"), true);

        final var owner = index.ownerOf("myapp_orders_join-subscription-registration-topic");

        assertThat(owner).isNotNull();
        assertThat(owner.operation().name()).isEqualTo("myapp_orders_join");
        assertThat(owner.operation().origin()).isEqualTo("pipeline \"orders\", step2 (join)");
        assertThat(owner.generated()).isTrue();
        assertThat(index.ownerOf("myapp_orders_join")).isEqualTo(owner);
    }

    @Test
    @DisplayName("Only a suffix after '-' makes a name belong to an operation")
    void noOwnerWithoutDash() {
        final var index = new StoreOperationIndex();
        index.addOperation("myapp_p_count", "p_count", "count", tags("p", "step2"), true);

        assertThat(index.ownerOf("myapp_p_count_2-repartition")).isNull();
        assertThat(index.ownerOf("lookup")).isNull();
    }

    @Test
    @DisplayName("The longest matching name wins, so a store of a join owns its own topics")
    void longestMatchWins() {
        final var index = new StoreOperationIndex();
        index.addOperation("myapp_x", "x", "join", tags("joins", "step1"), false);
        index.addStore("myapp_x_this", "myapp_x", true);

        final var owner = index.ownerOf("myapp_x_this-outer-shared-join-store");

        assertThat(owner.operation().name()).isEqualTo("myapp_x");
        assertThat(owner.generated()).isTrue();
        assertThat(index.ownerOf("myapp_x-repartition").generated()).isFalse();
    }

    @Test
    @DisplayName("A store with a declared name belongs to its operation, but its name is not generated")
    void declaredStore() {
        final var index = new StoreOperationIndex();
        index.addOperation("myapp_p_count", "p_count", "count", tags("p", "step2"), true);
        index.addStore("lookup", "myapp_p_count", false);

        final var owner = index.ownerOf("lookup");

        assertThat(owner.operation().name()).isEqualTo("myapp_p_count");
        assertThat(owner.generated()).isFalse();
    }

    @Test
    @DisplayName("A store with the name of its operation keeps the operation as owner")
    void storeNamedAfterOperation() {
        final var index = new StoreOperationIndex();
        index.addOperation("myapp_p_count", "p_count", "count", tags("p", "step2"), true);
        index.addStore("myapp_p_count", "myapp_p_count", false);

        assertThat(index.ownerOf("myapp_p_count").generated()).isTrue();
    }

    @Test
    @DisplayName("The index of several definitions keeps the order of their operations")
    void ofDefinitions() {
        final var first = new TopologyResources("first");
        first.storeOperationIndex().addOperation("first_a_count", "a_count", "count", tags("a", "step2"), true);
        final var second = new TopologyResources("second");
        second.storeOperationIndex().addOperation("second_b_reduce", "b_reduce", "reduce", tags("b", "step3"), false);

        final var index = StoreOperationIndex.of(List.of(first, second));

        assertThat(index.operations()).extracting(StoreOperationIndex.Operation::name).containsExactly("first_a_count", "second_b_reduce");
        assertThat(index.ownerOf("second_b_reduce-repartition").operation().origin()).isEqualTo("pipeline \"b\", step3 (reduce)");
    }
}
