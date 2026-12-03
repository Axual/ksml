package io.axual.ksml.testutil;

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

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TestStreamsBuilderTest {
    @Test
    @DisplayName("A store that Kafka Streams has to name fails the build, so the topology tests catch unnamed stores")
    void unnamedStoreFailsTheBuild() {
        final var builder = TestStreamsBuilder.create();
        builder.stream("input").groupByKey().count();
        assertThatThrownBy(builder::build).hasMessageContaining("has not been named");
    }

    @Test
    @DisplayName("The store that Kafka Streams names after the topic of a table without a store passes the build")
    void tableStoreNamePasses() {
        final var builder = TestStreamsBuilder.create();
        final var customers = builder.table("customers");
        builder.stream("orders").join(customers, (order, customer) -> order).to("out");
        assertThatCode(builder::build).doesNotThrowAnyException();
    }

    @Test
    @DisplayName("The store that Kafka Streams names for a toTable without a store passes the build")
    void toTableStoreNamePasses() {
        final var builder = TestStreamsBuilder.create();
        builder.stream("input").toTable().toStream().to("out");
        assertThatCode(builder::build).doesNotThrowAnyException();
    }

    @Test
    @DisplayName("An unnamed store next to the allowed store of a table still fails the build")
    void unnamedStoreNextToTableStoreFails() {
        final var builder = TestStreamsBuilder.create();
        final var customers = builder.table("customers");
        builder.stream("orders").join(customers, (order, customer) -> order).groupByKey().count();
        assertThatThrownBy(builder::build).hasMessageContaining("KSTREAM-AGGREGATE-STATE-STORE");
    }

    @Test
    @DisplayName("An unnamed store next to the allowed store of a toTable still fails the build")
    void unnamedStoreNextToToTableStoreFails() {
        final var builder = TestStreamsBuilder.create();
        final var input = builder.stream("input");
        input.toTable().toStream().to("out");
        input.groupByKey().count();
        assertThatThrownBy(builder::build).hasMessageContaining("KSTREAM-AGGREGATE-STATE-STORE");
    }
}
