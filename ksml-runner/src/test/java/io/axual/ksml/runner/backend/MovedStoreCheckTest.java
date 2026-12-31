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

import io.axual.ksml.generator.MigrationPlacement;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Collection;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class MovedStoreCheckTest {
    private static final String APP = "myapp";
    private static final String CHANGELOG = "myapp-running_total-changelog";
    private static final MigrationPlacement.MovedStore STORE =
            new MigrationPlacement.MovedStore("running_total", "add_to_total", false, "myapp-user_total-repartition");

    private static Collection<String> check(FakeKafka kafka, Collection<String> listed) {
        try (final var check = new MovedStoreCheck(new StartupAdmin(kafka::admin, StartupDeadline.in(Duration.ofSeconds(30))), kafka::consumer, APP,
                topic -> "acme-" + topic, Duration.ofSeconds(10))) {
            return check.checkChangelogs(List.of(STORE), listed);
        }
    }

    @Test
    @DisplayName("stops for a record with a value, and says that the step now runs in front of the topic")
    void stopsForRecordWithValue() {
        final var kafka = new FakeKafka().withRecord(CHANGELOG, 0, "k", null).withRecord(CHANGELOG, 0, "k", "v");

        assertThat(check(kafka, List.of(CHANGELOG))).singleElement().asString()
                .isEqualTo("- Store 'running_total' has records in the changelog topic 'acme-" + CHANGELOG + "', written by KSML 1.x before its step"
                        + " moved. Its step 'add_to_total' now runs in front of the repartition topic 'acme-myapp-user_total-repartition'. To start the"
                        + " store empty, delete the topic. To rebuild it, reset the application.");
    }

    @Test
    @DisplayName("passes for only tombstones, only markers, and a changelog that the listing doesn't have")
    void passesWithoutValues() {
        assertThat(check(new FakeKafka().withRecord(CHANGELOG, 0, "k", null).markers(CHANGELOG, 0, 2), List.of(CHANGELOG))).isEmpty();
        assertThat(check(new FakeKafka().withRecord(CHANGELOG, 0, "k", "v"), List.of())).isEmpty();
    }

    @Test
    @DisplayName("stops on a transaction of KSML 1.x that is still open")
    void stopsForOpenTransaction() {
        final var kafka = new FakeKafka().withRecord(CHANGELOG, 0, "k", null).openTransaction(CHANGELOG, 0, 1);

        assertThat(check(kafka, List.of(CHANGELOG))).singleElement().asString()
                .contains("'acme-" + CHANGELOG + "' of store 'running_total' has a transaction of KSML 1.x that is still open", "(10000 ms)");
    }
}
