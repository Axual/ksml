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

import io.axual.ksml.exception.TopologyException;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;


import static io.axual.ksml.testutil.TopologyTestUtil.describe;
import static io.axual.ksml.testutil.TopologyTestUtil.registerBinaryNotation;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** A store declared with options but without a name takes the name of its operation (AXPD-12452). */
class InlineStoreNameTest {
    private static final String STREAMS = """
            streams:
              clicks:
                topic: clicks
                keyType: string
                valueType: string
              pages:
                topic: pages
                keyType: string
                valueType: string
              click_counts:
                topic: click_counts
                keyType: string
                valueType: long
              page_counts:
                topic: page_counts
                keyType: string
                valueType: long
            """;

    private static final String COUNT_CLICKS = """
              count_clicks:
                from: clicks
                via:
                  - type: groupByKey
                  - type: count
                    store:
                      type: keyValue
                      caching: false
                  - type: toStream
                to: click_counts
            """;

    private static final String COUNT_PAGES = """
              count_pages:
                from: pages
                via:
                  - type: groupByKey
                  - type: count
                    store:
                      type: keyValue
                      persistent: false
                  - type: toStream
                to: page_counts
            """;

    @BeforeAll
    static void registerNotations() {
        registerBinaryNotation();
    }

    @Test
    @DisplayName("a store without a name takes the name of its operation")
    void namedAfterOperation() throws Exception {
        assertThat(describe(STREAMS + "pipelines:\n" + COUNT_CLICKS))
                .contains("Processor: stable_count_clicks_count (stores: [stable_count_clicks_count])");
    }

    @Test
    @DisplayName("the name doesn't change when a pipeline with an unnamed store at the same step is added above")
    void pipelineAddedAbove() throws Exception {
        assertThat(describe(STREAMS + "pipelines:\n" + COUNT_PAGES + COUNT_CLICKS))
                .contains("Processor: stable_count_clicks_count (stores: [stable_count_clicks_count])")
                .contains("Processor: stable_count_pages_count (stores: [stable_count_pages_count])");
    }

    @Test
    @DisplayName("the name doesn't change when a peek is added before the operation")
    void peekAdded() throws Exception {
        assertThat(describe(STREAMS + """
                pipelines:
                  count_clicks:
                    from: clicks
                    via:
                      - type: peek
                        forEach:
                          code: log.info("click - key={}", key)
                      - type: groupByKey
                      - type: count
                        store:
                          type: keyValue
                          caching: false
                      - type: toStream
                    to: click_counts
                """))
                .contains("(stores: [stable_count_clicks_count])");
    }

    @Test
    @DisplayName("a store without a name takes the step's name:")
    void namedAfterStepName() throws Exception {
        assertThat(describe(STREAMS + """
                pipelines:
                  count_clicks:
                    from: clicks
                    via:
                      - type: groupByKey
                      - type: count
                        name: clicks_per_user
                        store:
                          type: keyValue
                          caching: false
                      - type: toStream
                    to: click_counts
                """))
                .contains("Processor: stable_clicks_per_user (stores: [stable_clicks_per_user])");
    }

    @Test
    @DisplayName("a store name in the definition still wins")
    void explicitStoreName() throws Exception {
        assertThat(describe(STREAMS + """
                pipelines:
                  count_clicks:
                    from: clicks
                    via:
                      - type: groupByKey
                      - type: count
                        store:
                          name: click_counts_store
                          type: keyValue
                      - type: toStream
                    to: click_counts
                """))
                .contains("(stores: [click_counts_store])");
    }

    @Test
    @DisplayName("a store under stores: with the generated name fails instead of being shared")
    void collidesWithDeclaredStore() {
        final var yaml = STREAMS + """
                stores:
                  stable_count_clicks_count:
                    type: keyValue
                    keyType: string
                    valueType: long
                pipelines:
                """ + COUNT_CLICKS;

        assertThatThrownBy(() -> describe(yaml))
                .rootCause()
                .isInstanceOf(TopologyException.class)
                .hasMessageContaining("stable_count_clicks_count");
    }
}
