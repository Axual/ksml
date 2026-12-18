package io.axual.ksml.operation;

/*-
 * ========================LICENSE_START=================================
 * KSML
 * %%
 * Copyright (C) 2021 - 2024 Axual B.V.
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

import static org.assertj.core.api.Assertions.assertThat;

class BaseOperationTest {
    @Test
    @DisplayName("the remove-schema-id-headers step name stays at most 249 characters and long names stay different")
    void removeSchemaIdHeadersStepName() {
        assertThat(BaseOperation.removeSchemaIdHeadersStepName("p_to")).isEqualTo("p_to-remove-schema-id-headers");
        final var base = "p_" + "x".repeat(230);
        final var first = BaseOperation.removeSchemaIdHeadersStepName(base + "_branch_1_to");
        final var second = BaseOperation.removeSchemaIdHeadersStepName(base + "_branch_2_to");
        assertThat(first).hasSize(249).endsWith("-remove-schema-id-headers").isNotEqualTo(second);
        assertThat(second).hasSize(249);
    }
}
