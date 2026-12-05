package io.axual.ksml.data.notation;

/*-
 * ========================LICENSE_START=================================
 * KSML Data Library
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

import java.util.Map;

/**
 * Lets a notation count events, such as records that fail. The runner fills it from the metrics registry of KSML.
 */
@FunctionalInterface
public interface NotationMetrics {
    /**
     * Metrics that count nothing, for tests and for notations that run without the runner.
     */
    NotationMetrics NONE = (name, tags) -> {
    };

    /**
     * Adds one to a counter.
     *
     * @param name the name of the counter
     * @param tags the tags of the counter, never with values from records
     */
    void increment(String name, Map<String, String> tags);
}
