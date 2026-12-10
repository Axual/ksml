package io.axual.ksml.testutil;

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

import org.junit.jupiter.api.extension.Extension;
import org.junit.jupiter.api.extension.TestTemplateInvocationContext;

import java.util.List;
import java.util.Map;

public record KSMLTopologyTestInvocationContext(String topologyName,
                                                String schemaDirectory,
                                                String modulesDirectory,
                                                String optimization,
                                                Map<String, KSMLTopic> inputTopics,
                                                Map<String, KSMLTopic> outputTopics,
                                                String testDriverRef) implements TestTemplateInvocationContext {

    public static final String NO_SCHEMAS = "";
    public static final String NO_MODULES = "";

    @Override
    public String getDisplayName(final int invocationIndex) {
        return invocationIndex + ": " + topologyName;
    }

    @Override
    public List<Extension> getAdditionalExtensions() {
        return List.of(new KSMLTopologyTestExtension(schemaDirectory, modulesDirectory, optimization, topologyName, inputTopics, outputTopics, testDriverRef));
    }
}
