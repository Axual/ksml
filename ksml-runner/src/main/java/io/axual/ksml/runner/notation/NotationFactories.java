package io.axual.ksml.runner.notation;

/*-
 * ========================LICENSE_START=================================
 * KSML Runner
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

import io.axual.ksml.client.util.MapUtil;
import io.axual.ksml.data.mapper.DataObjectFlattener;
import io.axual.ksml.data.mapper.DataTypeFlattener;
import io.axual.ksml.data.notation.InternalTopicNames;
import io.axual.ksml.data.notation.Notation;
import io.axual.ksml.data.notation.NotationContext;
import io.axual.ksml.data.notation.NotationMetrics;
import io.axual.ksml.data.notation.NotationProvider;
import io.axual.ksml.data.notation.binary.BinaryNotation;
import io.axual.ksml.data.notation.json.JsonNotationProvider;
import io.axual.ksml.type.UserType;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

import java.util.HashMap;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.Set;

@Slf4j
@Getter
public class NotationFactories {
    public interface NotationFactory {
        /**
         * Creates a notation for an entry of the runner config.
         *
         * @param entryName      the name of the notation entry (nullable)
         * @param settings       the settings of the entry, only those in {@link #acceptedSettings()} (nullable)
         * @param notationConfig the serde configs of the entry (nullable)
         * @return the notation
         */
        Notation create(String entryName, Map<String, String> settings, Map<String, String> notationConfig);

        default Notation create(Map<String, String> notationConfig) {
            return create(null, null, notationConfig);
        }

        default Set<String> acceptedSettings() {
            return Set.of();
        }
    }

    private record ProviderFactory(NotationProvider provider, NotationContext context) implements NotationFactory {
        @Override
        public Notation create(String entryName, Map<String, String> settings, Map<String, String> notationConfig) {
            return provider.createNotation(
                    new NotationContext(
                            entryName,
                            settings,
                            context.metrics(),
                            context.nativeDataObjectMapper(),
                            context.typeSchemaMapper(),
                            MapUtil.merge(context.serdeConfigs(), notationConfig),
                            context.internalTopicNames()));
        }

        @Override
        public Set<String> acceptedSettings() {
            return provider.acceptedSettings();
        }
    }

    // Notation constants
    private final Map<String, NotationFactory> notations = new HashMap<>();

    public NotationFactories(Map<String, String> kafkaConfig) {
        this(kafkaConfig, NotationMetrics.NONE);
    }

    public NotationFactories(Map<String, String> kafkaConfig, NotationMetrics metrics) {
        this(kafkaConfig, metrics, null);
    }

    /**
     * @param kafkaConfig        the Kafka config, the base of the serde configs
     * @param metrics            the metrics that notations can use
     * @param internalTopicNames the internal topics of the app (nullable, then no topic is internal)
     */
    public NotationFactories(Map<String, String> kafkaConfig, NotationMetrics metrics, InternalTopicNames internalTopicNames) {
        final var nativeMapper = new DataObjectFlattener();
        final var typeSchemaMapper = new DataTypeFlattener();

        // Load all notations
        for (final var provider : ServiceLoader.load(NotationProvider.class)) {
            if (provider.notationName() != null && !provider.notationName().isEmpty()) {
                // Create the notation context and register the corresponding notation factory
                final var context = new NotationContext(null, null, metrics, nativeMapper, typeSchemaMapper, kafkaConfig, internalTopicNames);
                notations.put(provider.name(), new ProviderFactory(provider, context));
            } else {
                log.warn("Provider not initialized: {}", provider.getClass().getName());
            }
        }

        // JSON and Binary notations are mandatory in KSML, so we instantiate them manually
        final var defaultContext = new NotationContext(nativeMapper, typeSchemaMapper);

        // JSON notation
        final var jsonProvider = new JsonNotationProvider();
        final NotationFactory json = (entryName, settings, configs) -> jsonProvider.createNotation(defaultContext);
        notations.put(jsonProvider.name(), json);

        // Create the binary notation with JSON for complex types
        final var binaryNotation = new BinaryNotation(defaultContext, json.create(null)::serde);
        notations.put(BinaryNotation.NOTATION_NAME, (entryName, settings, config) -> binaryNotation);

        // Create the binary notation with JSON for complex types and register it as the default notation
        notations.put(UserType.DEFAULT_NOTATION, (entryName, settings, config) -> binaryNotation);
    }
}
