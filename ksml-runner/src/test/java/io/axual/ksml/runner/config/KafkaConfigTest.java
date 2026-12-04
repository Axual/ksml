package io.axual.ksml.runner.config;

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

import io.axual.ksml.client.resolving.ResolvingClientConfig;
import io.axual.ksml.runner.config.KSMLRunnerConfig.KafkaConfig;
import org.apache.kafka.common.config.provider.EnvVarConfigProvider;
import org.apache.kafka.common.config.provider.FileConfigProvider;
import org.apache.kafka.streams.StreamsConfig;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for the effective config of {@link KafkaConfig}.
 */
class KafkaConfigTest {

    @Test
    @DisplayName("Config provider values are replaced, also in the application id and the pattern keys")
    void effectiveConfigResolvesConfigProviders(@TempDir Path dir) throws IOException {
        final var file = dir.resolve("values.properties");
        Files.writeString(file, "app=my-app\npattern={tenant}-{topic}\nuser=alice\n");
        final var config = new KafkaConfig();
        config.put("config.providers", "file");
        config.put("config.providers.file.class", FileConfigProvider.class.getName());
        config.put(StreamsConfig.APPLICATION_ID_CONFIG, "${file:" + file + ":app}");
        config.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "broker:9092");
        config.put(ResolvingClientConfig.COMPAT_TOPIC_PATTERN_CONFIG, "${file:" + file + ":pattern}");
        config.put("sasl.jaas.config", "Login required username=\"${file:" + file + ":user}\";");

        final var effective = config.getEffectiveConfig();

        assertThat(effective)
                .containsEntry(StreamsConfig.APPLICATION_ID_CONFIG, "my-app")
                .containsEntry(ResolvingClientConfig.TOPIC_PATTERN_CONFIG, "{tenant}-{topic}")
                .containsEntry("sasl.jaas.config", "Login required username=\"alice\";");
    }

    @Test
    @DisplayName("A variable that is not set stays as text, as in the Kafka clients")
    void effectiveConfigKeepsUnknownVariable() {
        final var config = new KafkaConfig();
        config.put("config.providers", "env");
        config.put("config.providers.env.class", EnvVarConfigProvider.class.getName());
        config.put(StreamsConfig.APPLICATION_ID_CONFIG, "${env:KSML_TEST_VARIABLE_THAT_IS_NOT_SET}");

        assertThat(config.getEffectiveConfig())
                .containsEntry(StreamsConfig.APPLICATION_ID_CONFIG, "${env:KSML_TEST_VARIABLE_THAT_IS_NOT_SET}");
    }

    @Test
    @DisplayName("Without config providers a variable stays as text")
    void effectiveConfigWithoutProvidersKeepsVariable() {
        final var config = new KafkaConfig();
        config.put(StreamsConfig.APPLICATION_ID_CONFIG, "${env:PATH}");

        assertThat(config.getEffectiveConfig()).containsEntry(StreamsConfig.APPLICATION_ID_CONFIG, "${env:PATH}");
    }
}
