package io.axual.ksml.runner.config;

/*-
 * ========================LICENSE_START=================================
 * KSML Runner
 * %%
 * Copyright (C) 2021 - 2023 Axual B.V.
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


import com.fasterxml.jackson.annotation.JsonAnySetter;
import com.fasterxml.jackson.annotation.JsonClassDescription;
import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyDescription;
import com.google.common.collect.ImmutableMap;
import io.axual.ksml.generator.YAMLObjectMapper;
import io.axual.ksml.python.PythonContextConfig;
import io.axual.ksml.runner.config.internal.KsmlFileOrDefinition;
import io.axual.ksml.runner.exception.ConfigException;
import jakarta.validation.constraints.NotBlank;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

@Slf4j
@JsonIgnoreProperties(ignoreUnknown = false)
@JsonClassDescription("""
        The `ksml` section contains all configuration specific to execute a KSML application.
        It controls where KSML looks for definitions and schemas, Notations, Kafka and schema registry settings as well as observability features.
        """)
@AllArgsConstructor
@NoArgsConstructor
@Data
public class KSMLConfig {
    public static final String DEFAULT_LOCATION = System.getProperty("user.dir");
    static final int DEFAULT_STARTUP_CHECKS_TIMEOUT_SECONDS = 90;

    @JsonProperty(value = "applicationServer", required = false)
    @JsonPropertyDescription("Configures a REST API for state store queries and health checks")
    private ApplicationServerConfig applicationServerConfig = new ApplicationServerConfig();
    @JsonProperty(value = "prometheus", required = false)
    @JsonPropertyDescription("Configures a Prometheus metrics endpoint")
    private PrometheusConfig prometheusConfig = new PrometheusConfig();

    @NotBlank
    @JsonProperty(value = "configDirectory", required = false)
    @JsonPropertyDescription("Directory containing KSML definition files. Defaults to the working directory")
    private String configDirectory = DEFAULT_LOCATION;

    @NotBlank
    @JsonProperty(value = "schemaDirectory", required = false)
    @JsonPropertyDescription("Directory containing schema files. Defaults to the working directory")
    private String schemaDirectory = DEFAULT_LOCATION;

    @NotBlank
    @JsonProperty(value = "storageDirectory", required = false)
    @JsonPropertyDescription("Directory for Kafka Streams state stores. Defaults to the working directory")
    private String storageDirectory = DEFAULT_LOCATION;

    @JsonProperty(value = "createStorageDirectory", required = false, defaultValue = "false")
    @JsonPropertyDescription("Create storage directory if it doesn't exist. Default value is false")
    private boolean createStorageDirectory = false;

    @JsonProperty(value = "enableProducers", required = false, defaultValue = "true")
    @JsonPropertyDescription("Toggle to enable or disable the creation of producers in the KSML definitions. Default value is true")
    private boolean enableProducers = true;

    @JsonProperty(value = "enablePipelines", required = false, defaultValue = "true")
    @JsonPropertyDescription("Toggle to enable or disable the creation of pipelines in the KSML definitions. Default value is true")
    private boolean enablePipelines = true;

    @JsonProperty(value = "allowUnusedKsml1State", required = false, defaultValue = "false")
    @JsonPropertyDescription("Start without the KSML 1.x state that no store uses any more, local or in a changelog topic. That state is then lost. Default value is false")
    private boolean allowUnusedKsml1State = false;

    @JsonProperty(value = "skipMigrationChecks", required = false, defaultValue = "false")
    @JsonPropertyDescription("Skip the checks of the first start on KSML 2.0 for KSML 1.x state and records that the upgrade would lose, and write the marker of the migration. Only for an application whose 1.x state and records were drained or deleted by hand. Default value is false")
    private boolean skipMigrationChecks = false;

    @JsonProperty(value = "startupChecksTimeoutSeconds", required = false, defaultValue = "90")
    @JsonPropertyDescription("The time in seconds from the start of KSML to the end of the startup checks. The checks always get at least 30 seconds, also after a slow start. Keep it about 35 seconds below the time of the startup probe, and raise both together. Default value is 90")
    private Integer startupChecksTimeoutSeconds;

    @JsonProperty(value = "errorHandling", required = false)
    @JsonPropertyDescription("Configures how different types of errors are handled")
    private ErrorHandlingConfig errorHandlingConfig = new ErrorHandlingConfig();
    @JsonProperty(value = "schemaRegistries", required = false)
    @JsonPropertyDescription("Configure named connections to schema registries. These can be referred to by notations which need access to a Schema Registry")
    private SchemaRegistryMap schemaRegistries;
    @JsonProperty(value = "notations", required = false)
    @JsonPropertyDescription("Configure named data format serializers and deserializers")
    private NotationMap notations;
    @JsonProperty(value = "definitions", required = true)
    @JsonPropertyDescription("Contains a map for KSML Definitions. The key is used as a namespace")
    private KsmlDefinitionMap definitions;
    @JsonProperty("pythonContext")
    @JsonPropertyDescription("Control Python execution security and permissions.")
    private PythonContextConfig pythonContextConfig;

    public PythonContextConfig pythonContextConfig() {
        return pythonContextConfig != null
                ? pythonContextConfig
                : PythonContextConfig.builder().build();
    }

    private String getDirectory(String configVariable, String directory) {
        return getDirectory(configVariable, directory, false);
    }

    private String getDirectory(String configVariable, String directory, boolean createIfNotExist) {
        final var configPath = Paths.get(directory);
        if (Files.notExists(configPath)) {
            if (createIfNotExist) {
                log.info("Directory {} does not exists, creating ", configPath);
                try {
                    Files.createDirectories(configPath);
                } catch (IOException e) {
                    throw new ConfigException(configVariable, directory, "Could not create the directory", e);
                }
            } else {
                throw new ConfigException(configVariable, directory, "The provided path does not exist");
            }
        }
        if (!Files.isDirectory(configPath)) {
            throw new ConfigException(configVariable, directory, "The provided path is not a directory");
        }
        return configPath.toAbsolutePath().normalize().toString();
    }

    public String configDirectory() {
        return getDirectory("configDirectory", configDirectory);
    }

    public String schemaDirectory() {
        return getDirectory("schemaDirectory", schemaDirectory);
    }

    public String storageDirectory() {
        return getDirectory("storageDirectory", storageDirectory, createStorageDirectory);
    }

    /** The time from the start of KSML to the end of the startup checks: the setting, or 90 seconds. */
    public Duration startupChecksTimeout() {
        if (startupChecksTimeoutSeconds == null) return Duration.ofSeconds(DEFAULT_STARTUP_CHECKS_TIMEOUT_SECONDS);
        if (startupChecksTimeoutSeconds <= 0) {
            throw new ConfigException("startupChecksTimeoutSeconds", startupChecksTimeoutSeconds, "The value must be more than 0");
        }
        return Duration.ofSeconds(startupChecksTimeoutSeconds);
    }

    public ApplicationServerConfig applicationServerConfig() {
        if(applicationServerConfig == null) {
            applicationServerConfig = new ApplicationServerConfig();
        }
        return applicationServerConfig;
    }

    public ErrorHandlingConfig errorHandlingConfig() {
        if (errorHandlingConfig == null) return new ErrorHandlingConfig();
        return errorHandlingConfig;
    }

    public Map<String, SchemaRegistryConfig> schemaRegistries() {
        if (schemaRegistries != null) return Collections.unmodifiableMap(schemaRegistries);
        return ImmutableMap.of();
    }

    public Map<String, NotationConfig> notations() {
        if (notations != null) return Collections.unmodifiableMap(notations);
        return ImmutableMap.of();
    }

    public Map<String, JsonNode> definitions() {
        final var result = new HashMap<String, JsonNode>();
        if (definitions != null) {
            for (var definition : definitions.entrySet()) {
                addDefinition(result, definition.getKey(), definition.getValue());
            }
        }
        return result;
    }

    private void addDefinition(Map<String, JsonNode> result, String namespace, KsmlFileOrDefinition valueObj) {
        if (valueObj == null) return;

        if (valueObj.getValue() instanceof String definitionFile) {
            result.put(namespace, readDefinitionFile(definitionFile));
        }
        if (valueObj.getValue() instanceof ObjectNode root) {
            result.put(namespace, root);
        }
    }

    private JsonNode readDefinitionFile(String definitionFile) {
        final var definitionFilePath = Paths.get(configDirectory(), definitionFile);
        if (Files.notExists(definitionFilePath) || !Files.isRegularFile(definitionFilePath)) {
            throw new ConfigException("definitionFile", definitionFilePath, "The provided KSML definition file does not exists or is not a regular file");
        }
        try {
            log.info("Reading KSML definition from source file: {}", definitionFilePath.toFile());
            return YAMLObjectMapper.INSTANCE.readValue(definitionFilePath.toFile(), JsonNode.class);
        } catch (JacksonException e) {
            // Fail rather than start with a pipeline missing. Skipping used to be harmless for
            // malformed YAML, but a duplicate key is now a parse error too, and a runner that
            // quietly omits one definition looks like an idle topic rather than a broken config.
            throw new ConfigException("definitionFile", definitionFilePath,
                    "Could not read the KSML definition: " + e.getMessage(), e);
        }
    }

    /* Define Several Map Definitions to allow typed naming */
    @JsonClassDescription("Contains a map for KSML Definitions. The key is used as a namespace")
    @Data
    public static class KsmlDefinitionMap extends HashMap<String, KsmlFileOrDefinition> {

        @JsonCreator
        public KsmlDefinitionMap() {
            super();
        }

        @JsonAnySetter
        public void add(String property, KsmlFileOrDefinition value) {
            this.put(property, value);
        }

    }

    @JsonClassDescription("Configure named connections to schema registries. These can be referred to by notations which need access to a Schema Registry")
    @Data
    public static class SchemaRegistryMap extends HashMap<String, SchemaRegistryConfig> {
        @JsonCreator
        public SchemaRegistryMap() {
            super();
        }

        @JsonAnySetter
        @JsonCreator
        public void add(String property, SchemaRegistryConfig value) {
            this.put(property, value);
        }
    }

    @JsonClassDescription("Configure named data format serializers and deserializers")
    @Data
    public static class NotationMap extends HashMap<String, NotationConfig> {
        @JsonCreator
        public NotationMap() {
            super();
        }

        @JsonAnySetter
        public void add(String property, NotationConfig value) {
            this.put(property, value);
        }
    }
}
