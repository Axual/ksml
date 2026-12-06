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

import com.fasterxml.jackson.annotation.JsonClassDescription;
import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyDescription;
import com.fasterxml.jackson.annotation.JsonValue;
import io.axual.ksml.runner.config.internal.StringMap;
import lombok.Builder;
import lombok.Getter;
import lombok.RequiredArgsConstructor;

import java.util.Arrays;
import java.util.function.Function;
import java.util.stream.Collectors;

@JsonIgnoreProperties(ignoreUnknown = false)
@JsonClassDescription("Specify and configure a specific type of notation, or format on how to read/write data from a Kafka topic.")
@Builder
public record NotationConfig(
        @JsonProperty(value = "type", required = true)
        @JsonPropertyDescription("Serializer implementation type")
        NotationType type,
        @JsonProperty(value = "schemaRegistry", required = false)
        @JsonPropertyDescription("The name of the Schema Registry configuration to use, if applicable for the type")
        String schemaRegistry,
        @JsonProperty(value = "config", required = false)
        @JsonPropertyDescription("Additional properties for the serializer, these will be added to any configuration options defined for the the schema registry")
        StringMap config,
        @JsonProperty(value = "wireFormat", required = false)
        @JsonPropertyDescription("Only for apicurio_protobuf: the wire format of the records, apicurio (default) or confluent. This version accepts only apicurio, another value stops KSML at startup")
        WireFormat wireFormat,
        @JsonProperty(value = "extraFields", required = false)
        @JsonPropertyDescription("Only for Protobuf: what to do with fields that are not in the schema, fail (default) or drop. This version accepts only fail, another value stops KSML at startup")
        ExtraFields extraFields,
        @JsonProperty(value = "writerSchemaCheck", required = false)
        @JsonPropertyDescription("Only for Protobuf: what to do when the writer schema of a record does not match the schema of the definition, fail (default) or warn. This version accepts only fail, another value stops KSML at startup. The check itself is not built yet: a record written with a changed schema is read with the .proto of the stream and is not refused")
        WriterSchemaCheck writerSchemaCheck) {

    @JsonClassDescription("Supported notation serializer implementations.")
    @Getter(onMethod_ = @JsonValue)
    @RequiredArgsConstructor
    @SuppressWarnings("java:S1135")
    public enum NotationType {
        // Schema-registry-backed notations (loaded via ServiceLoader)
        APICURIO_AVRO("apicurio_avro"),
        CONFLUENT_AVRO("confluent_avro"),
        APICURIO_JSONSCHEMA("apicurio_jsonschema"),
        APICURIO_PROTOBUF("apicurio_protobuf"),
        // Built-in notations (csv, xml are loaded via ServiceLoader; json, binary are hardcoded
        // in NotationFactories). The reference docs treat these as "no configuration needed",
        // but the runtime accepts them in the notations block, so the schema mirrors that.
        CSV("csv"),
        XML("xml"),
        JSON("json"),
        BINARY("binary");
        // TODO: ConfluentJsonSchemaNotationProvider and ConfluentProtobufNotationProvider exist
        // in ksml-data-jsonschema-confluent and ksml-data-protobuf-confluent but their
        // META-INF/services files are empty, so they are not loaded via ServiceLoader. Once
        // those providers are registered, add "confluent_jsonschema" and "confluent_protobuf"
        // here so the schema accepts them.

        private final String jsonValue;

        @JsonCreator
        public static NotationType forValue(String value) {
            if (value == null) {
                return null;
            }
            for (final var nt : values()) {
                if (nt.jsonValue.equals(value)) {
                    return nt;
                }
            }
            throw new IllegalArgumentException("Unknown notation type: " + value +
                    ". Valid values: " + Arrays.stream(values())
                    .map(NotationType::jsonValue)
                    .collect(Collectors.joining(", ")));
        }
    }

    @JsonClassDescription("The wire format of Protobuf records.")
    @Getter(onMethod_ = @JsonValue)
    @RequiredArgsConstructor
    public enum WireFormat {
        APICURIO("apicurio"),
        CONFLUENT("confluent");

        private final String jsonValue;

        @JsonCreator
        public static WireFormat forValue(String value) {
            return enumForValue(values(), WireFormat::jsonValue, value, "wireFormat");
        }
    }

    @JsonClassDescription("What to do with fields that are not in the schema.")
    @Getter(onMethod_ = @JsonValue)
    @RequiredArgsConstructor
    public enum ExtraFields {
        FAIL("fail"),
        DROP("drop");

        private final String jsonValue;

        @JsonCreator
        public static ExtraFields forValue(String value) {
            return enumForValue(values(), ExtraFields::jsonValue, value, "extraFields");
        }
    }

    @JsonClassDescription("What to do when the writer schema of a record does not match the schema of the definition.")
    @Getter(onMethod_ = @JsonValue)
    @RequiredArgsConstructor
    public enum WriterSchemaCheck {
        FAIL("fail"),
        WARN("warn");

        private final String jsonValue;

        @JsonCreator
        public static WriterSchemaCheck forValue(String value) {
            return enumForValue(values(), WriterSchemaCheck::jsonValue, value, "writerSchemaCheck");
        }
    }

    private static <E> E enumForValue(E[] values, Function<E, String> jsonValue, String value, String setting) {
        if (value == null) {
            return null;
        }
        for (final var e : values) {
            if (jsonValue.apply(e).equals(value)) {
                return e;
            }
        }
        throw new IllegalArgumentException("Unknown value for " + setting + ": " + value +
                ". Valid values: " + Arrays.stream(values).map(jsonValue).collect(Collectors.joining(", ")));
    }
}
