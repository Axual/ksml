package io.axual.ksml.testrunner;

/*-
 * ========================LICENSE_START=================================
 * KSML Test Runner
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
import java.util.TreeMap;

/**
 * A named notation entry of a test suite, with the settings it runs with. Streams use the entry name as their
 * notation, for example {@code myProtobuf:Order}.
 *
 * @param type              the notation type, {@code apicurio_protobuf} or {@code confluent_protobuf}
 * @param wireFormat        the {@code wireFormat} setting, or {@code null}
 * @param extraFields       the {@code extraFields} setting, or {@code null}
 * @param writerSchemaCheck the {@code writerSchemaCheck} setting, or {@code null}
 */
@JsonSchema(description = "A notation with its settings; streams use the entry name as their notation, for example myProtobuf:Order")
public record NotationDefinition(
        @JsonSchema(yamlName = KSMLTestDSL.Notations.TYPE,
                description = "The notation type; it uses the mock registry of the test runner", required = true,
                allowedValues = {NotationDefinition.APICURIO_PROTOBUF, NotationDefinition.CONFLUENT_PROTOBUF})
        String type,

        @JsonSchema(yamlName = KSMLTestDSL.Notations.WIRE_FORMAT,
                description = "Only for apicurio_protobuf: the wire format of the records, apicurio (default) or confluent. With confluent, KSML reads and writes message indexes after the schema id, as the Confluent clients do",
                defaultValue = "apicurio", allowedValues = {"apicurio", "confluent"})
        String wireFormat,

        @JsonSchema(yamlName = KSMLTestDSL.Notations.EXTRA_FIELDS,
                description = "What to do with fields that the target message does not have, fail or drop",
                defaultValue = "fail", allowedValues = {"fail", "drop"})
        String extraFields,

        @JsonSchema(yamlName = KSMLTestDSL.Notations.WRITER_SCHEMA_CHECK,
                description = "What to do when the writer schema of a record can not be read exactly with the schema of the definition, fail or warn",
                defaultValue = "fail", allowedValues = {"fail", "warn"})
        String writerSchemaCheck
) {
    public static final String APICURIO_PROTOBUF = "apicurio_protobuf";
    public static final String CONFLUENT_PROTOBUF = "confluent_protobuf";

    /**
     * @return the settings that are set, by their name in the test file
     */
    public Map<String, String> settings() {
        final var result = new TreeMap<String, String>();
        if (wireFormat != null) result.put(KSMLTestDSL.Notations.WIRE_FORMAT, wireFormat);
        if (extraFields != null) result.put(KSMLTestDSL.Notations.EXTRA_FIELDS, extraFields);
        if (writerSchemaCheck != null) result.put(KSMLTestDSL.Notations.WRITER_SCHEMA_CHECK, writerSchemaCheck);
        return result;
    }
}
