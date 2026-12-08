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

import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class SchemaIdHeadersTest {
    private final SchemaIdHeaders defaults = new SchemaIdHeaders(Set.of());

    @ParameterizedTest
    @ValueSource(strings = {
            "apicurio.value.globalId", "apicurio.value.contentId", "apicurio.value.contentHash",
            "apicurio.value.msgType", "apicurio.protobuf.type", "__value_schema_id",
            "apicurio.key.globalId", "apicurio.key.contentId", "apicurio.key.contentHash", "apicurio.key.msgType",
            "apicurio.protobuf.type.key", "__key_schema_id"})
    void defaultNamesAreSchemaIdHeaders(String name) {
        assertThat(defaults.isSchemaIdHeader(name)).isTrue();
    }

    @ParameterizedTest
    @ValueSource(strings = {"traceparent", "apicurio", "apicurio.registry.url", "value_schema_id", "my.value.id"})
    void otherNamesAreNotSchemaIdHeaders(String name) {
        assertThat(defaults.isSchemaIdHeader(name)).isFalse();
        assertThat(defaults.isSchemaIdHeader(null)).isFalse();
    }

    @Test
    void withoutKeepsOtherHeadersInOrderAndLeavesTheInputAlone() {
        final var input = new RecordHeaders();
        input.add("traceparent", new byte[]{1});
        input.add("apicurio.value.globalId", new byte[]{2});
        input.add("my.value.id", new byte[]{3});
        input.add("user-header", new byte[]{4});
        input.add("__value_schema_id", new byte[]{5});
        input.add("traceparent", new byte[]{6});

        final var renamed = new SchemaIdHeaders(Set.of("my.value.id"));
        final var result = renamed.without(input);

        assertThat(names(result)).containsExactly("traceparent", "user-header", "traceparent");
        assertThat(result.lastHeader("traceparent").value()).containsExactly(6);
        assertThat(result).isNotSameAs(input);
        assertThat(names(input)).hasSize(6);
    }

    @Test
    void withoutNullGivesEmptyHeaders() {
        assertThat(defaults.without(null).toArray()).isEmpty();
    }

    @Test
    void renamedNamesComeFromTheApicurioHeaderNameSettings() {
        final Map<String, Object> configs = Map.of(
                "apicurio.registry.headers.value.globalId.name", "my.value.id",
                "apicurio.registry.headers.key.contentId.name", " my.key.id ",
                "apicurio.registry.headers.value.msgType.name", " ",
                "apicurio.registry.headers.enabled", "true",
                "apicurio.registry.url", "http://registry");

        assertThat(SchemaIdHeaders.renamedNames(configs)).containsExactly("my.key.id", "my.value.id");
        assertThat(SchemaIdHeaders.renamedNames(Map.of())).isEmpty();
        assertThat(SchemaIdHeaders.renamedNames(null)).isEmpty();
    }

    private static List<String> names(Headers headers) {
        return Arrays.stream(headers.toArray()).map(Header::key).toList();
    }
}
