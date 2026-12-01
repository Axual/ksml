package io.axual.ksml.testutil;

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

import io.axual.ksml.TopologyGenerator;
import io.axual.ksml.data.mapper.DataObjectFlattener;
import io.axual.ksml.data.mapper.DataTypeFlattener;
import io.axual.ksml.data.notation.NotationContext;
import io.axual.ksml.data.notation.binary.BinaryNotation;
import io.axual.ksml.definition.parser.TopologyDefinitionParser;
import io.axual.ksml.execution.ExecutionContext;
import io.axual.ksml.generator.TopologyDefinition;
import io.axual.ksml.generator.YAMLObjectMapper;
import io.axual.ksml.parser.ParseNode;
import io.axual.ksml.type.UserType;
import org.apache.kafka.streams.TopologyDescription;
import tools.jackson.databind.JsonNode;

import java.util.Map;

/**
 * Parses and builds KSML definitions in tests that look at the topology, such as the names KSML generates. Definitions
 * are parsed in namespace {@value #NAMESPACE} and built for application {@value #APPLICATION_ID}, so generated names
 * start with {@code stable_}.
 */
public final class TopologyTestUtil {
    public static final String NAMESPACE = "stable";
    public static final String APPLICATION_ID = "stable.app";

    private TopologyTestUtil() {
    }

    /** Registers the binary notation as the default notation, so definitions can use types such as string and long. */
    public static void registerBinaryNotation() {
        final var binaryNotation = new BinaryNotation(new NotationContext(new DataObjectFlattener(), new DataTypeFlattener()), null);
        ExecutionContext.INSTANCE.notationLibrary().register(UserType.DEFAULT_NOTATION, binaryNotation);
        ExecutionContext.INSTANCE.notationLibrary().register(BinaryNotation.NOTATION_NAME, binaryNotation);
    }

    public static TopologyDefinition parse(String yaml) {
        return new TopologyDefinitionParser(NAMESPACE)
                .parse(ParseNode.fromRoot(YAMLObjectMapper.INSTANCE.readValue(yaml, JsonNode.class), NAMESPACE));
    }

    /** Builds the definition with a {@link TestStreamsBuilder} and returns the description of the topology. */
    public static TopologyDescription description(String yaml) {
        return description(parse(yaml));
    }

    public static TopologyDescription description(TopologyDefinition definition) {
        try (final var generator = new TopologyGenerator(APPLICATION_ID)) {
            return generator.create(TestStreamsBuilder.create(), Map.of("definition", definition)).describe();
        }
    }

    /** The description of the topology as text, as Kafka Streams prints it. */
    public static String describe(String yaml) {
        return description(yaml).toString();
    }

    public static String describe(TopologyDefinition definition) {
        return description(definition).toString();
    }
}
