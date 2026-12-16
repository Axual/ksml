package io.axual.ksml.definition.parser;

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

import io.axual.ksml.data.mapper.DataObjectFlattener;
import io.axual.ksml.data.mapper.DataTypeFlattener;
import io.axual.ksml.data.notation.NotationContext;
import io.axual.ksml.data.notation.binary.BinaryNotation;
import io.axual.ksml.exception.ParseException;
import io.axual.ksml.execution.ExecutionContext;
import io.axual.ksml.parser.ParseTestSupport;
import io.axual.ksml.type.UserType;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A mistake in a definition must give one error that says what is wrong and where, without the
 * message of each parent node wrapped around it.
 */
class ErrorLocationTest {

    private static final String STREAMS = """
            streams:
              clicks:
                topic: clicks_in
                keyType: string
                valueType: string
              output:
                topic: output_out
                keyType: string
                valueType: string
              other:
                topic: other_in
                keyType: string
                valueType: string
            """;

    @BeforeAll
    static void registerNotations() {
        final var binaryNotation = new BinaryNotation(new NotationContext(new DataObjectFlattener(), new DataTypeFlattener()), null);
        ExecutionContext.INSTANCE.notationLibrary().register(UserType.DEFAULT_NOTATION, binaryNotation);
        ExecutionContext.INSTANCE.notationLibrary().register(BinaryNotation.NOTATION_NAME, binaryNotation);
    }

    static Stream<Arguments> mistakes() {
        return Stream.of(
                Arguments.of("unknown target topic", """
                        pipelines:
                          main:
                            from: clicks
                            to: outptu
                        """, "test->pipelines->main->to: Unknown target topic \"outptu\""),
                Arguments.of("unknown operation type", """
                        pipelines:
                          main:
                            from: clicks
                            via:
                              - type: fliter
                                if:
                                  expression: True
                            to: output
                        """, "test->pipelines->main->via->step1->type: Unknown operation \"fliter\", choose one of"),
                Arguments.of("misspelled field", """
                        pipelines:
                          main:
                            from: clicks
                            via:
                              - type: filter
                                iff:
                                  expression: True
                            to: output
                        """, "test->pipelines->main->via->step1: Unknown field \"iff\", known fields: if, name, store, type"),
                Arguments.of("join with unknown stream", """
                        pipelines:
                          main:
                            from: clicks
                            via:
                              - type: join
                                stream: othr
                                timeDifference: 1m
                                valueJoiner:
                                  resultType: string
                                  expression: value1
                            to: output
                        """, "test->pipelines->main->via->step1->stream: Unknown stream \"othr\""),
                Arguments.of("operation without type", """
                        pipelines:
                          main:
                            from: clicks
                            via:
                              - if:
                                  expression: True
                            to: output
                        """, "test->pipelines->main->via->step1: Missing \"type\""));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("mistakes")
    @DisplayName("The error names the location and the reason once")
    void errorNamesLocationAndReasonOnce(String name, String pipelines, String expected) throws Exception {
        final var parser = new TopologyDefinitionParser("test");
        final var node = ParseTestSupport.nodeOf(STREAMS + pipelines);
        assertThatThrownBy(() -> parser.parse(node))
                .isInstanceOf(ParseException.class)
                .hasMessageStartingWith("KSML parse error: Error in input node " + expected)
                .hasNoCause();
    }
}
