package io.axual.ksml.data.notation.protobuf.conformance;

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

import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Message;

import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

/**
 * One case of the conformance suite: a schema set, an input record, and what the design says KSML does with it.
 * When {@code main} does not do that yet, a {@link Gap} names the ticket and what {@code main} does today.
 */
final class ConformanceCase {
    static final String DEFAULT_PYTHON = "canon(value)";
    static final String DEFAULT_OUTPUT = "value";

    final String name;
    final String readerSet;
    String writerSet;
    final String type;
    String fullName;
    final String json;
    Function<Descriptor, Message> input;
    Map<String, String> settings = Map.of();
    String pythonExpression = DEFAULT_PYTHON;
    String outputExpression = DEFAULT_OUTPUT;
    private final Map<ConformanceFlavour, Expect> design = new EnumMap<>(ConformanceFlavour.class);
    private final Map<ConformanceFlavour, Gap> gaps = new EnumMap<>(ConformanceFlavour.class);

    private ConformanceCase(String name, String set, String type, String json) {
        this.name = name;
        this.readerSet = set;
        this.writerSet = set;
        this.type = type;
        this.fullName = "conformance." + type;
        this.json = json;
    }

    /**
     * @param name the name of the case in the test report
     * @param set  the schema set that KSML loads
     * @param type the schema name in the definition, such as {@code Scalars3}
     * @param json the input record in the Protobuf JSON mapping, for the message of the writer
     */
    static ConformanceCase of(String name, String set, String type, String json) {
        return new ConformanceCase(name, set, type, json);
    }

    /**
     * A schema change: the producer writes with the {@code writer} folder, KSML reads with the {@code reader} folder.
     */
    static ConformanceCase evolution(String name, String json) {
        return evolution(name, name, json);
    }

    /**
     * A schema change with a name of its own, for a second case on the same schema folder.
     */
    static ConformanceCase evolution(String name, String folder, String json) {
        final var result = new ConformanceCase(name, "evolution/" + folder + "/reader", "Event", json);
        result.writerSet = "evolution/" + folder + "/writer";
        return result;
    }

    ConformanceCase fullName(String value) {
        fullName = value;
        return this;
    }

    ConformanceCase input(Function<Descriptor, Message> value) {
        input = value;
        return this;
    }

    ConformanceCase settings(Map<String, String> value) {
        settings = value;
        return this;
    }

    ConformanceCase python(String expression) {
        pythonExpression = expression;
        return this;
    }

    ConformanceCase output(String expression) {
        outputExpression = expression;
        return this;
    }

    ConformanceCase expect(Expect value) {
        for (final var flavour : ConformanceFlavour.values()) design.put(flavour, value);
        return this;
    }

    /**
     * Sets what a flavour does. An expectation for {@code apicurio_protobuf} also holds for its Confluent wire format,
     * because both use the Apicurio serdes, unless the case sets one for that flavour itself.
     */
    ConformanceCase expect(ConformanceFlavour flavour, Expect value) {
        design.put(flavour, value);
        if (flavour == ConformanceFlavour.APICURIO) design.putIfAbsent(ConformanceFlavour.APICURIO_CONFLUENT_WIRE, value);
        return this;
    }

    /**
     * Marks a gap for every flavour.
     *
     * @param ticket the Jira ticket that brings the design behaviour
     * @param today  what {@code main} does today
     */
    ConformanceCase gap(String ticket, Expect today) {
        for (final var flavour : ConformanceFlavour.values()) gaps.put(flavour, new Gap(ticket, today));
        return this;
    }

    ConformanceCase gap(ConformanceFlavour flavour, String ticket, Expect today) {
        gaps.put(flavour, new Gap(ticket, today));
        if (flavour == ConformanceFlavour.APICURIO) gaps.putIfAbsent(ConformanceFlavour.APICURIO_CONFLUENT_WIRE, new Gap(ticket, today));
        return this;
    }

    Expect design(ConformanceFlavour flavour) {
        return design.get(flavour);
    }

    Gap gap(ConformanceFlavour flavour) {
        return gaps.get(flavour);
    }

    @Override
    public String toString() {
        return name;
    }

    /**
     * What KSML does with the case.
     *
     * @param startupError a text in the error at startup, or {@code null} when KSML starts
     * @param error        a text in the error when the record is processed, or {@code null} when there is none
     * @param python       what the Python function sees, as {@code canon()} prints it; {@code null} to skip
     * @param output       what KSML writes to the output topic
     * @param consumer     whether a consumer with the schema that KSML registered reads the same message, with the
     *                     same fields as {@code protoc}; {@code null}, or the reason why not for this flavour
     * @param schemaHas    texts that the schema that KSML registered must hold
     */
    record Expect(String startupError, String error, List<String> python, Output output, String consumer,
                  List<String> schemaHas) {
        static final String CONSUMER_SAME = null;

        /**
         * The record passes through, Python sees {@code python}, and every reader gets the input back.
         */
        static Expect works(String python) {
            return new Expect(null, null, List.of(python), Output.SAME_AS_INPUT, CONSUMER_SAME, List.of());
        }

        static Expect startup(String error) {
            return new Expect(error, null, null, Output.NONE, CONSUMER_SAME, List.of());
        }

        /**
         * The record fails: the error holds the text, and nothing is written.
         */
        static Expect fails(String error) {
            return new Expect(null, error, null, Output.NONE, CONSUMER_SAME, List.of());
        }

        Expect withPython(String... value) {
            return new Expect(startupError, error, List.of(value), output, consumer, schemaHas);
        }

        Expect withOutput(Output value) {
            return new Expect(startupError, error, python, value, consumer, schemaHas);
        }

        Expect withoutConsumer(String reason) {
            return new Expect(startupError, error, python, output, reason, schemaHas);
        }

        Expect withSchema(String... texts) {
            return new Expect(startupError, error, python, output, consumer, List.of(texts));
        }
    }

    /**
     * What KSML writes to the output topic. Each check parses the bytes after the header with a {@code protoc}
     * descriptor.
     *
     * @param kind what to compare
     * @param json the expected message in the Protobuf JSON mapping, for {@link Kind#WRITER_JSON} and
     *             {@link Kind#READER_JSON}
     */
    record Output(Kind kind, String json) {
        enum Kind {
            /** One record; parsed with the writer's descriptor it equals the input, unknown fields included. */
            SAME_AS_INPUT,
            /** One record; parsed with the writer's descriptor it equals {@code json}. */
            WRITER_JSON,
            /** One record; parsed with KSML's descriptor it equals {@code json}, without unknown fields. */
            READER_JSON,
            /** One record; it holds the input as KSML's descriptor reads it, without the unknown fields. */
            READER_WITHOUT_UNKNOWN,
            /** No record. */
            NONE
        }

        static final Output SAME_AS_INPUT = new Output(Kind.SAME_AS_INPUT, null);
        static final Output READER_WITHOUT_UNKNOWN = new Output(Kind.READER_WITHOUT_UNKNOWN, null);
        static final Output NONE = new Output(Kind.NONE, null);

        static Output writer(String json) {
            return new Output(Kind.WRITER_JSON, json);
        }

        static Output reader(String json) {
            return new Output(Kind.READER_JSON, json);
        }
    }

    /**
     * A known difference between the design and {@code main}. The design check must fail and the check of today's
     * behaviour must pass, so the suite notices both a fix and an unplanned change.
     *
     * @param ticket the ticket that brings the design behaviour
     * @param today  what {@code main} does today
     */
    record Gap(String ticket, Expect today) {
    }
}
