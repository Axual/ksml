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
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import com.google.protobuf.UnknownFieldSet;
import io.axual.ksml.data.notation.protobuf.conformance.ConformanceCase.Expect;
import io.axual.ksml.data.notation.protobuf.conformance.ConformanceCase.Output;
import org.apache.kafka.common.header.Headers;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * What KSML did with one case in one flavour, and the checks of that against an {@link Expect}.
 */
final class ConformanceOutcome {
    // canon() prints a Python value with sorted keys, so the text does not depend on the order of the dict.
    // It leaves out @descriptor, which every message dict has in the design, and prints only that @unknown is there,
    // because its bytes are KSML's own business; the output checks compare the unknown fields themselves.
    private static final String CANON = """
            def canon(v):
              if isinstance(v, dict):
                parts = []
                for k in sorted(v):
                  if k == "@descriptor":
                    continue
                  parts.append(repr(k) + ": " + ("'<unknown>'" if k == "@unknown" else canon(v[k])))
                return "{" + ", ".join(parts) + "}"
              if isinstance(v, (list, tuple)):
                return "[" + ", ".join(canon(x) for x in v) + "]"
              return repr(v)
            """;

    private final ConformanceCase testCase;
    private final Descriptor writer;
    private final Descriptor reader;
    private final Message input;
    private String startupError;
    private String error;
    private List<String> python = List.of();
    private final List<Written> written = new ArrayList<>();
    private String schema;

    /**
     * One record on the output topic.
     *
     * @param data     the bytes, with the header of the flavour
     * @param headers  the record headers
     * @param consumed what the registry consumer read, or {@code null}
     * @param problem  why the consumer or the parse failed, or {@code null}
     */
    private record Written(byte[] data, Headers headers, Message consumed, String problem) {
    }

    private ConformanceOutcome(ConformanceCase testCase) {
        this.testCase = testCase;
        this.writer = ConformanceSchemas.message(testCase.writerSet, testCase.fullName);
        this.reader = ConformanceSchemas.message(testCase.readerSet, testCase.fullName);
        this.input = testCase.input != null
                ? testCase.input.apply(writer)
                : ConformanceSchemas.fromJson(testCase.writerSet, writer, testCase.json);
    }

    static String definition(ConformanceCase testCase) {
        return """
                functions:
                  python_view:
                    type: valueTransformer
                    resultType: string
                    globalCode: |
                %s
                    expression: |-
                      %s
                  pass_through:
                    type: valueTransformer
                    resultType: protobuf:%s
                    expression: |-
                      %s
                streams:
                  input:
                    topic: input
                    keyType: string
                    valueType: protobuf:%3$s
                  output:
                    topic: output
                    keyType: string
                    valueType: protobuf:%3$s
                  view:
                    topic: python_view
                    keyType: string
                    valueType: string
                pipelines:
                  python_view:
                    from: input
                    via:
                      - type: transformValue
                        mapper: python_view
                    to: view
                  pass_through:
                    from: input
                    via:
                      - type: transformValue
                        mapper: pass_through
                    to: output
                """.formatted(CANON.indent(6).stripTrailing(), testCase.pythonExpression, testCase.type, testCase.outputExpression);
    }

    /**
     * Runs the case: starts KSML, writes the input as an outside producer, and reads what KSML wrote.
     */
    static ConformanceOutcome observe(ConformanceCase testCase, ConformanceFlavour flavour, Path stateDirectory) {
        final var outcome = new ConformanceOutcome(testCase);
        final ConformanceRun run;
        try {
            run = ConformanceRun.start(flavour, ConformanceSchemas.directory(testCase.readerSet), testCase.settings,
                    definition(testCase), stateDirectory);
        } catch (RuntimeException e) {
            outcome.startupError = describe(e);
            return outcome;
        }
        try (run) {
            try {
                run.produce("input", "k", outcome.input);
            } catch (RuntimeException e) {
                outcome.error = describe(e);
            }
            outcome.python = run.strings("python_view");
            outcome.schema = run.registry().latestSchema("output-value");
            for (final var output : run.records("output")) {
                Message consumed = null;
                String problem = null;
                try {
                    consumed = run.consume("output", output.value(), output.headers(), false);
                } catch (RuntimeException e) {
                    problem = describe(e);
                }
                outcome.written.add(new Written(output.value(), output.headers(), consumed, problem));
            }
            outcome.parsePayloads(run);
        }
        return outcome;
    }

    // The payload parses need the header reader of the run, so they happen before the run closes
    private final List<byte[]> payloads = new ArrayList<>();

    private void parsePayloads(ConformanceRun run) {
        for (final var entry : written) {
            final var header = run.registry().headerReader(false).read(entry.data, entry.headers);
            payloads.add(Arrays.copyOfRange(entry.data, header.payloadOffset(), header.payloadOffset() + header.payloadLength()));
        }
    }

    /**
     * @return the differences between this outcome and the expectation, empty when they match
     */
    List<String> differences(Expect expect) {
        final var result = new ArrayList<String>();
        if (expect.startupError() == null) {
            if (startupError != null) {
                result.add("KSML did not start: " + startupError);
                return result;
            }
        } else {
            if (startupError == null) result.add("KSML started, expected a startup error with: " + expect.startupError());
            else if (!startupError.contains(expect.startupError()))
                result.add("startup error without '" + expect.startupError() + "': " + startupError);
            return result;
        }
        if (expect.error() == null && error != null) result.add("record failed: " + error);
        if (expect.error() != null && (error == null || !error.contains(expect.error())))
            result.add("expected a record error with '" + expect.error() + "', got: " + error);
        if (expect.python() != null && !expect.python().equals(python))
            result.add("Python saw " + python + ", expected " + expect.python());
        result.addAll(outputDifferences(expect.output()));
        if (expect.consumer() == null && expect.output().kind() != Output.Kind.NONE) result.addAll(consumerDifferences());
        for (final var text : expect.schemaHas()) {
            if (schema == null || !schema.contains(text))
                result.add("registered schema has no '" + text + "':\n" + schema);
        }
        return result;
    }

    private List<String> outputDifferences(Output expected) {
        if (expected.kind() == Output.Kind.NONE) {
            return written.isEmpty() ? List.of() : List.of("expected no output, got " + written.size() + " record(s): " + parse(reader, 0));
        }
        if (written.size() != 1) return List.of("expected one output record, got " + written.size());
        final Message actual;
        final Message wanted;
        switch (expected.kind()) {
            case SAME_AS_INPUT -> {
                actual = parse(writer, 0);
                wanted = parse(writer, input.toByteArray());
            }
            case WRITER_JSON -> {
                actual = parse(writer, 0);
                wanted = ConformanceSchemas.fromJson(testCase.writerSet, writer, expected.json());
            }
            case READER_JSON -> {
                actual = parse(reader, 0);
                wanted = ConformanceSchemas.fromJson(testCase.readerSet, reader, expected.json());
            }
            case READER_WITHOUT_UNKNOWN -> {
                actual = parse(reader, 0);
                wanted = withoutUnknown(parse(reader, input.toByteArray()));
            }
            default -> throw new IllegalStateException();
        }
        if (actual.equals(wanted)) return List.of();
        return List.of("output is " + oneLine(actual) + " unknown=" + unknownNumbers(actual) + ", expected " + oneLine(wanted) + " unknown=" + unknownNumbers(wanted));
    }

    private List<String> consumerDifferences() {
        if (written.size() != 1) return List.of();
        final var only = written.getFirst();
        if (only.problem != null) return List.of("consumer failed: " + only.problem);
        final var result = new ArrayList<String>();
        final var protocView = parse(reader, 0);
        if (!only.consumed.toByteString().equals(protocView.toByteString()))
            result.add("consumer read " + oneLine(only.consumed) + ", protoc reads " + oneLine(protocView));
        final var consumerShape = shape(only.consumed.getDescriptorForType());
        final var protocShape = shape(reader);
        if (!consumerShape.equals(protocShape))
            result.add("registered schema has other fields than protoc:\n  registry: " + consumerShape + "\n  protoc:   " + protocShape);
        return result;
    }

    /**
     * @return the outcome in a few lines, for the failure message and to write the gap of a new case
     */
    String describe() {
        if (startupError != null) return "startup error: " + startupError;
        final var result = new StringBuilder();
        if (error != null) result.append("record error: ").append(error).append('\n');
        result.append("python: ").append(python).append('\n');
        for (var i = 0; i < written.size(); i++) {
            final var message = parse(reader, i);
            result.append("output (read by KSML's schema): ").append(oneLine(message)).append(" unknown=").append(unknownNumbers(message)).append('\n');
        }
        if (written.isEmpty()) result.append("output: none\n");
        return result.toString();
    }

    private Message parse(Descriptor descriptor, int index) {
        return parse(descriptor, payloads.get(index));
    }

    private static DynamicMessage parse(Descriptor descriptor, byte[] bytes) {
        try {
            // Partial, so that a record without its required fields can be shown in the failure message
            return DynamicMessage.newBuilder(descriptor).mergeFrom(bytes).buildPartial();
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalStateException("protoc's descriptor " + descriptor.getFullName() + " can not parse the bytes", e);
        }
    }

    static Message withoutUnknown(Message message) {
        final var builder = message.toBuilder().setUnknownFields(UnknownFieldSet.getDefaultInstance());
        for (final var entry : message.getAllFields().entrySet()) {
            final var field = entry.getKey();
            if (field.getJavaType() != FieldDescriptor.JavaType.MESSAGE) continue;
            if (field.isRepeated()) {
                builder.clearField(field);
                for (final var element : (List<?>) entry.getValue()) builder.addRepeatedField(field, withoutUnknown((Message) element));
            } else {
                builder.setField(field, withoutUnknown((Message) entry.getValue()));
            }
        }
        return builder.build();
    }

    private static Set<Integer> unknownNumbers(Message message) {
        return message.getUnknownFields().asMap().keySet();
    }

    /**
     * The fields of a message and of every message it uses: number, name, type, label, presence and type name.
     */
    static String shape(Descriptor descriptor) {
        final var result = new StringBuilder();
        shape(descriptor, result, new HashSet<>());
        return result.toString();
    }

    // Fields by number, and a map as map<key, value>: the order of the fields and the name of a map entry type are
    // not part of the wire format
    private static void shape(Descriptor descriptor, StringBuilder result, Set<String> seen) {
        if (!seen.add(descriptor.getFullName())) return;
        result.append(descriptor.getFullName()).append('{');
        final var nested = new ArrayList<Descriptor>();
        final var fields = new ArrayList<>(descriptor.getFields());
        fields.sort(Comparator.comparingInt(FieldDescriptor::getNumber));
        for (final var field : fields) {
            result.append(field.getNumber()).append(' ').append(field.getName()).append(' ');
            if (field.isMapField()) {
                final var entry = field.getMessageType();
                result.append("map<").append(typeName(entry.findFieldByNumber(1), nested)).append(", ")
                        .append(typeName(entry.findFieldByNumber(2), nested)).append('>');
            } else {
                result.append(typeName(field, nested));
                if (field.isRepeated()) result.append(" repeated");
                if (field.hasPresence()) result.append(" presence");
                if (field.getRealContainingOneof() != null) result.append(" oneof ").append(field.getRealContainingOneof().getName());
            }
            result.append("; ");
        }
        result.append('}');
        for (final var message : nested) shape(message, result, seen);
    }

    private static String typeName(FieldDescriptor field, List<Descriptor> nested) {
        return switch (field.getType()) {
            case MESSAGE, GROUP -> {
                nested.add(field.getMessageType());
                yield field.getType() + " " + field.getMessageType().getFullName();
            }
            case ENUM -> "ENUM " + field.getEnumType().getFullName();
            default -> field.getType().toString();
        };
    }

    private static String oneLine(Message message) {
        final var text = "{" + message.toString().strip().replace("\n", " | ") + "}";
        return message.isInitialized() ? text : text + " missing " + message.findInitializationErrors();
    }

    private static String describe(Throwable throwable) {
        final var result = new StringBuilder();
        var cause = throwable;
        var depth = 0;
        while (cause != null && depth++ < 8) {
            if (!result.isEmpty()) result.append(" <- ");
            result.append(cause.getClass().getSimpleName()).append(": ").append(String.valueOf(cause.getMessage()).replace("\n", " | "));
            cause = cause.getCause();
        }
        return result.toString();
    }
}
