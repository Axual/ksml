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
import com.google.protobuf.DynamicMessage;
import io.axual.ksml.data.exception.BaseException;
import io.axual.ksml.data.notation.NotationSettings;
import org.graalvm.home.Version;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static io.axual.ksml.data.notation.protobuf.conformance.ConformanceCases.SCHEMA_FROM_SUBJECT;
import static io.axual.ksml.data.notation.protobuf.conformance.ConformanceCases.UINT64;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * The rows of the feature table of the Protobuf design that need a pipeline: Protobuf keys, state stores, windows,
 * repartition topics and global tables, data from JSON and Avro, {@code convertValue} to JSON, the depth limit and a
 * stream without a schema name. Each case runs for {@code apicurio_protobuf} and {@code confluent_protobuf}.
 * <p>
 * A case that {@code main} does not pass yet is a gap with its ticket: the design check must fail and the check of
 * today's behaviour must pass.
 */
@EnabledIf(value = "onGraalVM", disabledReason = "This test needs GraalVM to run")
class ProtobufPipelineConformanceTest {
    private static final String KEYS = "keys";
    private static final Descriptor ORDER_KEY = ConformanceSchemas.message(KEYS, "conformance.OrderKey");
    private static final Descriptor ORDER = ConformanceSchemas.message(KEYS, "conformance.KeyedOrder");
    private static final Descriptor SCALARS = ConformanceSchemas.message("scalars3", "conformance.Scalars3");
    private static final Descriptor ONEOFS = ConformanceSchemas.message("oneofs", "conformance.Oneofs");
    private static final Descriptor WELL_KNOWN = ConformanceSchemas.message("wellknown", "conformance.WellKnown");
    private static final Descriptor TREE = ConformanceSchemas.message("recursive", "conformance.Tree");

    private static final String KEYED_STREAMS = """
            streams:
              input:
                topic: input
                keyType: protobuf:OrderKey
                valueType: protobuf:KeyedOrder
              plain:
                topic: plain
                keyType: string
                valueType: protobuf:KeyedOrder
              output:
                topic: output
                keyType: protobuf:OrderKey
                valueType: protobuf:KeyedOrder
              view:
                topic: python_view
                keyType: string
                valueType: string
            """;
    private static final String SUM = "'{\"item\": value1[\"item\"], \"amount\": value1[\"amount\"] + value2[\"amount\"]}'";

    @TempDir
    Path state;

    static boolean onGraalVM() {
        return Version.getCurrent().isRelease();
    }

    @ParameterizedTest
    @EnumSource(ConformanceFlavour.class)
    void protobufKeyPassThrough(ConformanceFlavour flavour) throws IOException {
        try (var run = start(flavour, KEYS, KEYED_STREAMS + """
                pipelines:
                  pass:
                    from: input
                    to: output
                  view:
                    from: input
                    via:
                      - type: transformKeyValue
                        mapper:
                          resultType: (string, string)
                          expression: (key["id"], repr(key))
                    to: view
                """)) {
            run.produce("input", key("k1", 7), order("apple", 3));

            assertKeyedOutput(run, List.of(order("apple", 3)), key("k1", 7));
            // The key keeps the id of its message, which KSML uses to write it back
            assertThat(run.strings("python_view")).singleElement().asString().matches("\\{'id': 'k1', 'region': 7, '@descriptor': -?\\d+}");
            assertThat(run.registry().subjects()).containsExactly("input-key", "input-value", "output-key", "output-value");
        }
    }

    @ParameterizedTest
    @EnumSource(ConformanceFlavour.class)
    void stateStoreWithProtobufKey(ConformanceFlavour flavour) throws IOException {
        try (var run = start(flavour, KEYS, KEYED_STREAMS + """
                pipelines:
                  sum:
                    from: input
                    via:
                      - type: groupByKey
                      - type: reduce
                        reducer:
                          resultType: protobuf:KeyedOrder
                          expression: %s
                      - type: toStream
                    to: output
                """.formatted(SUM))) {
            run.produce("input", key("k1", 7), order("apple", 3));
            run.produce("input", key("k1", 7), order("apple", 4));

            assertKeyedOutput(run, List.of(order("apple", 3), order("apple", 7)), key("k1", 7));
            assertThat(run.driver().producedTopicNames()).contains("conformance-conformance_sum_reduce-changelog");
            assertThat(run.registry().subjects()).containsExactly("input-key", "input-value", "output-key", "output-value");
        }
    }

    @ParameterizedTest
    @EnumSource(ConformanceFlavour.class)
    void repartitionToProtobufKey(ConformanceFlavour flavour) throws IOException {
        try (var run = start(flavour, KEYS, KEYED_STREAMS + """
                pipelines:
                  sum:
                    from: plain
                    via:
                      - type: groupBy
                        mapper:
                          resultType: protobuf:OrderKey
                          expression: '{"id": value["item"], "region": 1}'
                      - type: reduce
                        reducer:
                          resultType: protobuf:KeyedOrder
                          expression: %s
                      - type: toStream
                    to: output
                """.formatted(SUM))) {
            run.produce("plain", "a", order("apple", 3));
            run.produce("plain", "b", order("apple", 4));

            assertKeyedOutput(run, List.of(order("apple", 3), order("apple", 7)), key("apple", 1));
            assertThat(run.driver().producedTopicNames()).contains("conformance-conformance_sum_groupBy-repartition");
            assertThat(run.registry().subjects()).containsExactly("output-key", "output-value", "plain-value");
        }
    }

    @ParameterizedTest
    @EnumSource(ConformanceFlavour.class)
    void windowWithProtobufKey(ConformanceFlavour flavour) throws IOException {
        try (var run = start(flavour, KEYS, KEYED_STREAMS + """
                pipelines:
                  sum:
                    from: input
                    via:
                      - type: groupByKey
                      - type: windowByTime
                        windowType: tumbling
                        duration: 1h
                      - type: reduce
                        reducer:
                          resultType: protobuf:KeyedOrder
                          expression: %s
                      - type: toStream
                      - type: map
                        mapper:
                          resultType: (protobuf:OrderKey, protobuf:KeyedOrder)
                          expression: (key["key"], value)
                    to: output
                """.formatted(SUM))) {
            run.produce("input", key("k1", 7), order("apple", 3));
            run.produce("input", key("k1", 7), order("apple", 4));

            assertKeyedOutput(run, List.of(order("apple", 3), order("apple", 7)), key("k1", 7));
            assertThat(run.registry().subjects()).containsExactly("input-key", "input-value", "output-key", "output-value");
        }
    }

    @ParameterizedTest
    @EnumSource(ConformanceFlavour.class)
    void globalTableWithProtobufValue(ConformanceFlavour flavour) throws IOException {
        try (var run = start(flavour, KEYS, """
                streams:
                  plain:
                    topic: plain
                    keyType: string
                    valueType: protobuf:KeyedOrder
                  output:
                    topic: output
                    keyType: string
                    valueType: protobuf:KeyedOrder
                globalTables:
                  prices:
                    topic: prices
                    keyType: string
                    valueType: protobuf:KeyedOrder
                pipelines:
                  enrich:
                    from: plain
                    via:
                      - type: join
                        globalTable: prices
                        mapper:
                          resultType: string
                          expression: value["item"]
                        valueJoiner:
                          resultType: protobuf:KeyedOrder
                          expression: '{"item": value1["item"], "amount": value1["amount"] * value2["amount"]}'
                    to: output
                """)) {
            run.produce("prices", "apple", order("price", 10));
            run.produce("plain", "a", order("apple", 3));

            assertThat(run.records("output")).singleElement()
                    .satisfies(r -> assertThat(run.decode(ORDER, r.value(), r.headers(), false)).isEqualTo(order("apple", 30)));
            assertThat(run.registry().subjects()).containsExactly("output-value", "plain-value", "prices-value");
        }
    }

    @ParameterizedTest
    @EnumSource(ConformanceFlavour.class)
    void globalTableWithProtobufKeyStops(ConformanceFlavour flavour) {
        assertThatThrownBy(() -> start(flavour, KEYS, KEYED_STREAMS + """
                globalTables:
                  prices:
                    topic: prices
                    keyType: protobuf:OrderKey
                    valueType: protobuf:KeyedOrder
                pipelines:
                  enrich:
                    from: plain
                    via:
                      - type: join
                        globalTable: prices
                        mapper:
                          resultType: protobuf:OrderKey
                          expression: '{"id": value["item"], "region": 1}'
                        valueJoiner:
                          resultType: protobuf:KeyedOrder
                          expression: value1
                    to: plain
                """))
                .hasMessageContaining("input 'prices' is a global table that reads Protobuf keys (conformance.OrderKey) as another app wrote them");
    }

    @ParameterizedTest
    @EnumSource(ConformanceFlavour.class)
    void jsonToProtobuf(ConformanceFlavour flavour) throws IOException {
        try (var run = start(flavour, "scalars3", jsonTo("Scalars3"))) {
            run.produceString("input", "k", """
                    {"d":"NaN","f":"-Infinity","i32":5,"u64":5,"by":"/w==","s":"t"}""");
            run.produceString("input", "k", """
                    {"d":"Infinity","by":[1,2,255]}""");

            assertThat(values(run, "output", SCALARS)).containsExactly(
                    ConformanceSchemas.fromJson("scalars3", SCALARS, """
                            {"d":"NaN","f":"-Infinity","i32":5,"u64":"5","by":"/w==","s":"t"}"""),
                    ConformanceSchemas.fromJson("scalars3", SCALARS, """
                            {"d":"Infinity","by":"AQL/"}"""));
        }
    }

    @Test
    void oneAppReadsOneWireFormatAndWritesTheOther() throws IOException {
        final var definition = """
                streams:
                  input:
                    topic: input
                    keyType: string
                    valueType: protobuf:KeyedOrder
                  output:
                    topic: output
                    keyType: string
                    valueType: protobuf_ap:KeyedOrder
                pipelines:
                  pass:
                    from: input
                    to: output
                """;
        // protobuf reads the Confluent wire format, protobuf_ap writes the Apicurio wire format
        try (var run = ConformanceRun.start(ConformanceFlavour.APICURIO_CONFLUENT_WIRE, ConformanceSchemas.directory(KEYS), Map.of(),
                Map.of("protobuf_ap", Map.of(NotationSettings.WIRE_FORMAT, "apicurio")), definition, Files.createTempDirectory(state, "state"))) {
            run.produce("input", "k", order("apple", 3));

            final var output = run.records("output").getFirst();
            final var registry = (ConformanceFlavour.ApicurioRegistry) run.registry();
            final var header = registry.otherWireHeaderReader(false).read(output.value(), output.headers());
            assertThat(header.messageName()).isEqualTo("KeyedOrder");
            assertThat(header.messageIndexes()).isNull();
            assertThat(DynamicMessage.parseFrom(ORDER, header.payloadInput(output.value()))).isEqualTo(order("apple", 3));
        }
    }

    @Test
    void apicurioReadsANestedMessage() throws IOException {
        final var nested = ConformanceSchemas.message("nested", "conformance.Nested");
        final var inner = ConformanceSchemas.message("nested", "conformance.Nested.Inner");
        try (var run = start(ConformanceFlavour.APICURIO, "nested", """
                streams:
                  input:
                    topic: input
                    keyType: string
                    valueType: protobuf:Nested.Inner
                  output:
                    topic: output
                    keyType: string
                    valueType: json
                pipelines:
                  convert:
                    from: input
                    via:
                      - type: convertValue
                        into: json
                    to: output
                """)) {
            // The Apicurio serializer can not write a nested message, so register the file with a top-level message
            // and build the record by hand: magic byte, content id, the simple message name, the message.
            final var registered = run.registry().producer(false).serialize("input", new RecordHeaders(), DynamicMessage.getDefaultInstance(nested));
            final long contentId = run.registry().headerReader(false).read(registered, new RecordHeaders()).schemaId();
            final var value = ConformanceSchemas.fromJson("nested", inner, """
                    {"name":"n","level":"HIGH"}""");
            final var ref = new byte[]{0x0a, 5, 'I', 'n', 'n', 'e', 'r'};
            final var bytes = ByteBuffer.allocate(1 + 4 + 1 + ref.length + value.getSerializedSize())
                    .put((byte) 0).putInt((int) contentId).put((byte) ref.length).put(ref).put(value.toByteArray()).array();
            run.produceBytes("input", "k".getBytes(StandardCharsets.UTF_8), bytes);

            assertThat(run.strings("output")).containsExactly("{\"level\":\"HIGH\",\"name\":\"n\"}");
        }
    }

    @ParameterizedTest
    @EnumSource(ConformanceFlavour.class)
    void jsonToProtobufFailsWithTheFieldName(ConformanceFlavour flavour) throws IOException {
        try (var run = start(flavour, "scalars3", jsonTo("Scalars3"))) {
            assertThatThrownBy(() -> run.produceString("input", "k", """
                    {"by":"not base64!"}"""))
                    .hasStackTraceContaining("Protobuf message conformance.Scalars3, field 'by': can not write string to a field of type bytes: the text is not valid base64");
        }
        try (var run = start(flavour, "scalars3", jsonTo("Scalars3"))) {
            assertThatThrownBy(() -> run.produceString("input", "k", """
                    {"d":"nan"}"""))
                    .hasStackTraceContaining("Protobuf message conformance.Scalars3, field 'd': can not write string to a field of type double");
        }
    }

    @ParameterizedTest
    @EnumSource(ConformanceFlavour.class)
    void jsonToProtobufOneof(ConformanceFlavour flavour) throws IOException {
        try (var run = start(flavour, "oneofs", jsonTo("Oneofs"))) {
            run.produceString("input", "k", """
                    {"id":"o","address":{"city":"c"},"fraction":0.5}""");

            assertThat(values(run, "output", ONEOFS)).containsExactly(ConformanceSchemas.fromJson("oneofs", ONEOFS, """
                    {"id":"o","address":{"city":"c"},"fraction":0.5}"""));
        }
        try (var run = start(flavour, "oneofs", jsonTo("Oneofs"))) {
            assertThatThrownBy(() -> run.produceString("input", "k", """
                    {"id":"o","phone":"1","email":"e"}"""))
                    .hasStackTraceContaining("contact");
        }
    }

    @ParameterizedTest
    @EnumSource(ConformanceFlavour.class)
    void jsonToProtobufWellKnownTypes(ConformanceFlavour flavour) throws IOException {
        try (var run = start(flavour, "wellknown", jsonTo("WellKnown"))) {
            run.produceString("input", "k", """
                    {"i64":5,"s":"x","attrs":{"a":[1,null]},"v":"t","list":[true],"at":"2026-01-01T00:00:00Z","took":"2s"}""");

            assertThat(values(run, "output", WELL_KNOWN)).containsExactly(ConformanceSchemas.fromJson("wellknown", WELL_KNOWN, """
                    {"i64":"5","s":"x","attrs":{"a":[1,null]},"v":"t","list":[true],"at":"2026-01-01T00:00:00Z","took":"2s"}"""));
        }
    }

    @ParameterizedTest
    @EnumSource(ConformanceFlavour.class)
    void protobufToJson(ConformanceFlavour flavour) throws IOException {
        final var today = """
                {"b":false,"by":"/w==","d":"NaN","f":"Infinity","f32":0,"f64":0,"i32":0,"i64":-5,"s":"t","s32":0,"s64":0,"sf32":0,"sf64":0,"u32":0,"u64":-1}""";
        final var design = today.replace("\"u64\":-1", "\"u64\":18446744073709551615");
        try (var run = start(flavour, "scalars3", """
                streams:
                  input:
                    topic: input
                    keyType: string
                    valueType: protobuf:Scalars3
                  output:
                    topic: json_out
                    keyType: string
                    valueType: json
                pipelines:
                  convert:
                    from: input
                    via:
                      - type: convertValue
                        into: json
                    to: output
                """)) {
            run.produce("input", "k", ConformanceSchemas.fromJson("scalars3", SCALARS, """
                    {"d":"NaN","f":"Infinity","by":"/w==","u64":"18446744073709551615","i64":"-5","s":"t"}"""));
            final var json = run.strings("json_out");

            gap(UINT64, AssertionError.class, () -> assertThat(json).containsExactly(design), () -> assertThat(json).containsExactly(today));
        }
    }

    @ParameterizedTest
    @EnumSource(ConformanceFlavour.class)
    void bytesFieldIsPythonBytes(ConformanceFlavour flavour) throws IOException {
        try (var run = start(flavour, "scalars3", """
                streams:
                  input:
                    topic: input
                    keyType: string
                    valueType: protobuf:Scalars3
                  view:
                    topic: python_view
                    keyType: string
                    valueType: string
                  output:
                    topic: output
                    keyType: string
                    valueType: protobuf:Scalars3
                functions:
                  describe:
                    type: valueTransformer
                    globalCode: import base64, hashlib
                    code: |
                      by = value["by"]
                      return " ".join([type(by).__name__, by.decode(), base64.b64encode(by).decode(), hashlib.sha256(by).hexdigest()[:8]])
                    resultType: string
                pipelines:
                  view:
                    from: input
                    via:
                      - type: mapValues
                        mapper: describe
                    to: view
                  bytearray:
                    from: input
                    via:
                      - type: mapValues
                        mapper:
                          expression: '{"by": bytearray(value["by"]) + b"!"}'
                          resultType: protobuf:Scalars3
                    to: output
                  list:
                    from: input
                    via:
                      - type: mapValues
                        mapper:
                          expression: '{"by": list(value["by"])}'
                          resultType: protobuf:Scalars3
                    to: output
                """)) {
            run.produce("input", "k", ConformanceSchemas.fromJson("scalars3", SCALARS, """
                    {"by":"aGk="}"""));

            assertThat(run.strings("python_view")).containsExactly("bytes hi aGk= 8f434346");
            assertThat(values(run, "output", SCALARS)).containsExactlyInAnyOrder(
                    ConformanceSchemas.fromJson("scalars3", SCALARS, """
                            {"by":"aGkh"}"""),
                    ConformanceSchemas.fromJson("scalars3", SCALARS, """
                            {"by":"aGk="}"""));
        }
    }

    @ParameterizedTest
    @EnumSource(ConformanceFlavour.class)
    void avroBytesFieldIsPythonBytes(ConformanceFlavour flavour) throws IOException {
        try (var run = start(flavour, KEYS, """
                streams:
                  input:
                    topic: input
                    keyType: string
                    valueType: json
                  blobs:
                    topic: blobs
                    keyType: string
                    valueType: avro:BlobAvro
                  view:
                    topic: python_view
                    keyType: string
                    valueType: string
                functions:
                  to_blob:
                    type: valueTransformer
                    globalCode: import hashlib
                    expression: '{"item": value["item"], "data": hashlib.sha256(value["item"].encode()).digest()}'
                    resultType: avro:BlobAvro
                pipelines:
                  write:
                    from: input
                    via:
                      - type: mapValues
                        mapper: to_blob
                    to: blobs
                  read:
                    from: blobs
                    via:
                      - type: mapValues
                        mapper:
                          expression: type(value["data"]).__name__ + " " + value["data"].hex()[:8]
                          resultType: string
                    to: view
                """)) {
            run.produceString("input", "k", """
                    {"item":"hi"}""");

            assertThat(run.strings("python_view")).containsExactly("bytes 8f434346");
        }
    }

    @ParameterizedTest
    @EnumSource(ConformanceFlavour.class)
    void avroToProtobuf(ConformanceFlavour flavour) throws IOException {
        try (var run = start(flavour, KEYS, """
                streams:
                  input:
                    topic: input
                    keyType: string
                    valueType: json
                  output:
                    topic: output
                    keyType: string
                    valueType: protobuf:KeyedOrder
                pipelines:
                  convert:
                    from: input
                    via:
                      - type: convertValue
                        into: avro:KeyedOrderAvro
                      - type: convertValue
                        into: protobuf:KeyedOrder
                    to: output
                """)) {
            run.produceString("input", "k", """
                    {"item":"apple","amount":3}""");

            assertThat(values(run, "output", ORDER)).containsExactly(order("apple", 3));
        }
    }

    @ParameterizedTest
    @EnumSource(ConformanceFlavour.class)
    void avroFieldThatTheMessageDoesNotHaveStopsAtStartup(ConformanceFlavour flavour) {
        for (final var convertToProtobuf : List.of(false, true)) {
            assertThatThrownBy(() -> start(flavour, KEYS, Map.of(), avroWithNote(convertToProtobuf)))
                    .hasStackTraceContaining("Protobuf message conformance.KeyedOrder has no fields [note]");
        }
    }

    @ParameterizedTest
    @EnumSource(ConformanceFlavour.class)
    void avroFieldThatTheMessageDoesNotHaveIsDroppedWithExtraFieldsDrop(ConformanceFlavour flavour) throws IOException {
        try (var run = start(flavour, KEYS, Map.of(NotationSettings.EXTRA_FIELDS, "drop"), avroWithNote(false))) {
            run.produceString("input", "k", """
                    {"item":"apple","amount":3,"note":"fragile"}""");

            assertThat(values(run, "output", ORDER)).containsExactly(order("apple", 3));
        }
    }

    // The value is converted to Avro first, then written to a Protobuf topic, with or without a convertValue step
    private static String avroWithNote(boolean convertToProtobuf) {
        return """
                streams:
                  input:
                    topic: input
                    keyType: string
                    valueType: json
                  output:
                    topic: output
                    keyType: string
                    valueType: protobuf:KeyedOrder
                pipelines:
                  convert:
                    from: input
                    via:
                      - type: convertValue
                        into: avro:KeyedOrderNoteAvro
                """ + (convertToProtobuf ? """
                      - type: convertValue
                        into: protobuf:KeyedOrder
                """ : "") + """
                    to: output
                """;
    }

    @ParameterizedTest
    @EnumSource(ConformanceFlavour.class)
    void writeDeeperThan100LevelsFailsWithTheFieldPath(ConformanceFlavour flavour) throws IOException {
        final var definition = """
                streams:
                  input:
                    topic: input
                    keyType: string
                    valueType: json
                  output:
                    topic: output
                    keyType: string
                    valueType: protobuf:Tree
                pipelines:
                  convert:
                    from: input
                    via:
                      - type: convertValue
                        into: protobuf:Tree
                    to: output
                """;
        try (var run = start(flavour, "recursive", definition)) {
            run.produceString("input", "k", tree(100));
            assertThat(values(run, "output", TREE)).containsExactly(ConformanceSchemas.fromJson("recursive", TREE, tree(100)));
        }
        try (var run = start(flavour, "recursive", definition)) {
            final var path = String.join(".", Collections.nCopies(100, "child"));
            assertThatThrownBy(() -> run.produceString("input", "k", tree(101)))
                    .hasStackTraceContaining("Protobuf message conformance.Tree, field '" + path + "': the message is nested deeper than 100 levels");
        }
    }

    @ParameterizedTest
    @EnumSource(ConformanceFlavour.class)
    void streamWithoutSchemaNameUsesTheSubject(ConformanceFlavour flavour) {
        final var definition = """
                streams:
                  input:
                    topic: input
                    keyType: string
                    valueType: protobuf
                  output:
                    topic: output
                    keyType: string
                    valueType: string
                pipelines:
                  view:
                    from: input
                    via:
                      - type: transformValue
                        mapper:
                          resultType: string
                          expression: value["total"]["currency"]
                    to: output
                """;
        // The design reads the schema and its references (common/money.proto) from the subject at startup
        gap(SCHEMA_FROM_SUBJECT, BaseException.class, () -> {
            try (var run = start(flavour, "imports", definition)) {
                run.produce("input", "k", ConformanceSchemas.fromJson("imports", ConformanceSchemas.message("imports", "conformance.Order"), """
                        {"id":"o1","total":{"currency":"EUR","cents":"100"}}"""));
                assertThat(run.strings("output")).containsExactly("EUR");
            }
        }, () -> assertThatThrownBy(() -> start(flavour, "imports", definition))
                .hasMessageContaining("Schema is required for notation " + flavour.notationType()));
    }

    private ConformanceRun start(ConformanceFlavour flavour, String set, Map<String, String> settings, String definition) throws IOException {
        return ConformanceRun.start(flavour, ConformanceSchemas.directory(set), settings, definition, Files.createTempDirectory(state, "state"));
    }

    private ConformanceRun start(ConformanceFlavour flavour, String set, String definition) throws IOException {
        return ConformanceRun.start(flavour, ConformanceSchemas.directory(set), Map.of(), definition, Files.createTempDirectory(state, "state"));
    }

    private static String jsonTo(String type) {
        return """
                streams:
                  input:
                    topic: input
                    keyType: string
                    valueType: json
                  output:
                    topic: output
                    keyType: string
                    valueType: protobuf:%s
                pipelines:
                  convert:
                    from: input
                    via:
                      - type: convertValue
                        into: protobuf:%s
                    to: output
                """.formatted(type, type);
    }

    private static void assertKeyedOutput(ConformanceRun run, List<DynamicMessage> values, DynamicMessage key) {
        final var records = run.records("output");
        assertThat(records).hasSameSizeAs(values);
        final var keys = new ArrayList<DynamicMessage>();
        final var decoded = new ArrayList<DynamicMessage>();
        records.forEach(r -> {
            keys.add(run.decode(ORDER_KEY, r.key(), r.headers(), true));
            decoded.add(run.decode(ORDER, r.value(), r.headers(), false));
            // a consumer outside KSML reads the key with the schema that KSML registered
            assertThat(run.consume("output", r.key(), r.headers(), true).toByteString()).isEqualTo(key.toByteString());
        });
        assertThat(keys).allSatisfy(k -> assertThat(k).isEqualTo(key));
        assertThat(decoded).containsExactlyElementsOf(values);
    }

    private static List<DynamicMessage> values(ConformanceRun run, String topic, Descriptor descriptor) {
        return run.records(topic).stream().map(r -> run.decode(descriptor, r.value(), r.headers(), false)).toList();
    }

    /**
     * Checks a case that {@code main} does not pass yet: the design check must fail with the expected kind of error,
     * and today's check must pass.
     */
    private static void gap(String ticket, Class<? extends Throwable> designFailure, Executable design, Executable today) {
        assertThrows(designFailure, design, ticket + ": case passes now, remove the marker");
        try {
            today.execute();
        } catch (AssertionError e) {
            throw new AssertionError("behaviour of main changed (marker " + ticket + "): " + e.getMessage(), e);
        } catch (Throwable e) {
            throw new AssertionError(e);
        }
    }

    private static String tree(int levels) {
        var json = new StringBuilder();
        for (var i = 1; i < levels; i++) json.append("{\"name\":\"").append(i).append("\",\"child\":");
        json.append("{\"name\":\"").append(levels).append("\"}");
        json.append("}".repeat(levels - 1));
        return json.toString();
    }

    private static DynamicMessage key(String id, int region) {
        return ConformanceSchemas.fromJson(KEYS, ORDER_KEY, "{\"id\":\"" + id + "\",\"region\":" + region + "}");
    }

    private static DynamicMessage order(String item, long amount) {
        return ConformanceSchemas.fromJson(KEYS, ORDER, "{\"item\":\"" + item + "\",\"amount\":\"" + amount + "\"}");
    }
}
