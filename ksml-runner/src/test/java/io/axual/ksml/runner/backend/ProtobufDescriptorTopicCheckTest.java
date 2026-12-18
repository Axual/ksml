package io.axual.ksml.runner.backend;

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

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.google.protobuf.Descriptors.Descriptor;
import io.axual.ksml.data.notation.protobuf.ProtoFileParser;
import io.axual.ksml.data.notation.protobuf.ProtobufDescriptorIds;
import io.axual.ksml.exception.ExecutionException;
import io.axual.ksml.generator.ProtobufInternalTopics.Kind;
import io.axual.ksml.generator.ProtobufInternalTopics.State;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ProtobufDescriptorTopicCheckTest {
    private static final String APP = "app";
    private static final String TOPIC = APP + ProtobufDescriptorTopicCheck.TOPIC_SUFFIX;
    private static final String CHANGELOG = "app-agg-store-changelog";

    private final FakeTopic kafka = new FakeTopic();
    private final Set<String> storesWithData = new HashSet<>();
    private final Logger logger = (Logger) LoggerFactory.getLogger(ProtobufDescriptorTopicCheck.class);
    private final ListAppender<ILoggingEvent> appender = new ListAppender<>();

    @BeforeEach
    void setUp() {
        appender.start();
        logger.addAppender(appender);
    }

    @AfterEach
    void tearDown() {
        logger.detachAppender(appender);
    }

    private static Descriptor agg(String body) {
        final var proto = "syntax = \"proto3\";\npackage s;\nenum Color { COLOR_UNKNOWN = 0; RED = 1; }\nmessage Agg { " + body + " }\n";
        return ProtoFileParser.parse(Map.of("agg.proto", proto), "agg.proto").findMessageTypeByName("Agg");
    }

    private static State store(Descriptor value) {
        return new State(Kind.STORE, "agg-store", CHANGELOG, null, value);
    }

    private void check(State... state) {
        ProtobufDescriptorTopicCheck.check(APP, List.of(state), () -> kafka, storesWithData::contains);
    }

    /** Starts once with the old value, so the store gets a record, then checks the start with the new value. */
    private void upgrade(String oldBody, String newBody) {
        check(store(agg(oldBody)));
        kafka.topicsWithRecords.add(CHANGELOG);
        check(store(agg(newBody)));
    }

    @Test
    void doesNothingWithoutProtobufState() {
        ProtobufDescriptorTopicCheck.check(APP, List.of(), () -> {
            throw new AssertionError("no Kafka call expected");
        }, store -> true);
    }

    @Test
    void keepsTheDescriptorsOfTheFirstStart() {
        final var key = agg("string id = 1;");
        check(new State(Kind.STORE, "agg-store", CHANGELOG, key, agg("int32 total = 1;")));

        assertThat(kafka.created).containsExactly(TOPIC);
        assertThat(kafka.records.keySet()).hasSize(2)
                .anyMatch(k -> k.matches("store/agg-store/key/[0-9a-f]{16}"))
                .anyMatch(k -> k.matches("store/agg-store/value/[0-9a-f]{16}"));
        assertThat(kafka.closed).isTrue();
    }

    @Test
    void writesNothingWhenNothingChanged() {
        check(store(agg("int32 total = 1;")));
        kafka.writes = 0;
        kafka.topicsWithRecords.add(CHANGELOG);

        check(store(agg("int32 total = 1;")));

        assertThat(kafka.writes).isZero();
    }

    @ParameterizedTest(name = "{0}")
    @CsvSource(delimiter = '|', value = {
            "int32 to int64 | int32 total = 1; | int64 total = 1;",
            "enum to int32 | Color c = 1; | int32 c = 1;",
            "uint32 to uint64 | uint32 total = 1; | uint64 total = 1;",
            "bool to int32 | bool b = 1; | int32 b = 1;",
            "sint32 to sint64 | sint32 total = 1; | sint64 total = 1;",
            "string to bytes | string s = 1; | bytes s = 1;",
            "message to optional bytes | message In { int32 x = 1; } In in = 1; | optional bytes in = 1;",
            "new field | int32 total = 1; | int32 total = 1; string note = 2;",
            "removed field | int32 total = 1; string note = 2; | int32 total = 1;",
            "renamed field | int32 total = 1; | int32 sum = 1;",
            "presence added | int32 total = 1; | optional int32 total = 1;",
            "map value int32 to int64 | map<string, int32> m = 1; | map<string, int64> m = 1;",
            "fields moved into their own oneofs | string a = 1; | oneof o { string a = 1; }",
    })
    void startsAfterASafeChange(String change, String oldBody, String newBody) {
        assertThatCode(() -> upgrade(oldBody, newBody)).doesNotThrowAnyException();
        // Both descriptors are kept now: the old data is still in the store
        assertThat(kafka.records).hasSize(2);
    }

    @ParameterizedTest(name = "{0}")
    @CsvSource(delimiter = '|', value = {
            "int32 to sint32 | int32 total = 1; | sint32 total = 1; | field 'total'",
            "int64 to int32 | int64 total = 1; | int32 total = 1; | field 'total'",
            "name moved to another number | int32 total = 1; | int32 total = 2; | field 'total': the old .proto has number 1",
            "two fields into one oneof | string a = 1; string b = 2; | oneof o { string a = 1; string b = 2; } | the local oneof 'o'",
            "presence lost | optional int32 total = 1; | int32 total = 1; | has presence",
            "repeated to singular | repeated int32 total = 1; | int32 total = 1; | repeated int32",
            "map value int64 to int32 | map<string, int64> m = 1; | map<string, int32> m = 1; | field 'm[value]'",
            "nested field narrowed | message In { int64 x = 1; } In in = 1; | message In { int32 x = 1; } In in = 1; | field 'in.x'",
    })
    void stopsAfterAnUnsafeChange(String change, String oldBody, String newBody, String difference) {
        assertThatThrownBy(() -> upgrade(oldBody, newBody))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("KSML can not start. State store 'agg-store' holds values of s.Agg written with another .proto (descriptor ")
                .hasMessageContaining(difference)
                .hasMessageContaining("Deploy a .proto that reads this data, such as the last .proto that ran, or reset the application")
                .hasMessageNotContaining("has no changelog");
        // Nothing new is kept, so the next start with the old .proto works as before
        assertThat(kafka.records).hasSize(1);
    }

    @Test
    void stopsAfterAnEnumValueGotAnotherNumber() {
        final var old = ProtoFileParser.parse(Map.of("e.proto", "syntax = \"proto3\"; package s; enum E { E0 = 0; A = 1; } message Agg { E e = 1; }"), "e.proto")
                .findMessageTypeByName("Agg");
        final var local = ProtoFileParser.parse(Map.of("e.proto", "syntax = \"proto3\"; package s; enum E { E0 = 0; A = 2; } message Agg { E e = 1; }"), "e.proto")
                .findMessageTypeByName("Agg");
        check(store(old));
        kafka.topicsWithRecords.add(CHANGELOG);

        assertThatThrownBy(() -> check(store(local))).hasMessageContaining("enum value A has number 1");
    }

    @Test
    void stopsWhenTheStoreGetsAnotherMessage() {
        check(store(agg("int32 total = 1;")));
        kafka.topicsWithRecords.add(CHANGELOG);
        final var other = ProtoFileParser.parse(Map.of("o.proto", "syntax = \"proto3\"; package t; message Agg { int32 total = 1; }"), "o.proto")
                .findMessageTypeByName("Agg");

        assertThatThrownBy(() -> check(store(other)))
                .hasMessageContaining("the old .proto has message s.Agg and the local .proto has message t.Agg");
    }

    @Test
    void doesNotSeeAFieldNumberReusedWithTheSameType() {
        // A known limit of the check: the data is read as the new field without an error
        assertThatCode(() -> upgrade("int32 total = 1;", "int32 count = 1;")).doesNotThrowAnyException();
    }

    @Test
    void logsARenamedField() {
        upgrade("int32 total = 1;", "int32 sum = 1;");

        assertThat(appender.list).anyMatch(event -> event.getFormattedMessage().contains("[total -> sum]")
                && event.getFormattedMessage().contains("state store 'agg-store'"));
    }

    @Test
    void logsARenamedFieldOnlyAtTheFirstStartWithTheNewName() {
        upgrade("int32 total = 1;", "int32 sum = 1;");
        appender.list.clear();

        check(store(agg("int32 sum = 1;")));

        assertThat(appender.list).noneMatch(event -> event.getFormattedMessage().contains("[total -> sum]"));
    }

    @Test
    void removesTheOldDescriptorsOfAnEmptyStore() {
        check(store(agg("int32 total = 1;")));

        check(store(agg("sint32 total = 1;")));

        assertThat(kafka.records).hasSize(1);
        assertThat(kafka.records.values().iterator().next()).isNotNull();
        assertThat(appender.list).anyMatch(event -> event.getFormattedMessage().contains("State store 'agg-store' is empty, so KSML removes its 1 kept descriptor"));
    }

    @Test
    void checksAStoreWithoutChangelogRecordsThatHasLocalData() {
        check(store(agg("int32 total = 1;")));
        storesWithData.add("agg-store");

        assertThatThrownBy(() -> check(store(agg("sint32 total = 1;")))).hasMessageContaining("field 'total'");
    }

    @Test
    void checksAStoreWithoutChangelogByItsLocalData() {
        final var oldStore = new State(Kind.STORE, "local-store", null, null, agg("int32 total = 1;"));
        final var newStore = new State(Kind.STORE, "local-store", null, null, agg("sint32 total = 1;"));
        check(oldStore);
        storesWithData.add("local-store");

        assertThatThrownBy(() -> check(newStore)).hasMessageContaining("State store 'local-store' holds values")
                .hasMessageContaining("State store 'local-store' has no changelog, so for a reset also delete the topic app-ksml-descriptors.");
    }

    @Test
    void keepsTheDescriptorsOfAStoreWithoutChangelogWhenThisInstanceHasNoData() {
        final var oldStore = new State(Kind.STORE, "local-store", null, null, agg("int32 total = 1;"));
        final var newStore = new State(Kind.STORE, "local-store", null, null, agg("sint32 total = 1;"));
        check(oldStore);

        // Another instance can have the data, so this one starts without removing the old entry
        assertThatCode(() -> check(newStore)).doesNotThrowAnyException();
        assertThat(kafka.records).hasSize(2).doesNotContainValue(null);
        assertThat(appender.list).anyMatch(event -> event.getLevel() == Level.WARN
                && event.getFormattedMessage().contains("This instance has no local data of state store 'local-store', so it starts. An instance with local data of it will stop")
                && event.getFormattedMessage().contains("sint32")
                && event.getFormattedMessage().contains("also delete the topic " + APP + "-ksml-descriptors"));

        storesWithData.add("local-store");
        assertThatThrownBy(() -> check(newStore)).hasMessageContaining("State store 'local-store' holds values");
    }

    @Test
    void logsOnlyInfoForAStoreWithoutChangelogWhenThisInstanceHasNoDataAndTheChangeIsSafe() {
        check(new State(Kind.STORE, "local-store", null, null, agg("int32 total = 1;")));

        check(new State(Kind.STORE, "local-store", null, null, agg("int32 total = 1; string note = 2;")));
        assertThat(appender.list).noneMatch(event -> event.getLevel() == Level.WARN)
                .anyMatch(event -> event.getFormattedMessage().contains("This instance has no local data of state store 'local-store', so KSML does not check it"));
    }

    @Test
    void checksASuppressBufferByItsChangelog() {
        final var topic = "app-step-suppress-store-changelog";
        check(new State(Kind.BUFFER, "step-suppress-store", topic, null, agg("int32 total = 1;")));
        kafka.topicsWithRecords.add(topic);
        final var changed = new State(Kind.BUFFER, "step-suppress-store", topic, null, agg("sint32 total = 1;"));

        assertThatThrownBy(() -> check(changed)).hasMessageContaining("Suppress buffer 'step-suppress-store' holds values of s.Agg");
        assertThat(kafka.records).containsKey("buffer/step-suppress-store/value/" + ProtobufDescriptorIds.toHex(ProtobufDescriptorIds.keep(agg("int32 total = 1;"))));
    }

    @Test
    void checksARepartitionTopicByItsRecordsOnly() {
        final var topic = "app-step-repartition";
        check(new State(Kind.TOPIC, "step-repartition", topic, agg("int32 total = 1;"), null));
        storesWithData.add("step-repartition");
        final var changed = new State(Kind.TOPIC, "step-repartition", topic, agg("sint32 total = 1;"), null);
        kafka.topicsWithRecords.add(topic);

        assertThatThrownBy(() -> check(changed)).hasMessageContaining("Repartition topic 'app-step-repartition' holds keys of s.Agg");
        kafka.topicsWithRecords.clear();
        assertThatCode(() -> check(changed)).doesNotThrowAnyException();
    }

    @Test
    void stopsWhenAKeyIsNoLongerProtobuf() {
        check(new State(Kind.STORE, "agg-store", CHANGELOG, agg("string id = 1;"), agg("int32 total = 1;")));
        kafka.topicsWithRecords.add(CHANGELOG);

        assertThatThrownBy(() -> check(store(agg("int32 total = 1;"))))
                .hasMessageContaining("holds keys of s.Agg (descriptor ")
                .hasMessageContaining("the local definition does not read them as Protobuf");
    }

    @Test
    void stopsOnADescriptorThatCanNotBeRead() {
        check(store(agg("int32 total = 1;")));
        kafka.topicsWithRecords.add(CHANGELOG);
        kafka.records.replaceAll((key, value) -> new byte[]{9});

        assertThatThrownBy(() -> check(store(agg("int64 total = 1;")))).hasMessageContaining("KSML can not read the descriptor ");
    }

    @Test
    void stopsOnAnEntryItDoesNotKnow() {
        kafka.records.put("store/agg-store/other", new byte[]{1});
        kafka.topicsWithRecords.add(CHANGELOG);

        assertThatThrownBy(() -> check(store(agg("int32 total = 1;")))).hasMessageContaining("entry 'other'");
    }

    @Test
    void keepsTheEntriesOfOtherStores() {
        check(new State(Kind.STORE, "other-store", "app-other-store-changelog", null, agg("int32 total = 1;")));

        check(store(agg("int32 total = 1;")));

        assertThat(kafka.records.keySet()).anyMatch(k -> k.startsWith("store/other-store/")).anyMatch(k -> k.startsWith("store/agg-store/"));
    }

    @Test
    void closesTheClientsWhenItStops() {
        check(store(agg("int32 total = 1;")));
        kafka.topicsWithRecords.add(CHANGELOG);
        kafka.closed = false;

        final var changed = store(agg("sint32 total = 1;"));
        assertThatThrownBy(() -> check(changed)).isInstanceOf(ExecutionException.class);
        assertThat(kafka.closed).isTrue();
    }

    private static final class FakeTopic implements ProtobufDescriptorTopicCheck.DescriptorTopic {
        private final Map<String, byte[]> records = new HashMap<>();
        private final Set<String> topicsWithRecords = new HashSet<>();
        private final List<String> created = new java.util.ArrayList<>();
        private int writes;
        private boolean closed;

        @Override
        public void create(String topic) {
            if (!created.contains(topic)) created.add(topic);
        }

        @Override
        public Map<String, byte[]> read(String topic) {
            assertThat(topic).isEqualTo(TOPIC);
            return Map.copyOf(records);
        }

        @Override
        public boolean hasRecords(String topic) {
            return topicsWithRecords.contains(topic);
        }

        @Override
        public void write(String topic, Map<String, byte[]> newRecords) {
            assertThat(topic).isEqualTo(TOPIC);
            writes++;
            newRecords.forEach((key, value) -> {
                if (value == null) {
                    records.remove(key);
                } else {
                    records.put(key, value);
                }
            });
        }

        @Override
        public void close() {
            closed = true;
        }
    }
}
