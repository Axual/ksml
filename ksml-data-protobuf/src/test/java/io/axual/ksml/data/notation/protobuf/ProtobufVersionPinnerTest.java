package io.axual.ksml.data.notation.protobuf;

/*-
 * ========================LICENSE_START=================================
 * KSML Data Library - Protobuf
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
import io.axual.ksml.data.exception.DataException;
import io.axual.ksml.data.exception.RecordSchemaException;
import io.axual.ksml.data.exception.SchemaRegistryUnreachableException;
import org.apache.kafka.common.serialization.Serializer;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ProtobufVersionPinnerTest {
    private static final String V1 = """
            syntax = "proto3";
            package pp.pin;
            message Sensor { string id = 1; int64 value = 2; }
            """;
    private static final String V2 = V1.replace("int64 value = 2;", "int64 value = 2; string unit = 3;");
    private static final Descriptor LOCAL = sensor(V1);

    private static Descriptor sensor(String proto) {
        return ProtoFileParser.parse(Map.of("pin.proto", proto), "pin.proto").findMessageTypeByName("Sensor");
    }

    private static final class NotFound extends RuntimeException {
        NotFound() {
            super("HTTP 404");
        }
    }

    // Keeps the versions of one subject, oldest first, as schema texts
    private static final class FakePinner extends ProtobufVersionPinner<String> {
        private final Map<RegisteredVersion, String> versions = new LinkedHashMap<>();
        private final List<String> calls = new ArrayList<>();
        private RegisteredVersion lookedUp;
        private RuntimeException failure;

        FakePinner() {
            super("my_protobuf");
        }

        FakePinner(LongSupplier clock) {
            super("my_protobuf", clock);
        }

        FakePinner version(String version, long id, String proto) {
            versions.put(new RegisteredVersion(version, id), proto);
            return this;
        }

        @Override
        protected String subject(String topic, boolean isKey, Descriptor local) {
            return topic + (isKey ? "-key" : "-value");
        }

        @Override
        protected String describe(String subject) {
            return "subject '" + subject + "'";
        }

        @Override
        protected RegisteredVersion lookup(String subject, Descriptor local) {
            calls.add("lookup " + subject);
            return lookedUp;
        }

        @Override
        protected List<RegisteredVersion> versions(String subject) {
            calls.add("versions " + subject);
            if (failure != null) throw failure;
            return new ArrayList<>(versions.keySet()).reversed();
        }

        @Override
        protected Descriptor message(String subject, RegisteredVersion version, String fullName) {
            calls.add("message " + version.version());
            final var proto = versions.get(version);
            switch (proto) {
                case "broken" -> throw new DataException("can not parse");
                case "missing" -> throw new NotFound();
                case "down" -> throw new SchemaRegistryUnreachableException("down", "try later", null);
                case "bad answer" -> throw new IllegalStateException("bad answer");
                default -> { /* a schema text */ }
            }
            return ProtoFileParser.parse(Map.of("pin.proto", proto), "pin.proto").findMessageTypeByName("Sensor");
        }

        @Override
        protected boolean notFound(Exception error) {
            return error instanceof NotFound;
        }

        @Override
        protected Serializer<Object> createSerializer(String subject, RegisteredVersion version, boolean isKey) {
            calls.add("serializer " + version.id());
            return (topic, data) -> new byte[]{(byte) version.id()};
        }
    }

    @Test
    void writesTheNewestVersionWithTheShapeOfTheLocalSchema() {
        final var pinner = new FakePinner().version("1", 11, V1).version("2", 12, V2);

        final var pin = pinner.pin("sensors", false, LOCAL);

        assertThat(pin.version()).isEqualTo(new ProtobufVersionPinner.RegisteredVersion("1", 11));
        assertThat(pin.subject()).isEqualTo("subject 'sensors-value'");
        assertThat(pin.serializer().serialize("sensors", null)).containsExactly(11);
        assertThat(pinner.calls).containsExactly("lookup sensors-value", "versions sensors-value", "message 2", "message 1", "serializer 11");
    }

    @Test
    void writesTheNewestOfTwoMatchingVersions() {
        final var pinner = new FakePinner().version("1", 11, V1).version("2", 12, "// the same shape\n" + V1);

        assertThat(pinner.pin("sensors", false, LOCAL).version().id()).isEqualTo(12);
    }

    @Test
    void writesTheVersionThatTheLookupFinds() {
        final var pinner = new FakePinner().version("1", 11, V1);
        pinner.lookedUp = new ProtobufVersionPinner.RegisteredVersion("3", 13);

        assertThat(pinner.pin("sensors", true, LOCAL).version().id()).isEqualTo(13);
        assertThat(pinner.calls).containsExactly("lookup sensors-key", "serializer 13");
    }

    @Test
    void callsTheRegistryOncePerTopic() {
        final var pinner = new FakePinner().version("1", 11, V1);

        final var first = pinner.pin("sensors", false, LOCAL);
        final var second = pinner.pin("sensors", false, LOCAL);

        assertThat(second).isSameAs(first);
        assertThat(pinner.calls).containsExactly("lookup sensors-value", "versions sensors-value", "message 1", "serializer 11");
    }

    @Test
    void asksTheRegistryAgainSomeTimeAfterNoVersionMatched() {
        final var now = new AtomicLong(1_000);
        final var pinner = new FakePinner(now::get).version("1", 11, V1.replace("string id", "bytes id"));

        assertThatThrownBy(() -> pinner.pin("sensors", false, LOCAL)).isInstanceOf(ProtobufVersionPinner.NoMatchingVersionException.class);
        pinner.version("2", 12, V1);
        now.addAndGet(ProtobufVersionPinner.NO_MATCH_RETRY_MILLIS - 1);
        assertThatThrownBy(() -> pinner.pin("sensors", false, LOCAL)).isInstanceOf(ProtobufVersionPinner.NoMatchingVersionException.class);
        assertThat(pinner.calls).containsExactly("lookup sensors-value", "versions sensors-value", "message 1");

        now.incrementAndGet();
        assertThat(pinner.pin("sensors", false, LOCAL).version().id()).isEqualTo(12);
        assertThat(pinner.pin("sensors", false, LOCAL).version().id()).isEqualTo(12);
        assertThat(pinner.calls).containsExactly("lookup sensors-value", "versions sensors-value", "message 1",
                "lookup sensors-value", "versions sensors-value", "message 2", "serializer 12");
    }

    @Test
    void skipsAVersionThatCanNotBeParsed() {
        final var pinner = new FakePinner().version("1", 11, V1).version("2", 12, "broken");

        assertThat(pinner.pin("sensors", false, LOCAL).version().id()).isEqualTo(11);
    }

    @Test
    void skipsAVersionThatTheRegistryDoesNotHave() {
        final var pinner = new FakePinner().version("1", 11, V1).version("2", 12, "missing");

        assertThat(pinner.pin("sensors", false, LOCAL).version().id()).isEqualTo(11);
    }

    @Test
    void stopsWhenTheRegistryCanNotBeReachedWhileReadingAVersion() {
        final var pinner = new FakePinner().version("1", 11, V1).version("2", 12, "down");

        assertThatThrownBy(() -> pinner.pin("sensors", false, LOCAL)).isInstanceOf(SchemaRegistryUnreachableException.class);
    }

    @Test
    void doesNotSkipAVersionOnOtherRegistryErrors() {
        final var pinner = new FakePinner().version("1", 11, V1).version("2", 12, "bad answer");

        assertThatThrownBy(() -> pinner.pin("sensors", false, LOCAL))
                .isInstanceOf(DataException.class)
                .hasMessageEndingWith("the schema registry call failed: bad answer");
    }

    @Test
    void failsWithTheNewestDifferenceWhenNoVersionMatches() {
        final var pinner = new FakePinner().version("1", 11, V1.replace("string id", "bytes id")).version("2", 12, V2);

        assertThatThrownBy(() -> pinner.pin("sensors", false, LOCAL))
                .isInstanceOf(RecordSchemaException.class)
                .hasMessage("KSML data error: Notation my_protobuf can not write the value of a record to topic sensors: no version of subject 'sensors-value'"
                        + " has the shape of message pp.pin.Sensor. The newest difference: in version 2, the registered schema has field 3 (unit)"
                        + " in message pp.pin.Sensor, which the local schema does not have. Register the local schema as a new version, or"
                        + " change the local schema to match a registered version");
        // A topic without a match is not looked up again
        assertThatThrownBy(() -> pinner.pin("sensors", false, LOCAL)).isInstanceOf(RecordSchemaException.class);
        assertThat(pinner.calls).filteredOn(call -> call.startsWith("versions")).hasSize(1);
    }

    @Test
    void failsWhenTheSubjectHasNoVersions() {
        final var pinner = new FakePinner();
        assertThatThrownBy(() -> pinner.pin("sensors", false, LOCAL))
                .isInstanceOf(RecordSchemaException.class)
                .hasMessageContaining("subject 'sensors-value' has no schema versions in the registry");
    }

    @Test
    void failsWhenNoVersionCanBeParsed() {
        final var pinner = new FakePinner().version("1", 11, "broken");
        assertThatThrownBy(() -> pinner.pin("sensors", false, LOCAL))
                .isInstanceOf(RecordSchemaException.class)
                .hasMessageContaining("because no version can be read");
    }

    @Test
    void doesNotKeepARegistryThatCanNotBeReached() {
        final var pinner = new FakePinner().version("1", 11, V1);
        pinner.failure = new SchemaRegistryUnreachableException("down", "try later", null);

        assertThatThrownBy(() -> pinner.pin("sensors", false, LOCAL)).isInstanceOf(SchemaRegistryUnreachableException.class);
        pinner.failure = null;
        assertThat(pinner.pin("sensors", false, LOCAL).version().id()).isEqualTo(11);
    }

    @Test
    void turnsOtherRegistryErrorsIntoADataException() {
        final var pinner = new FakePinner();
        pinner.failure = new IllegalStateException("bad answer");

        assertThatThrownBy(() -> pinner.pin("sensors", false, LOCAL))
                .isInstanceOf(DataException.class)
                .hasMessage("KSML data error: Notation my_protobuf can not write the value of a record to topic sensors: the schema registry call failed: bad answer");
    }

    @Test
    void usesTheMessageOfTheCauseWhenARegistryErrorHasNone() {
        final var pinner = new FakePinner();
        pinner.failure = new IllegalStateException(null, new IOException("connection reset"));
        assertThatThrownBy(() -> pinner.pin("sensors", false, LOCAL))
                .isInstanceOf(DataException.class)
                .hasMessageEndingWith("the schema registry call failed: connection reset");
    }

    @Test
    void usesTheClassNameWhenNoCauseOfARegistryErrorHasAMessage() {
        final var pinner = new FakePinner();
        pinner.failure = new IllegalStateException();
        assertThatThrownBy(() -> pinner.pin("sensors", false, LOCAL))
                .isInstanceOf(DataException.class)
                .hasMessageEndingWith("the schema registry call failed: IllegalStateException");
    }
}
