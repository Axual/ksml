package io.axual.ksml.data.notation.protobuf;

/*-
 * ========================LICENSE_START=================================
 * KSML Data Library - PROTOBUF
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
import io.axual.ksml.data.exception.RecordSchemaException;
import io.axual.ksml.data.exception.SchemaRegistryUnreachableException;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ProtobufWriterSchemaCheckTest {
    private static final String TOPIC = "orders";
    private static final Descriptor LOCAL = parse("""
            syntax = "proto3";
            package pp.check;
            message Order { string id = 1; int32 count = 2; }
            """);
    private static final Descriptor NEWER = parse("""
            syntax = "proto3";
            package pp.check;
            message Order { string id = 1; int32 count = 2; string note = 3; }
            """);
    private static final Descriptor CHANGED = parse("""
            syntax = "proto3";
            package pp.check;
            message Order { string id = 1; string count = 2; }
            """);

    private final AtomicLong clock = new AtomicLong();
    private final Map<String, AtomicInteger> counted = new HashMap<>();
    private final AtomicInteger calls = new AtomicInteger();
    private final Map<Long, Object> registry = new HashMap<>();

    private static Descriptor parse(String proto) {
        return ProtoFileParser.parse(Map.of("check.proto", proto), "check.proto").findMessageTypeByName("Order");
    }

    private ProtobufWriterSchemaCheck check(String mode) {
        final ProtobufWriterSchemas schemas = (header, local) -> {
            calls.incrementAndGet();
            final var found = registry.get(header.schemaId());
            if (found instanceof RuntimeException e) throw e;
            if (found == null) throw new RecordSchemaException("schema id " + header.schemaId() + " not found");
            return (Descriptor) found;
        };
        return new ProtobufWriterSchemaCheck("protobuf", mode, schemas,
                (name, tags) -> counted.computeIfAbsent(name + tags, k -> new AtomicInteger()).incrementAndGet(), clock::get);
    }

    private static ProtobufRecordHeader header(long id) {
        return new ProtobufRecordHeader(id, null, null, List.of(0), 0, 0);
    }

    private int count(String metric) {
        final var value = counted.get(metric + Map.of("topic", TOPIC));
        return value != null ? value.get() : 0;
    }

    @Test
    void readsTheSameSchemaAndCallsTheRegistryOnce() {
        registry.put(1L, LOCAL);
        final var check = check(ProtobufWriterSchemaCheck.FAIL);

        for (int i = 0; i < 100; i++) assertThat(check.check(TOPIC, header(1), LOCAL)).isNull();

        assertThat(calls).hasValue(1);
        assertThat(counted).isEmpty();
    }

    @Test
    void callsTheRegistryOnceAlsoWhenTheClockIsNegative() {
        registry.put(1L, LOCAL);
        clock.set(-1_000_000L);
        final var check = check(ProtobufWriterSchemaCheck.FAIL);

        for (int i = 0; i < 100; i++) assertThat(check.check(TOPIC, header(1), LOCAL)).isNull();

        assertThat(calls).hasValue(1);
    }

    @Test
    void checksAnIdAgainWhenTooManyOtherIdsCameAfterIt() {
        final var check = check(ProtobufWriterSchemaCheck.FAIL);
        for (long id = 0; id <= ProtobufWriterSchemaCheck.MAX_IDS; id++) registry.put(id, LOCAL);

        for (long id = 0; id <= ProtobufWriterSchemaCheck.MAX_IDS; id++) check.check(TOPIC, header(id), LOCAL);
        check.check(TOPIC, header(0), LOCAL);

        assertThat(calls).hasValue(ProtobufWriterSchemaCheck.MAX_IDS + 2);
    }

    @Test
    void readsANewerSchemaAndCountsIt() {
        registry.put(2L, NEWER);
        final var check = check(ProtobufWriterSchemaCheck.FAIL);

        assertThat(check.check(TOPIC, header(2), LOCAL)).isNull();
        assertThat(check.check(TOPIC, header(2), LOCAL)).isNull();

        assertThat(count(ProtobufWriterSchemaCheck.NEWER_SCHEMAS_METRIC)).isEqualTo(1);
        assertThat(count(ProtobufWriterSchemaCheck.DIFFERENCES_METRIC)).isZero();
    }

    @Test
    void failsTheRecordsOfASchemaWithADifference() {
        registry.put(3L, CHANGED);
        final var check = check(ProtobufWriterSchemaCheck.FAIL);

        final var failure = check.check(TOPIC, header(3), LOCAL);
        check.check(TOPIC, header(3), LOCAL);

        assertThat(failure.reason()).isEqualTo(ProtobufWriterSchemaCheck.REASON_WRITER_SCHEMA);
        assertThat(failure.detail()).contains("schema id 3", "field 'count'", "string", "int32");
        assertThat(calls).hasValue(1);
        assertThat(count(ProtobufWriterSchemaCheck.DIFFERENCES_METRIC)).isEqualTo(1);
    }

    @Test
    void readsOnWithWarn() {
        registry.put(3L, CHANGED);
        final var check = check(ProtobufWriterSchemaCheck.WARN);

        assertThat(check.check(TOPIC, header(3), LOCAL)).isNull();
        assertThat(count(ProtobufWriterSchemaCheck.DIFFERENCES_METRIC)).isEqualTo(1);
    }

    @Test
    void asksForAnUnknownIdOnceInFiveMinutes() {
        final var check = check(ProtobufWriterSchemaCheck.FAIL);

        for (long id = 1000; id < 2000; id++) {
            assertThat(check.check(TOPIC, header(id), LOCAL).reason()).isEqualTo(ProtobufSerde.REASON_REGISTRY);
            assertThat(check.check(TOPIC, header(id), LOCAL)).isNotNull();
        }
        assertThat(calls).hasValue(1000);

        registry.put(1000L, LOCAL);
        clock.addAndGet(ProtobufWriterSchemaCheck.RETRY_AFTER.toNanos());
        assertThat(check.check(TOPIC, header(1000), LOCAL)).isNull();
        assertThat(calls).hasValue(1001);
    }

    @Test
    void stopsWhenTheRegistryCanNotBeReachedWithFail() {
        registry.put(4L, new SchemaRegistryUnreachableException("down", "check the url", null));
        final var check = check(ProtobufWriterSchemaCheck.FAIL);

        final var header = header(4);

        assertThatThrownBy(() -> check.check(TOPIC, header, LOCAL)).isInstanceOf(SchemaRegistryUnreachableException.class);
        assertThatThrownBy(() -> check.check(TOPIC, header, LOCAL)).isInstanceOf(SchemaRegistryUnreachableException.class);
        assertThat(calls).hasValue(2);
    }

    @Test
    void readsOnAndTriesAgainLaterWhenTheRegistryCanNotBeReachedWithWarn() {
        registry.put(4L, new SchemaRegistryUnreachableException("down", "check the url", null));
        final var check = check(ProtobufWriterSchemaCheck.WARN);

        assertThat(check.check(TOPIC, header(4), LOCAL)).isNull();
        assertThat(check.check(TOPIC, header(4), LOCAL)).isNull();
        assertThat(calls).hasValue(1);

        registry.put(4L, CHANGED);
        clock.addAndGet(ProtobufWriterSchemaCheck.RETRY_AFTER.toNanos());
        assertThat(check.check(TOPIC, header(4), LOCAL)).isNull();
        assertThat(calls).hasValue(2);
        assertThat(count(ProtobufWriterSchemaCheck.DIFFERENCES_METRIC)).isEqualTo(1);
    }

    @Test
    void readsWithTheLocalSchemaWhenTheProducerSchemaCanNotBeParsed() {
        registry.put(5L, new UnparsableSchemaException("has a group", null));
        final var check = check(ProtobufWriterSchemaCheck.FAIL);

        assertThat(check.check(TOPIC, header(5), LOCAL)).isNull();
    }

    @Test
    void skipsRecordsWithoutASchemaId() {
        final var check = check(ProtobufWriterSchemaCheck.FAIL);

        assertThat(check.check(TOPIC, new ProtobufRecordHeader(null, null, null, List.of(0), 0, 0), LOCAL)).isNull();
        assertThat(calls).hasValue(0);
    }

    @Test
    void checksAgainAfterAnError() {
        final ProtobufWriterSchemas broken = (header, local) -> {
            if (calls.incrementAndGet() == 1) throw new AssertionError("broken");
            return LOCAL;
        };
        final var check = new ProtobufWriterSchemaCheck("protobuf", ProtobufWriterSchemaCheck.FAIL, broken, null, clock::get);
        final var header = header(7);

        assertThatThrownBy(() -> check.check(TOPIC, header, LOCAL)).isInstanceOf(AssertionError.class);
        assertThat(check.check(TOPIC, header, LOCAL)).isNull();
        assertThat(calls).hasValue(2);
    }

    @Test
    void checksEachIdOnceWhenManyThreadsReadIt() throws Exception {
        final var start = new CountDownLatch(1);
        final ProtobufWriterSchemas slow = (header, local) -> {
            calls.incrementAndGet();
            try {
                start.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
            return LOCAL;
        };
        final var check = new ProtobufWriterSchemaCheck("protobuf", ProtobufWriterSchemaCheck.FAIL, slow, null, clock::get);
        final var results = new ArrayList<Object>();
        try (final var pool = Executors.newFixedThreadPool(8)) {
            final var futures = new ArrayList<Future<ProtobufWriterSchemaCheck.Failure>>();
            for (int i = 0; i < 8; i++) futures.add(pool.submit(() -> check.check(TOPIC, header(6), LOCAL)));
            start.countDown();
            for (final var future : futures) results.add(future.get(10, TimeUnit.SECONDS));
        }

        assertThat(results).hasSize(8).containsOnlyNulls();
        assertThat(calls).hasValue(1);
    }
}
