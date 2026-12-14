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
import io.axual.ksml.data.notation.NotationMetrics;
import lombok.extern.slf4j.Slf4j;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongSupplier;

/**
 * Checks the producer's schema of each schema id once, before the first record with that id is read.
 *
 * <p>The check fetches the writer's schema and compares it with the local message ({@link ProtobufWriterSchemaCompare}).
 * With {@code writerSchemaCheck: fail} the records of a schema id with a difference fail; with {@code warn} KSML logs
 * one warning for the id and reads on. Threads that see the same new id wait for the same check. The list of checked
 * ids holds at most {@value #MAX_IDS} ids. An id that the registry does not know, and with {@code warn} an id that
 * could not be checked because the registry could not be reached, is asked again after 5 minutes.</p>
 */
@Slf4j
public final class ProtobufWriterSchemaCheck {
    /**
     * The value of {@code writerSchemaCheck} that only logs a difference.
     */
    public static final String WARN = "warn";
    /**
     * The value of {@code writerSchemaCheck} that fails the records of a schema id with a difference.
     */
    public static final String FAIL = "fail";
    public static final String REASON_WRITER_SCHEMA = "writer-schema";
    /**
     * The counter of schema ids with a difference, with the tag {@code topic}.
     */
    public static final String DIFFERENCES_METRIC = "protobuf_writer_schema_differences";
    /**
     * The counter of schema ids with fields that the local schema does not have, with the tag {@code topic}.
     */
    public static final String NEWER_SCHEMAS_METRIC = "protobuf_newer_schemas";
    static final int MAX_IDS = 10_000;
    static final Duration RETRY_AFTER = Duration.ofMinutes(5);
    private static final long FOREVER = Long.MAX_VALUE;

    /**
     * Why the records of a schema id fail.
     *
     * @param reason the {@code reason} tag of the error counter
     * @param detail the error, without the topic
     */
    public record Failure(String reason, String detail) {
    }

    private record Key(long schemaId, String messageName, List<Integer> messageIndexes, Descriptor local) {
    }

    // A failure of null means that the records are read
    private record Outcome(Failure failure, long expiresAt) {
    }

    private static final class Slot {
        private final CompletableFuture<Outcome> outcome = new CompletableFuture<>();
    }

    private final String entryName;
    private final boolean failOnDifference;
    private final ProtobufWriterSchemas schemas;
    private final NotationMetrics metrics;
    private final LongSupplier clock;
    private final Set<String> warnedNames = ConcurrentHashMap.newKeySet();
    // The checked entries of the map below, read without the lock
    private final Map<Key, Slot> done = new ConcurrentHashMap<>();
    private final Map<Key, Slot> entries = new LinkedHashMap<>(16, 0.75f, true) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<Key, Slot> eldest) {
            if (size() <= MAX_IDS) return false;
            done.remove(eldest.getKey());
            return true;
        }
    };

    /**
     * @param entryName the name of the notation entry, for messages
     * @param mode      the value of {@code writerSchemaCheck}: {@code fail} or {@code warn}
     * @param schemas   the fetcher of the producer's schemas, or null when the notation has no registry
     * @param metrics   the metrics to count in
     */
    public ProtobufWriterSchemaCheck(String entryName, String mode, ProtobufWriterSchemas schemas, NotationMetrics metrics) {
        this(entryName, mode, schemas, metrics, System::nanoTime);
    }

    ProtobufWriterSchemaCheck(String entryName, String mode, ProtobufWriterSchemas schemas, NotationMetrics metrics, LongSupplier clock) {
        this.entryName = entryName;
        this.failOnDifference = !WARN.equals(mode);
        this.schemas = schemas;
        this.metrics = metrics != null ? metrics : NotationMetrics.NONE;
        this.clock = clock;
    }

    /**
     * Returns whether a record with another message name than the stream's message is read, and logs one warning for
     * each name when it is.
     *
     * @param topic the topic of the record
     * @param name  the message name in the header
     * @param local the message of the stream
     * @return true with {@code writerSchemaCheck: warn}
     */
    public boolean readsOtherName(String topic, String name, Descriptor local) {
        if (failOnDifference) return false;
        if (warnedNames.add(local.getFullName() + "/" + name)) {
            log.warn("Notation {}: a record on topic {} has message {}, but the stream reads message {}. KSML reads it with {}, because writerSchemaCheck is warn",
                    entryName, topic, name, local.getName(), local.getFullName());
        }
        return true;
    }

    /**
     * Checks the producer's schema of a record, once for each schema id.
     *
     * @param topic  the topic of the record
     * @param header the header of the record
     * @param local  the message of the stream
     * @return null when the record is read, or why it fails
     * @throws SchemaRegistryUnreachableException with {@code writerSchemaCheck: fail}, when the registry can not be reached
     */
    public Failure check(String topic, ProtobufRecordHeader header, Descriptor local) {
        if (schemas == null || header.schemaId() == null) return null;
        final var key = new Key(header.schemaId(), header.messageName(), header.messageIndexes(), local);
        final var checked = done.get(key);
        if (checked != null && !expired(checked)) return checked.outcome.join().failure();
        final Slot entry;
        final boolean owner;
        synchronized (entries) {
            final var known = entries.get(key);
            owner = known == null || expired(known);
            entry = owner ? new Slot() : known;
            if (owner) entries.put(key, entry);
        }
        if (owner) {
            try {
                entry.outcome.complete(run(topic, header, local));
                synchronized (entries) {
                    if (entries.get(key) == entry) done.put(key, entry);
                }
            } catch (RuntimeException e) {
                // Not kept, so the next record checks again
                synchronized (entries) {
                    entries.remove(key, entry);
                }
                entry.outcome.completeExceptionally(e);
                throw e;
            } finally {
                // An Error must not leave the other threads waiting
                if (!entry.outcome.isDone()) {
                    synchronized (entries) {
                        entries.remove(key, entry);
                    }
                    entry.outcome.completeExceptionally(new IllegalStateException("The check of schema id " + header.schemaId() + " stopped"));
                }
            }
        }
        try {
            return entry.outcome.join().failure();
        } catch (CompletionException e) {
            throw e.getCause() instanceof RuntimeException runtime ? runtime : e;
        }
    }

    private boolean expired(Slot entry) {
        if (!entry.outcome.isDone() || entry.outcome.isCompletedExceptionally()) return false;
        final var expiresAt = entry.outcome.join().expiresAt();
        return expiresAt != FOREVER && expiresAt - clock.getAsLong() <= 0;
    }

    private Outcome run(String topic, ProtobufRecordHeader header, Descriptor local) {
        final var id = header.schemaId();
        final Descriptor writer;
        try {
            writer = schemas.message(header, local.getFullName());
        } catch (RuntimeException e) {
            return fetchFailed(topic, id, e);
        }
        if (writer == null) {
            return difference(topic, id, "the schema has no message " + (header.messageName() != null ? header.messageName() : "with the indexes " + header.messageIndexes())
                    + ", but the stream reads message " + local.getFullName() + withHint());
        }
        final var result = ProtobufWriterSchemaCompare.compare(writer, local);
        if (result.newFields()) {
            log.info("Notation {}: schema id {} on topic {} has fields that the local message {} does not have. KSML keeps them as unknown fields;"
                    + " restart KSML with the new .proto to read them", entryName, id, topic, local.getFullName());
            increment(NEWER_SCHEMAS_METRIC, topic);
        }
        return result.difference() != null ? difference(topic, id, result.difference()) : new Outcome(null, FOREVER);
    }

    private Outcome difference(String topic, long id, String difference) {
        increment(DIFFERENCES_METRIC, topic);
        final var detail = "schema id " + id + " of the producer can not be read exactly with the local schema: " + difference;
        if (failOnDifference) {
            log.error("Notation {}: on topic {}, {}. The records of this schema id fail, because writerSchemaCheck is fail", entryName, topic, detail);
            return forever(new Failure(REASON_WRITER_SCHEMA, detail));
        }
        log.warn("Notation {}: on topic {}, {}. KSML reads on, because writerSchemaCheck is warn", entryName, topic, detail);
        return forever(null);
    }

    private Outcome fetchFailed(String topic, long id, RuntimeException error) {
        final var notFound = RegistryCallGuard.findCause(error, RecordSchemaException.class);
        if (notFound != null) {
            return new Outcome(new Failure(ProtobufSerde.REASON_REGISTRY, notFound.getMessage() + withHint()), later());
        }
        final var unreachable = RegistryCallGuard.findCause(error, SchemaRegistryUnreachableException.class);
        if (unreachable != null) {
            if (failOnDifference) throw unreachable.forTopic(topic);
            log.warn("Notation {}: KSML could not check schema id {} on topic {}, because the schema registry can not be reached: {}"
                    + " KSML reads on without the check and tries again in 5 minutes", entryName, id, topic, unreachable.getMessage());
            return new Outcome(null, later());
        }
        log.warn("Notation {}: KSML can not compare schema id {} on topic {} with the local schema, and reads with the local schema: {}",
                entryName, id, topic, error.getMessage());
        return forever(null);
    }

    private String withHint() {
        final var hint = schemas.unknownIdHint();
        return hint != null ? ". " + hint : "";
    }

    private static Outcome forever(Failure failure) {
        return new Outcome(failure, FOREVER);
    }

    private long later() {
        return clock.getAsLong() + RETRY_AFTER.toNanos();
    }

    private void increment(String metric, String topic) {
        try {
            metrics.increment(metric, Map.of("topic", topic != null && !topic.isBlank() ? topic : ProtobufSerde.NO_TOPIC));
        } catch (RuntimeException e) {
            log.warn("Could not count a Protobuf schema check: {}", e.getMessage());
        }
    }
}
