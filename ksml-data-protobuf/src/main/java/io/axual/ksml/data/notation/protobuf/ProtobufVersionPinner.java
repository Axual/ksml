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
import io.axual.ksml.data.exception.BaseException;
import io.axual.ksml.data.exception.DataException;
import io.axual.ksml.data.exception.RecordSchemaException;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.serialization.Serializer;

import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongSupplier;

/**
 * Picks the registered schema version that KSML writes to a topic whose schema KSML does not own, because the
 * notation does not register schemas.
 *
 * <p>KSML writes the newest version that has the same shape as the local schema ({@link ProtobufShapeMatch}).
 * Versions that can not be parsed are skipped. A match is kept for the life of the app, so the registry is called once
 * per topic. When no version matches, the registry is asked again after {@link #NO_MATCH_RETRY_MILLIS}, so a version
 * that the owner registers later is used without a restart. A registry that can not be reached is not kept: that
 * error stops KSML.</p>
 *
 * @param <S> the type of the subject, the name under which the registry keeps the versions
 */
@Slf4j
public abstract class ProtobufVersionPinner<S> implements ProtobufVersionPinning {
    /**
     * How long a topic without a matching version fails before the registry is asked again.
     */
    public static final long NO_MATCH_RETRY_MILLIS = 30_000;

    /**
     * A version of a subject in the registry.
     *
     * @param version the version, for messages
     * @param id      the id that the serializer writes in each record
     */
    public record RegisteredVersion(String version, long id) {
    }

    /**
     * The version that KSML writes to a topic.
     *
     * @param subject    the subject in words
     * @param version    the version
     * @param serializer the serializer that writes the id of the version
     */
    public record Pin(String subject, RegisteredVersion version, Serializer<Object> serializer) {
    }

    /**
     * No registered version has the shape of the local schema.
     */
    @SuppressWarnings("java:S110") // a RecordSchemaException, so the error handler decides
    public static final class NoMatchingVersionException extends RecordSchemaException {
        NoMatchingVersionException(String message) {
            super(message);
        }
    }

    private record PinKey(String topic, boolean isKey, Descriptor message) {
    }

    private record SerializerKey(Object subject, long id, boolean isKey) {
    }

    private record NoMatch(String message, long retryAt) {
    }

    private final String entryName;
    private final LongSupplier clock;
    private final Map<PinKey, Object> pins = new ConcurrentHashMap<>();
    private final Map<SerializerKey, Serializer<Object>> serializers = new ConcurrentHashMap<>();

    /**
     * @param entryName the name of the notation entry, for messages
     */
    protected ProtobufVersionPinner(String entryName) {
        this(entryName, System::currentTimeMillis);
    }

    ProtobufVersionPinner(String entryName, LongSupplier clock) {
        this.entryName = entryName;
        this.clock = clock;
    }

    @Override
    public Pin pin(String topic, boolean isKey, Descriptor local) {
        final var key = new PinKey(topic, isKey, local);
        var result = pins.get(key);
        if (result == null || result instanceof NoMatch noMatch && clock.getAsLong() >= noMatch.retryAt()) {
            final var found = find(topic, isKey, local);
            result = pins.compute(key, (_, old) -> old instanceof Pin ? old : found);
        }
        if (result instanceof NoMatch(var message, _)) throw new NoMatchingVersionException(message);
        return (Pin) result;
    }

    private Object find(String topic, boolean isKey, Descriptor local) {
        final var prefix = "Notation " + entryName + " can not write the " + (isKey ? "key" : "value") + " of a record to topic " + topic + ": ";
        final var subject = subject(topic, isKey, local);
        final var found = registryCall(prefix, () -> {
            final var lookedUp = lookup(subject, local);
            return lookedUp != null ? lookedUp : newestMatch(prefix, subject, local);
        });
        if (found instanceof NoMatch) return found;
        final var version = (RegisteredVersion) found;
        final var mismatch = (String) registryCall(prefix, () -> indexMismatch(subject, version, local.getFullName()));
        if (mismatch != null) {
            throw new DataException(prefix + "in version " + version.version() + " (schema id " + version.id() + ") of "
                    + describe(subject) + ", " + mismatch);
        }
        log.info("Notation {} writes the {} of topic {} with version {} (schema id {}) of {}",
                entryName, isKey ? "key" : "value", topic, version.version(), version.id(), describe(subject));
        final var serializer = serializers.computeIfAbsent(new SerializerKey(subject, version.id(), isKey),
                k -> createSerializer(subject, version, isKey));
        return new Pin(describe(subject), version, serializer);
    }

    private Object newestMatch(String prefix, S subject, Descriptor local) throws Exception {
        final var versions = versions(subject);
        if (versions.isEmpty()) {
            return noMatch(prefix + describe(subject) + " has no schema versions in the registry. Register the schema of message "
                    + local.getFullName() + ", or let the notation register schemas");
        }
        String firstDifference = null;
        for (final var version : versions) {
            final var read = read(subject, version, local.getFullName());
            if (read == null) continue;
            final var registered = read.message();
            final var difference = registered != null
                    ? ProtobufShapeMatch.firstDifference(local, registered)
                    : "it has no message " + local.getFullName() + " in its main schema, and the subject must hold the file that declares the message ("
                    + local.getFile().getName() + ")";
            if (difference == null) return version;
            if (firstDifference == null) firstDifference = "in version " + version.version() + ", " + difference;
        }
        return noMatch(prefix + "no version of " + describe(subject) + " has the shape of message " + local.getFullName()
                + (firstDifference != null ? ". The newest difference: " + firstDifference : ", because no version can be read")
                + ". Register the local schema as a new version, or change the local schema to match a registered version");
    }

    private record ReadVersion(Descriptor message) {
    }

    // Returns null when KSML skips the version
    private ReadVersion read(S subject, RegisteredVersion version, String fullName) throws Exception {
        try {
            return new ReadVersion(message(subject, version, fullName));
        } catch (DataException e) {
            log.warn("Notation {} skips version {} of {}, because it can not be parsed: {}", entryName, version.version(), describe(subject), e.getMessage());
            return null;
        } catch (BaseException e) {
            throw e;
        } catch (Exception e) {
            if (!notFound(e)) throw e;
            log.warn("Notation {} skips version {} of {}, because the registry does not have it or a schema it imports: {}",
                    entryName, version.version(), describe(subject), failureText(e));
            return null;
        }
    }

    private NoMatch noMatch(String message) {
        return new NoMatch(message, clock.getAsLong() + NO_MATCH_RETRY_MILLIS);
    }

    private Object registryCall(String prefix, Callable<Object> call) {
        try {
            return call.call();
        } catch (BaseException e) {
            throw e;
        } catch (Exception e) {
            throw new DataException(prefix + "the schema registry call failed: " + failureText(e), e);
        }
    }

    /**
     * @param error the error of a failed registry call
     * @return the error in words: the first message in its cause chain, or the class name when no cause has one
     */
    protected String failureText(Exception error) {
        Throwable cause = error;
        for (var depth = 0; cause != null && depth < 32; depth++) {
            if (cause.getMessage() != null && !cause.getMessage().isBlank()) return cause.getMessage();
            cause = cause.getCause();
        }
        return error.getClass().getSimpleName();
    }

    /**
     * @param error the error of a registry call that read one version
     * @return whether the registry answered HTTP 404, so that KSML skips the version
     */
    protected boolean notFound(Exception error) {
        return false;
    }

    /**
     * @param topic the resolved name of the topic
     * @param isKey whether the record key is written
     * @param local the message of the local schema
     * @return the subject of the topic, as the serializer computes it
     */
    protected abstract S subject(String topic, boolean isKey, Descriptor local);

    /**
     * @param subject a subject
     * @return the subject in words, for example "subject 'orders-value'"
     */
    protected abstract String describe(S subject);

    /**
     * Looks up the local schema in the registry before the versions are compared. The default does no lookup.
     *
     * @param subject the subject
     * @param local   the message of the local schema
     * @return the found version, or null to compare the versions
     * @throws Exception when the call fails
     */
    @SuppressWarnings("java:S112") // the Apicurio and Confluent clients throw checked exceptions
    protected RegisteredVersion lookup(S subject, Descriptor local) throws Exception {
        return null;
    }

    /**
     * Checks the message indexes of the Confluent wire format, once for each topic. The default does no check.
     *
     * @param subject  the subject
     * @param version  the version that KSML writes
     * @param fullName the full name of the message
     * @return null when a reader finds the message at the indexes that the serializer writes, otherwise the problem
     * @throws Exception when the call fails
     */
    @SuppressWarnings("java:S112")
    protected String indexMismatch(S subject, RegisteredVersion version, String fullName) throws Exception {
        return null;
    }

    /**
     * @param subject the subject
     * @return the versions that a serializer may write, newest first; empty when the subject is unknown
     * @throws Exception when the call fails
     */
    @SuppressWarnings("java:S112")
    protected abstract List<RegisteredVersion> versions(S subject) throws Exception;

    /**
     * Fetches and parses a version.
     *
     * @param subject  the subject
     * @param version  the version
     * @param fullName the full name of the message to find
     * @return the message, or null when the version does not have it
     * @throws DataException when the version can not be parsed
     * @throws Exception     when the call fails
     */
    @SuppressWarnings("java:S112")
    protected abstract Descriptor message(S subject, RegisteredVersion version, String fullName) throws Exception;

    /**
     * @param subject the subject
     * @param version the version to write
     * @param isKey   whether the serializer writes record keys
     * @return a configured serializer that writes the id of the version
     */
    protected abstract Serializer<Object> createSerializer(S subject, RegisteredVersion version, boolean isKey);
}
