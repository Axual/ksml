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

import io.axual.ksml.exception.ExecutionException;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Map;

/**
 * The records of the state topic {@code <application id>-ksml-state} that this release knows, see the list of keys in
 * {@code developerdocs/ksml-state-topic.md}. Each value is JSON with a format version. A release reads only the keys it
 * knows and ignores the others. For a key it knows, a value that is not valid JSON, has no format version, or has a
 * format version it doesn't know stops the start, and KSML doesn't overwrite the record. A tombstone counts as no
 * record.
 */
final class StateRecords {
    /** The marker of the migration to the repartition topics of KSML 2.0 (AXPD-13074). */
    static final String MARKER_KEY = "migration/2.0-repartition";
    /** The lowest level of KSML that can run the application, against a downgrade. */
    static final String MIN_LEVEL_KEY = "ksml/min-level";
    /** The highest level of {@link #MIN_LEVEL_KEY} that this release supports. */
    static final int SUPPORTED_LEVEL = 1;
    /** The format version of the values that this release writes and reads. */
    static final int FORMAT_VERSION = 1;
    private static final String VERSION = "version";
    private static final JsonMapper MAPPER = JsonMapper.builder().build();

    /**
     * What the records say.
     *
     * @param migrated whether the marker of the migration exists
     */
    record State(boolean migrated) {
    }

    private StateRecords() {
    }

    /**
     * Reads the records that this release knows, and stops the start when it can't read one, or when a later release
     * raised the level above the one this release supports.
     *
     * @param records the records of the topic: the last value of each key, without tombstones
     * @param topic   the name of the topic in the cluster, for messages
     * @return what the records say
     */
    static State of(Map<String, byte[]> records, String topic) {
        final var minLevel = records.get(MIN_LEVEL_KEY);
        if (minLevel != null) checkLevel(read(MIN_LEVEL_KEY, minLevel, topic), topic);
        final var marker = records.get(MARKER_KEY);
        if (marker != null) read(MARKER_KEY, marker, topic);
        return new State(marker != null);
    }

    private static void checkLevel(JsonNode value, String topic) {
        final var level = value.get("level");
        if (level == null || !level.canConvertToInt()) throw unreadable(MIN_LEVEL_KEY, topic, "it has no integer 'level'");
        if (level.asInt() > SUPPORTED_LEVEL) {
            final var ksml = value.hasNonNull("ksml") ? value.get("ksml").asString() : "a later version";
            throw new ExecutionException("This application was changed by KSML " + ksml + " in a way that this version can't handle"
                    + " (record '" + MIN_LEVEL_KEY + "' in topic '" + topic + "' has level " + level.asInt() + ", this version supports level "
                    + SUPPORTED_LEVEL + "). Use KSML " + ksml + " or later.");
        }
    }

    // A value of a key that this release knows: JSON with a format version that it knows
    private static JsonNode read(String key, byte[] bytes, String topic) {
        final JsonNode value;
        try {
            value = MAPPER.readTree(new String(bytes, StandardCharsets.UTF_8));
        } catch (JacksonException e) {
            throw unreadable(key, topic, "it is not valid JSON");
        }
        if (!(value instanceof ObjectNode)) throw unreadable(key, topic, "it is not a JSON object");
        final var version = value.get(VERSION);
        if (version == null || !version.canConvertToInt()) throw unreadable(key, topic, "it has no integer 'version'");
        if (version.asInt() != FORMAT_VERSION) {
            throw new ExecutionException("The record '" + key + "' in topic '" + topic + "' has format version " + version.asInt()
                    + ", which this version of KSML can't read. A later release of KSML wrote it: use that release or a later one."
                    + " KSML doesn't overwrite the record.");
        }
        return value;
    }

    private static ExecutionException unreadable(String key, String topic, String reason) {
        final var example = MARKER_KEY.equals(key) ? " A valid value is for example: " + markerExample() + "." : "";
        return new ExecutionException("KSML can't read the record '" + key + "' in topic '" + topic + "': " + reason + "."
                + " KSML doesn't overwrite the record. Write it again with a valid value, see the guide 'Upgrading to 2.0.0'." + example);
    }

    /**
     * The value of the marker that this release writes.
     *
     * @param ksmlVersion the version of KSML, or empty when it is not known
     * @param time        the time of the write
     * @return the JSON value
     */
    static byte[] markerValue(String ksmlVersion, Instant time) {
        final var value = MAPPER.createObjectNode();
        value.put(VERSION, FORMAT_VERSION);
        value.put("ksml", ksmlVersion == null || ksmlVersion.isBlank() ? "unknown" : ksmlVersion);
        value.put("time", time.truncatedTo(ChronoUnit.SECONDS).toString());
        return MAPPER.writeValueAsString(value).getBytes(StandardCharsets.UTF_8);
    }

    /** A valid value of the marker, as the guide gives it for a marker written by hand. */
    static String markerExample() {
        return "{\"version\": 1, \"ksml\": \"2.0.0\", \"time\": \"2026-12-18T10:00:00Z\"}";
    }
}
