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

import io.axual.ksml.data.notation.NotationMetrics;
import lombok.extern.slf4j.Slf4j;

import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

/**
 * Logs and counts the fields that KSML drops with {@code extraFields: drop}, because the target message does not
 * have them. Each pattern (message and fields) is logged once, then at most once a minute with the number of records
 * since the last line. The counter has no field names, so data with many patterns can not make many counters.
 */
@Slf4j
final class ProtobufDroppedExtraFields {
    static final String REASON = "extra-field";
    private final String entryName;
    private final NotationMetrics metrics;
    private final ProtobufPatternLog patternLog;

    ProtobufDroppedExtraFields(String entryName, NotationMetrics metrics) {
        this(entryName, metrics, System::nanoTime, log::warn);
    }

    ProtobufDroppedExtraFields(String entryName, NotationMetrics metrics, LongSupplier clock, Consumer<String> warnings) {
        this.entryName = entryName;
        this.metrics = metrics != null ? metrics : NotationMetrics.NONE;
        this.patternLog = new ProtobufPatternLog(clock, warnings);
    }

    /**
     * Logs and counts the fields that one record lost.
     *
     * @param message the full name of the target message
     * @param fields  the paths of the dropped fields
     */
    void report(String message, List<String> fields) {
        try {
            metrics.increment(ProtobufLostUnknownFields.METRIC, Map.of("target", message, "notation", entryName, "reason", REASON));
        } catch (RuntimeException e) {
            log.warn("Could not count the dropped fields of Protobuf message {}: {}", message, e.getMessage());
        }
        patternLog.log(message + "\n" + fields, since -> since == 0
                ? "Notation %s dropped the fields %s, because Protobuf message %s does not have them (extraFields: drop)"
                .formatted(entryName, fields, message)
                : "Notation %s dropped the fields %s of Protobuf message %s, %d times since the last line"
                .formatted(entryName, fields, message, since));
    }
}
