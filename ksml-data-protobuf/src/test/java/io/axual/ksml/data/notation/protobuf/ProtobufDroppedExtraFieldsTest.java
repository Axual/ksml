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

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

class ProtobufDroppedExtraFieldsTest {
    private final AtomicLong clock = new AtomicLong();
    private final List<String> warnings = new ArrayList<>();
    private final List<Map<String, String>> counted = new ArrayList<>();
    private final ProtobufDroppedExtraFields dropped = new ProtobufDroppedExtraFields("lenient",
            (name, tags) -> counted.add(tags), clock::get, warnings::add);

    @Test
    void logsEachPatternOnceThenOnceAMinuteWithTheCount() {
        for (int i = 0; i < 3; i++) dropped.report("shop.Order", List.of("cnt"));
        dropped.report("shop.Order", List.of("cnt", "note"));
        clock.addAndGet(ProtobufPatternLog.LOG_INTERVAL);
        dropped.report("shop.Order", List.of("cnt"));

        assertThat(warnings).containsExactly(
                "Notation lenient dropped the fields [cnt], because Protobuf message shop.Order does not have them (extraFields: drop)",
                "Notation lenient dropped the fields [cnt, note], because Protobuf message shop.Order does not have them (extraFields: drop)",
                "Notation lenient dropped the fields [cnt] of Protobuf message shop.Order, 3 times since the last line");
        assertThat(counted).hasSize(5).containsOnly(Map.of("target", "shop.Order", "notation", "lenient", "reason", "extra-field"));
    }

    @Test
    void keepsAtMostTheMaximumNumberOfPatterns() {
        for (int i = 0; i <= ProtobufPatternLog.MAX_PATTERNS; i++) dropped.report("shop.Order", List.of("f" + i));
        warnings.clear();

        dropped.report("shop.Order", List.of("f0"));

        assertThat(warnings).singleElement().asString().startsWith("Notation lenient dropped the fields [f0], because");
    }
}
