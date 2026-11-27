package io.axual.ksml.util;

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

import org.apache.kafka.streams.kstream.Named;

// Checks names of processors, stores and internal topics with the rules of Kafka Streams
public final class KafkaNames extends Named {
    // Satisfy compiler with dummy constructor
    private KafkaNames() {
        super("nonsense");
    }

    // Calls the protected validate method in Named, and returns its error, or null when the name is valid
    public static String validationError(String name) {
        try {
            if (name != null) Named.validate(name);
            return null;
        } catch (org.apache.kafka.streams.errors.TopologyException e) {
            return e.getMessage();
        }
    }

    // Kafka treats topic names that differ only in '.' and '_' as colliding
    public static String collisionKey(String name) {
        return name.replace('.', '_');
    }
}
