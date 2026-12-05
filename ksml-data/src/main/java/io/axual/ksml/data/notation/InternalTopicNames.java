package io.axual.ksml.data.notation;

/*-
 * ========================LICENSE_START=================================
 * KSML Data Library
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

import java.util.Collection;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

/**
 * The resolved names of the topics that only Kafka Streams and KSML use: repartition topics, changelog topics
 * (also of stores without logging) and the topics of foreign key joins. The runner fills it after it builds the
 * topology and before Kafka Streams starts. Serdes ask it for the topic of each call, because Kafka Streams can use
 * one serde for a user topic and for an internal topic. An empty list means that no topic is internal.
 */
public class InternalTopicNames {
    private final AtomicReference<Set<String>> names = new AtomicReference<>(Set.of());

    /**
     * Replaces the names.
     *
     * @param names the resolved topic names, as Kafka Streams passes them to a serializer
     */
    public void set(Collection<String> names) {
        this.names.set(names != null ? Set.copyOf(names) : Set.of());
    }

    /**
     * @param topic the topic name that a serializer or deserializer gets
     * @return true when the topic is on the list
     */
    public boolean contains(String topic) {
        return topic != null && names.get().contains(topic);
    }

    /**
     * @return the names on the list
     */
    public Set<String> names() {
        return names.get();
    }
}
