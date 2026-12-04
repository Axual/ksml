package io.axual.ksml.stream;

/*-
 * ========================LICENSE_START=================================
 * KSML
 * %%
 * Copyright (C) 2021 - 2023 Axual B.V.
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


import io.axual.ksml.generator.StreamDataType;
import io.axual.ksml.generator.TopologyBuildContext;
import io.axual.ksml.operation.StreamOperation;
import org.apache.kafka.streams.kstream.SessionWindowedCogroupedKStream;

import java.time.Duration;

public class SessionWindowedCogroupedKStreamWrapper extends BaseStreamWrapper {
    public final SessionWindowedCogroupedKStream<Object, Object> sessionWindowedCogroupedKStream;
    // Source cogroup. Kafka Streams shares its grouped streams with this window
    public final CogroupedKStreamWrapper source;
    // The retention of the store that Kafka Streams builds for these sessions, for a declared store without one
    public final Duration retention;

    public SessionWindowedCogroupedKStreamWrapper(SessionWindowedCogroupedKStream<Object, Object> sessionWindowedCogroupedKStream, CogroupedKStreamWrapper source, Duration retention, StreamDataType key, StreamDataType value) {
        super("SessionWindowedCogroupedStream", key, value);
        this.sessionWindowedCogroupedKStream = sessionWindowedCogroupedKStream;
        this.source = source;
        this.retention = retention;
    }

    @Override
    public StreamWrapper apply(StreamOperation operation, TopologyBuildContext context) {
        return operation.apply(this, context);
    }
}
