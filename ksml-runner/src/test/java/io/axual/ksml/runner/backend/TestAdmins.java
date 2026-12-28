package io.axual.ksml.runner.backend;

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

import io.axual.ksml.client.admin.ResolvingListTopicsResult;
import io.axual.ksml.client.resolving.ResolvingClientConfig;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ListTopicsResult;
import org.apache.kafka.clients.admin.TopicListing;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.internals.AutoOffsetResetStrategy;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.streams.StreamsConfig;

import java.time.Duration;
import java.util.Collection;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Admin clients for the startup checks of the runner, which list the topics of the cluster. */
final class TestAdmins {
    private TestAdmins() {
    }

    // The clients of the startup checks with the given admin clients, a consumer and a producer that need no broker,
    // and a deadline that leaves the checks enough time
    static StartupChecks.Setup setup(Function<StreamsConfig, Admin> admins) {
        return new StartupChecks.Setup(admins,
                _ -> new MockConsumer<>(AutoOffsetResetStrategy.NONE.name()),
                _ -> new MockProducer<>(true, null, new ByteArraySerializer(), new ByteArraySerializer()),
                () -> StartupDeadline.in(Duration.ofSeconds(30)));
    }

    // An admin client of a cluster with the given topics
    static Function<StreamsConfig, Admin> withTopics(Collection<String> topics) {
        return _ -> {
            final var admin = mock(Admin.class);
            final var result = mock(ListTopicsResult.class);
            when(result.names()).thenReturn(KafkaFuture.completedFuture(Set.copyOf(topics)));
            when(admin.listTopics()).thenReturn(result);
            return admin;
        };
    }

    // An admin client of a cluster with the given topics, which removes the prefix of the topic pattern from them as
    // the ResolvingAdmin of the client supplier does. KafkaStreamsRunnerTest checks that createAdmin makes that one.
    static Function<StreamsConfig, Admin> withPatternTopics(Collection<String> topics) {
        return config -> {
            final var resolver = new ResolvingClientConfig(config.getAdminConfigs("test")).topicResolver();
            final var listings = topics.stream()
                    .collect(Collectors.toMap(topic -> topic, topic -> new TopicListing(topic, Uuid.randomUuid(), false)));
            final var admin = mock(Admin.class);
            final var result = new ResolvingListTopicsResult(KafkaFuture.completedFuture(listings), resolver);
            when(admin.listTopics()).thenReturn(result);
            return admin;
        };
    }

    // An admin client of a cluster without topics
    static Function<StreamsConfig, Admin> withoutTopics() {
        return withTopics(Set.of());
    }
}
