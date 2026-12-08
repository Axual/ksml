package io.axual.ksml.rest.server;

/*-
 * ========================LICENSE_START=================================
 * KSML Queryable State Store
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

import com.google.protobuf.DynamicMessage;
import com.google.protobuf.UnknownFieldSet;
import io.axual.ksml.data.notation.protobuf.ProtoFileParser;
import io.axual.ksml.data.notation.protobuf.ProtobufDescriptorSchemaMapper;
import io.axual.ksml.data.notation.protobuf.ProtobufMessageMapper;
import io.axual.ksml.data.object.DataObject;
import jakarta.ws.rs.client.ClientBuilder;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.state.HostInfo;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

/**
 * Records what the REST API shows for a store value that came from a Protobuf record, so a change of that output is
 * seen: a {@code uint64} above 2^63 - 1 and a field that the local schema does not have.
 */
@ExtendWith(MockitoExtension.class)
class ProtobufStoreValueTest {
    private static final String PROTO = """
            syntax = "proto3";
            package query;

            message Reading {
              string id = 1;
              uint64 total = 2;
            }
            """;

    @Mock
    private KsmlQuerier querier;
    @Mock
    private ReadOnlyKeyValueStore<Object, Object> store;
    @Mock
    private KeyValueIterator<Object, Object> iterator;

    @AfterEach
    void clearGlobalState() {
        GlobalState.INSTANCE.set(null, null);
    }

    @Test
    @DisplayName("A Protobuf store value with a large uint64 and an unknown field, as the REST API shows it")
    void protobufStoreValue() {
        final var descriptor = ProtoFileParser.parse(Map.of("reading.proto", PROTO), "reading.proto").findMessageTypeByName("Reading");
        final var message = DynamicMessage.newBuilder(descriptor)
                .setField(descriptor.findFieldByName("id"), "r1")
                .setField(descriptor.findFieldByName("total"), -1L)
                .setUnknownFields(UnknownFieldSet.newBuilder()
                        .addField(9, UnknownFieldSet.Field.newBuilder().addVarint(7).build())
                        .build())
                .build();
        final DataObject value = new ProtobufMessageMapper().toDataObject(message, new ProtobufDescriptorSchemaMapper().toDataSchema(descriptor));
        when(querier.store(any())).thenReturn(store);
        when(store.all()).thenReturn(iterator);
        when(iterator.hasNext()).thenReturn(true, false);
        when(iterator.next()).thenReturn(KeyValue.pair("k", value));

        try (var server = new RestServer(new HostInfo("localhost", 0));
             var client = ClientBuilder.newClient()) {
            server.initGlobalQuerier(querier);
            server.start();
            final var body = client.target("http://localhost:" + server.boundPort() + "/state/keyValue/readings/local/all")
                    .request()
                    .get(String.class);

            // AXPD-13014: the REST API shows no key and no value. Its fix decides the output for this value.
            assertThat(body).isEqualToIgnoringWhitespace("[{}]");
        }
    }
}
