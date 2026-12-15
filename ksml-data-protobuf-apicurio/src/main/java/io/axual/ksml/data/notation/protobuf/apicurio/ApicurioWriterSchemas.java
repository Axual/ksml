package io.axual.ksml.data.notation.protobuf.apicurio;

/*-
 * ========================LICENSE_START=================================
 * KSML Data Library - Protobuf Apicurio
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
import io.apicurio.registry.resolver.client.RegistryArtifactReference;
import io.apicurio.registry.resolver.client.RegistryClientFacade;
import io.apicurio.registry.serde.config.IdOption;
import io.apicurio.registry.serde.config.SerdeConfig;
import io.axual.ksml.data.notation.protobuf.ProtoFileParser;
import io.axual.ksml.data.notation.protobuf.ProtobufMessageIndexes;
import io.axual.ksml.data.notation.protobuf.ProtobufRecordHeader;
import io.axual.ksml.data.notation.protobuf.ProtobufWriterSchemas;
import io.axual.ksml.data.notation.protobuf.UnparsableSchemaException;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Fetches the schema of a record from an Apicurio registry, by the content id or the global id in its header.
 */
final class ApicurioWriterSchemas implements ProtobufWriterSchemas {
    // The name of the fetched file when it is parsed. Its imports keep the names of their references.
    static final String MAIN_FILE = "ksml-registered-version.proto";
    static final String DEFAULT_GROUP = "default";
    // An Apicurio 2 producer writes a global id, or an 8-byte id, by default
    private static final String UNKNOWN_ID_HINT = "The id in the record may be a global id or an 8-byte id, for example of an Apicurio 2 producer."
            + " KSML reads only a 4-byte content id in the record value, so the producer must use apicurio.registry.headers.enabled=false,"
            + " apicurio.registry.use-id=contentId and apicurio.registry.id-handler=io.apicurio.registry.serde.Default4ByteIdHandler."
            + " A Confluent client writes a global id when Apicurio runs with apicurio.ccompat.legacy-id-mode.enabled=true";

    private final RegistryClientFacade client;
    private final boolean globalId;

    /**
     * @param client       the guarded registry client
     * @param serdeConfigs the serde settings of the notation, which say whether the header holds a global id
     */
    ApicurioWriterSchemas(RegistryClientFacade client, Map<String, ?> serdeConfigs) {
        this.client = client;
        final var configs = ApicurioProtobufSerdeSupplier.ApicurioProtobufSerde.withDefaults(new HashMap<>(serdeConfigs != null ? serdeConfigs : Map.of()));
        this.globalId = new SerdeConfig(configs).useIdOption() == IdOption.globalId;
    }

    @Override
    public Descriptor message(ProtobufRecordHeader header, String local) {
        final long id = header.schemaId();
        final var files = new HashMap<String, String>();
        files.put(MAIN_FILE, globalId ? client.getSchemaByGlobalId(id, false) : client.getSchemaByContentId(id));
        addReferences(client, files, globalId ? client.getReferencesByGlobalId(id) : client.getReferencesByContentId(id));
        final List<Descriptor> messages;
        final String indexedName;
        try {
            messages = ProtoFileParser.parse(files, MAIN_FILE).getMessageTypes();
            // A Confluent reader finds the message at the indexes in the registered text
            indexedName = header.messageIndexes() != null
                    ? ProtobufMessageIndexes.messageNameAt(ProtobufMessageIndexes.parse(MAIN_FILE, files.get(MAIN_FILE)), header.messageIndexes())
                    : null;
        } catch (RuntimeException e) {
            throw new UnparsableSchemaException("schema id " + id + " can not be parsed: " + e.getMessage(), e);
        }
        final var found = new ArrayList<Descriptor>();
        if (header.messageIndexes() != null) {
            if (indexedName == null) return null;
            findFullName(messages, indexedName, found);
            return found.isEmpty() ? null : found.getFirst();
        }
        // The Apicurio wire format holds only the simple name, also of a nested message
        find(messages, header.messageName(), found);
        return found.stream().filter(m -> m.getFullName().equals(local)).findFirst()
                .orElse(found.isEmpty() ? null : found.getFirst());
    }

    @Override
    public String unknownIdHint() {
        return UNKNOWN_ID_HINT;
    }

    private static void findFullName(List<Descriptor> messages, String fullName, List<Descriptor> found) {
        for (final var message : messages) {
            if (message.getFullName().equals(fullName)) found.add(message);
            findFullName(message.getNestedTypes(), fullName, found);
        }
    }

    private static void find(List<Descriptor> messages, String name, List<Descriptor> found) {
        for (final var message : messages) {
            if (message.getName().equals(name)) found.add(message);
            find(message.getNestedTypes(), name, found);
        }
    }

    /**
     * Adds the files that a schema imports, and the files that they import.
     *
     * @param client     the registry client
     * @param files      the files by import name, to add to
     * @param references the references of a schema
     */
    static void addReferences(RegistryClientFacade client, Map<String, String> files, List<RegistryArtifactReference> references) {
        if (references == null) return;
        for (final var reference : references) {
            if (reference.getName() == null || files.containsKey(reference.getName())) continue;
            final var groupId = reference.getGroupId() != null ? reference.getGroupId() : DEFAULT_GROUP;
            files.put(reference.getName(), client.getSchemaByGAV(groupId, reference.getArtifactId(), reference.getVersion()));
            addReferences(client, files, client.getReferencesByGAV(groupId, reference.getArtifactId(), reference.getVersion()));
        }
    }
}
