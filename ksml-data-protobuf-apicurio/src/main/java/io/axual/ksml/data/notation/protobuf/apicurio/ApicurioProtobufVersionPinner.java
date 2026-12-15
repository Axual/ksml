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
import com.google.protobuf.DynamicMessage;
import com.microsoft.kiota.ApiException;
import io.apicurio.registry.resolver.client.RegistryClientFacade;
import io.apicurio.registry.resolver.config.SchemaResolverConfig;
import io.apicurio.registry.resolver.strategy.ArtifactReferenceResolverStrategy;
import io.apicurio.registry.resolver.utils.Utils;
import io.apicurio.registry.rest.client.models.ProblemDetails;
import io.apicurio.registry.serde.config.IdOption;
import io.apicurio.registry.serde.config.SerdeConfig;
import io.apicurio.registry.serde.data.SerdeRecord;
import io.apicurio.registry.serde.kafka.data.KafkaSerdeMetadata;
import io.apicurio.registry.serde.protobuf.ProtobufKafkaSerializer;
import io.axual.ksml.data.exception.DataException;
import io.axual.ksml.data.notation.protobuf.ProtoFileParser;
import io.axual.ksml.data.notation.protobuf.ProtobufMessageIndexes;
import io.axual.ksml.data.notation.protobuf.ProtobufVersionPinner;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.Serializer;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Picks the registered version that an Apicurio Protobuf notation writes, when the notation does not register
 * schemas. The versions of the artifact are compared by shape, newest first.
 */
final class ApicurioProtobufVersionPinner extends ProtobufVersionPinner<ApicurioProtobufVersionPinner.Artifact> {
    private static final String MAIN_FILE = ApicurioWriterSchemas.MAIN_FILE;
    private static final String DEFAULT_GROUP = ApicurioWriterSchemas.DEFAULT_GROUP;

    /**
     * An artifact in the registry.
     *
     * @param groupId    the group
     * @param artifactId the artifact
     */
    record Artifact(String groupId, String artifactId) {
    }

    private final RegistryClientFacade client;
    private final ApicurioVersionLister lister;
    private final Map<String, Object> serdeConfigs;
    private final SerdeConfig config;
    private final ArtifactReferenceResolverStrategy<?, Object> strategy;
    private final boolean confluentWireFormat;

    private ApicurioProtobufVersionPinner(String entryName, RegistryClientFacade client, ApicurioVersionLister lister, Map<String, Object> serdeConfigs, boolean confluentWireFormat) {
        super(entryName);
        this.confluentWireFormat = confluentWireFormat;
        this.client = client;
        this.lister = lister;
        this.serdeConfigs = serdeConfigs;
        this.config = new SerdeConfig(serdeConfigs);
        this.strategy = strategy(config);
    }

    /**
     * Returns a picker when the notation writes to artifacts that it does not own.
     *
     * @param entryName    the name of the notation entry
     * @param client       the guarded registry client, or null when no registry is set
     * @param lister       the guarded version lister, or null when the versions can not be listed
     * @param serdeConfigs        the serde settings of the notation
     * @param confluentWireFormat whether the records have message indexes (the Confluent wire format) instead of a type ref
     * @return the picker, or null when the notation registers schemas, or when the settings pick the version
     */
    static ApicurioProtobufVersionPinner create(String entryName, RegistryClientFacade client, ApicurioVersionLister lister, Map<String, ?> serdeConfigs, boolean confluentWireFormat) {
        if (client == null || lister == null || serdeConfigs == null) return null;
        final var configs = ApicurioProtobufWireFormat.withSettings(
                ApicurioProtobufSerdeSupplier.ApicurioProtobufSerde.withDefaults(new HashMap<>(serdeConfigs)), confluentWireFormat);
        // The serializer adds the same default
        configs.putIfAbsent(SchemaResolverConfig.ARTIFACT_RESOLVER_STRATEGY, SerdeConfig.ARTIFACT_RESOLVER_STRATEGY_DEFAULT);
        final var config = new SerdeConfig(configs);
        if (config.autoRegisterArtifact() || config.findLatest() || config.getExplicitArtifactVersion() != null) return null;
        return new ApicurioProtobufVersionPinner(entryName, client, lister, configs, confluentWireFormat);
    }

    @SuppressWarnings("unchecked")
    private static ArtifactReferenceResolverStrategy<?, Object> strategy(SerdeConfig config) {
        final ArtifactReferenceResolverStrategy<?, Object>[] result = new ArtifactReferenceResolverStrategy[1];
        Utils.instantiate(ArtifactReferenceResolverStrategy.class, config.getArtifactResolverStrategy(), s -> result[0] = s);
        return result[0];
    }

    @Override
    protected Artifact subject(String topic, boolean isKey, Descriptor local) {
        // Same as the serializer: the strategy gives the artifact, explicit settings win, no group is "default"
        String groupId = null;
        String artifactId = null;
        if (strategy != null) {
            try {
                final var serdeRecord = new SerdeRecord<Object>(new KafkaSerdeMetadata(topic, isKey, new RecordHeaders()), DynamicMessage.getDefaultInstance(local));
                final var reference = strategy.artifactReference(serdeRecord, null);
                groupId = reference.getGroupId();
                artifactId = reference.getArtifactId();
            } catch (RuntimeException e) {
                if (config.getExplicitArtifactId() == null) {
                    throw new DataException("Can not find the artifact of topic " + topic + ": " + e.getMessage(), e);
                }
            }
        }
        if (config.getExplicitArtifactGroupId() != null) groupId = config.getExplicitArtifactGroupId();
        if (config.getExplicitArtifactId() != null) artifactId = config.getExplicitArtifactId();
        return new Artifact(groupId != null ? groupId : DEFAULT_GROUP, artifactId);
    }

    @Override
    protected String describe(Artifact subject) {
        return "artifact '" + subject.artifactId() + "' in group '" + subject.groupId() + "'";
    }

    @Override
    protected List<RegisteredVersion> versions(Artifact subject) {
        final List<ApicurioVersionLister.ListedVersion> listed;
        try {
            listed = lister.listVersions(subject.groupId(), subject.artifactId());
        } catch (ApiException e) {
            if (e.getResponseStatusCode() == 404) return List.of();
            throw e;
        }
        final var useContentId = config.useIdOption() == IdOption.contentId;
        return listed.stream()
                .map(v -> new RegisteredVersion(v.version(), useContentId ? v.contentId() : v.globalId()))
                .toList();
    }

    @Override
    protected Descriptor message(Artifact subject, RegisteredVersion version, String fullName) {
        final var files = new HashMap<String, String>();
        files.put(MAIN_FILE, client.getSchemaByGAV(subject.groupId(), subject.artifactId(), version.version()));
        ApicurioWriterSchemas.addReferences(client, files, client.getReferencesByGAV(subject.groupId(), subject.artifactId(), version.version()));
        try {
            return findMessage(ProtoFileParser.parse(files, MAIN_FILE).getMessageTypes(), fullName);
        } catch (RuntimeException e) {
            throw new DataException("Version " + version.version() + " of " + describe(subject) + " can not be parsed: " + e.getMessage(), e);
        }
    }

    @Override
    protected String indexMismatch(Artifact subject, RegisteredVersion version, String fullName) {
        if (!confluentWireFormat) return null;
        final var text = client.getSchemaByGAV(subject.groupId(), subject.artifactId(), version.version());
        return ProtobufMessageIndexes.mismatch(ProtobufMessageIndexes.parse(MAIN_FILE, text), fullName);
    }

    @Override
    protected String failureText(Exception error) {
        // The Apicurio client leaves the message empty and puts the answer of the registry in the problem details
        if (error instanceof ApiException apiException && apiException.getResponseStatusCode() > 0
                && (error.getMessage() == null || error.getMessage().isBlank())) {
            final var text = problemText(error);
            return "HTTP " + apiException.getResponseStatusCode() + (text != null ? " (" + text + ")" : "");
        }
        return super.failureText(error);
    }

    @Override
    protected boolean notFound(Exception error) {
        return error instanceof ApiException apiException && apiException.getResponseStatusCode() == 404;
    }

    private static String problemText(Exception error) {
        if (!(error instanceof ProblemDetails problem)) return null;
        return problem.getDetail() != null ? problem.getDetail() : problem.getTitle();
    }

    private static Descriptor findMessage(List<Descriptor> messages, String fullName) {
        for (final var message : messages) {
            if (message.getFullName().equals(fullName)) return message;
            if (fullName.startsWith(message.getFullName() + ".")) {
                final var nested = findMessage(message.getNestedTypes(), fullName);
                if (nested != null) return nested;
            }
        }
        return null;
    }

    @Override
    protected Serializer<Object> createSerializer(Artifact subject, RegisteredVersion version, boolean isKey) {
        final var configs = new HashMap<>(serdeConfigs);
        configs.put(SchemaResolverConfig.EXPLICIT_ARTIFACT_GROUP_ID, subject.groupId());
        configs.put(SchemaResolverConfig.EXPLICIT_ARTIFACT_ID, subject.artifactId());
        configs.put(SchemaResolverConfig.EXPLICIT_ARTIFACT_VERSION, version.version());
        configs.put(SchemaResolverConfig.AUTO_REGISTER_ARTIFACT, false);
        configs.put(SchemaResolverConfig.FIND_LATEST_ARTIFACT, false);
        // The local schema can differ from the registered version in ways that do not change the shape
        configs.put(SerdeConfig.VALIDATION_ENABLED, false);
        final var serializer = new ProtobufKafkaSerializer<>(client);
        serializer.configure(configs, isKey);
        @SuppressWarnings("unchecked") final var result = (Serializer<Object>) (Serializer<?>) serializer;
        return confluentWireFormat ? ApicurioProtobufWireFormat.shortFirstIndex(result) : result;
    }
}
