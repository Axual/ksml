package io.axual.ksml.data.notation.avro.apicurio;

/*-
 * ========================LICENSE_START=================================
 * KSML Data Library - AVRO Apicurio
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

import io.apicurio.registry.resolver.client.RegistryClientFacade;
import io.apicurio.registry.rest.client.RegistryClient;
import io.apicurio.registry.rest.client.models.HandleReferencesType;
import io.axual.ksml.client.resolving.Resolver;
import io.axual.ksml.data.notation.avro.RemoteSchemaAvroNotation;
import io.axual.ksml.data.notation.vendor.VendorNotationContext;

import java.io.IOException;
import java.nio.charset.StandardCharsets;

/**
 * Apicurio-backed AvroNotation that supports fetching schemas from a schema registry.
 * <p>
 * Extends {@link RemoteSchemaAvroNotation}, providing the Apicurio-specific registry client and fetch.
 */
public class ApicurioAvroNotation extends RemoteSchemaAvroNotation {
    /** Apicurio v3 version expression for the newest version of an artifact. */
    static final String LATEST_VERSION = "branch=latest";

    private final RegistryClientFacade registryClient;
    private final String artifactGroupId;

    /**
     * Construct an AvroNotation with the provided vendor context.
     *
     * @param context         the vendor notation context providing serde supplier, native mapper, and configs
     * @param registryClient  the Apicurio registry client, or null when no registry is configured
     * @param topicResolver   resolves a topic name to the name used on the broker and in the registry
     * @param artifactGroupId the Apicurio group the schemas live in, never null
     */
    public ApicurioAvroNotation(VendorNotationContext context, RegistryClientFacade registryClient, Resolver topicResolver, String artifactGroupId) {
        super(context, topicResolver::resolve);
        this.registryClient = registryClient;
        this.artifactGroupId = artifactGroupId;
    }

    @Override
    protected boolean hasRegistryClient() {
        return registryClient != null;
    }

    @Override
    protected String registryDescription() {
        return "Apicurio registry";
    }

    @Override
    protected String fetchSchemaString(String subject) throws IOException {
        // The v3 client puts group and version in the URL path and rejects null for either, so both
        // must be given here. The v2 client accepted nulls and looked up the latest in the default group.
        final var references = registryClient.getReferencesByGAV(artifactGroupId, subject, LATEST_VERSION);
        if (references == null || references.isEmpty() || !(registryClient.getClient() instanceof RegistryClient client)) {
            return registryClient.getSchemaByGAV(artifactGroupId, subject, LATEST_VERSION);
        }
        // The v3 serializer stores named types (such as an enum) as separate artifacts, which the parser
        // can not look up, so ask the registry for the schema with those types filled in
        try (var content = client.groups().byGroupId(artifactGroupId).artifacts().byArtifactId(subject)
                .versions().byVersionExpression(LATEST_VERSION).content()
                .get(request -> request.queryParameters.references = HandleReferencesType.DEREFERENCE)) {
            return new String(content.readAllBytes(), StandardCharsets.UTF_8);
        }
    }
}
