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

import com.microsoft.kiota.ApiException;
import io.apicurio.registry.resolver.strategy.ArtifactReference;
import io.axual.ksml.data.notation.protobuf.RegistryCallGuard;

import java.lang.reflect.Method;
import java.util.Set;

/**
 * Names the calls of the Apicurio registry client for {@link RegistryCallGuard}.
 */
final class ApicurioRegistryCalls implements RegistryCallGuard.Client {
    private static final Set<String> FETCH_BY_ID = Set.of(
            "getSchemaByContentId", "getSchemaByGlobalId", "getSchemaByContentHash",
            "getReferencesByContentId", "getReferencesByGlobalId", "getReferencesByContentHash");

    @Override
    public int httpStatus(Throwable error) {
        return error instanceof ApiException apiException ? apiException.getResponseStatusCode() : 0;
    }

    @Override
    public boolean fetchesById(Method method) {
        return FETCH_BY_ID.contains(method.getName());
    }

    @Override
    public String describe(Method method, Object[] args) {
        return switch (method.getName()) {
            case "getClient" -> null;
            case "getSchemaByContentId", "getReferencesByContentId" -> "fetched the schema with content id " + args[0];
            case "getSchemaByGlobalId", "getReferencesByGlobalId" -> "fetched schema id " + args[0];
            case "getSchemaByContentHash", "getReferencesByContentHash" -> "fetched the schema with content hash " + args[0];
            case "getSchemaByGAV", "getReferencesByGAV", "getVersionCoordinatesByGAV" ->
                    "fetched version " + args[2] + " of " + artifact(args[1]);
            case "searchVersionsByContent" ->
                    "looked up the schema of " + (args[2] instanceof ArtifactReference reference ? artifact(reference.getArtifactId()) : "a record");
            case "createSchema" -> "registered a schema for " + artifact(args[2]);
            case "getContractRuleset", "getVersionContractRuleset" -> "fetched the rules of " + artifact(args[1]);
            case "getArtifactVersions", "listVersions" -> "fetched the versions of " + artifact(args[1]);
            default -> "called " + method.getName();
        };
    }

    private static String artifact(Object artifactId) {
        return "artifact '" + artifactId + "'";
    }
}
