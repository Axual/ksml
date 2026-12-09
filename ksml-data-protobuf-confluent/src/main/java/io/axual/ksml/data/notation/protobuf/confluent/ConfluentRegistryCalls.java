package io.axual.ksml.data.notation.protobuf.confluent;

/*-
 * ========================LICENSE_START=================================
 * KSML Data Library - Protobuf Confluent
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

import io.axual.ksml.data.notation.protobuf.RegistryCallGuard;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;

import java.lang.reflect.Method;
import java.util.Set;

/**
 * Names the calls of the Confluent registry client for {@link RegistryCallGuard}.
 */
final class ConfluentRegistryCalls implements RegistryCallGuard.Client {
    // Methods that work on the local cache or configuration only
    private static final Set<String> LOCAL = Set.of(
            "parseSchema", "parseSchemaOrElseThrow", "getSchemaProviders", "tenant", "reset", "close", "getTimeSinceLastCheck");

    @Override
    public int httpStatus(Throwable error) {
        return error instanceof RestClientException restError ? restError.getStatus() : 0;
    }

    @Override
    public boolean fetchesById(Method method) {
        return switch (method.getName()) {
            case "getSchemaById", "getSchemaBySubjectAndId", "getSchemaEntityBySubjectAndId", "getBySubjectAndId", "getById" -> true;
            default -> false;
        };
    }

    @Override
    public String describe(Method method, Object[] args) {
        final var name = method.getName();
        if (LOCAL.contains(name)) return null;
        final var subject = args != null && args.length > 0 && args[0] instanceof String s ? " of subject '" + s + "'" : "";
        return switch (name) {
            case "getSchemaById", "getById" -> "fetched schema id " + args[0];
            case "getSchemaBySubjectAndId", "getSchemaEntityBySubjectAndId", "getBySubjectAndId" -> "fetched schema id " + args[1] + subject;
            case "register" -> "registered a schema" + subject;
            case "getId", "getVersion" -> "looked up the schema id" + subject;
            case "getLatestSchemaMetadata", "getLatestWithMetadata" -> "fetched the latest schema" + subject;
            case "getSchemaMetadata" -> "fetched a schema version" + subject;
            case "getAssociationsByResourceName" -> "looked up the subject of the topic";
            default -> "called " + name + subject;
        };
    }
}
