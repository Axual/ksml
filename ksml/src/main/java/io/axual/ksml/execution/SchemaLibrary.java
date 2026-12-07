package io.axual.ksml.execution;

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

import io.axual.ksml.data.exception.SchemaException;
import io.axual.ksml.data.notation.Notation;
import io.axual.ksml.data.schema.DataSchema;
import io.axual.ksml.data.schema.NamedSchema;
import io.axual.ksml.exception.ExecutionException;
import io.axual.ksml.schema.SchemaLoader;
import lombok.extern.slf4j.Slf4j;

import java.util.Map;
import java.util.TreeMap;

@Slf4j
public class SchemaLibrary {
    private final Map<String, Map<String, NamedSchema>> schemas = new TreeMap<>();
    private String schemaDirectory = "";

    /**
     * Sets the folder to load schemas from. The schemas loaded from another folder are forgotten, so that a schema
     * with the same name is loaded again from the new folder.
     *
     * @param schemaDirectory the folder with the schema files
     */
    public void schemaDirectory(String schemaDirectory) {
        if (!schemaDirectory.equals(this.schemaDirectory)) schemas.clear();
        this.schemaDirectory = schemaDirectory;
    }

    public DataSchema getSchema(String schemaName, boolean allowNull) {
        // Look up the schema in the list of already loaded schemas. The process goes alphabetically, so any AVRO
        // schema automatically overrules any CSV schema with the same name. This process only applies for schema
        // types returned from Python. Any other schema references should know its notation and therefore those
        // lookups should not go through this method.
        for (var notationSchemas : schemas.entrySet()) {
            var notationSchema = notationSchemas.getValue().get(schemaName);
            if (notationSchema != null) return notationSchema;
        }

        if (!allowNull) {
            throw new ExecutionException("Unknown schema: " + schemaName);
        }
        return null;
    }

    public DataSchema getSchema(Notation notation, String schemaName, boolean allowNull) {
        final var cacheKey = cacheKey(notation);
        var notationSchemas = schemas.get(cacheKey);
        if (notationSchemas != null) {
            var schema = notationSchemas.get(schemaName);
            if (schema != null) return schema;
        }

        final var lookup = notation.schemaLookup();
        if (lookup != null) {
            final var schema = lookup.resolve(schemaDirectory, schemaName);
            if (schema != null) {
                if (schema instanceof NamedSchema ns) {
                    schemas.computeIfAbsent(cacheKey, k -> new TreeMap<>()).put(schemaName, ns);
                }
                return schema;
            }
        }

        // A notation without a parser, such as Protobuf, loads its schemas only through its lookup
        final var schemaStr = notation.schemaParser() != null
                ? new SchemaLoader(notation.name(), schemaDirectory, notation.filenameExtension()).load(schemaName)
                : null;
        if (schemaStr != null) {
            final var schema = notation.schemaParser().parse(schemaName + notation.filenameExtension(), schemaName, schemaStr);
            if (schema instanceof NamedSchema ns) {
                if (notationSchemas == null) {
                    notationSchemas = new TreeMap<>();
                    schemas.put(cacheKey, notationSchemas);
                }
                notationSchemas.put(schemaName, ns);
            }
            if (schema != null) return schema;
        }

        if (allowNull) return null;
        throw new SchemaException("Can not load schema: notation=" + (notation.name() != null ? notation.name() : "null") + ", schema=" + schemaName);
    }

    /**
     * Gets a schema from the cache or fetches it from a remote schema registry.
     * The fetched schema is cached using the subject name for subsequent lookups.
     *
     * @param notation the notation to use for fetching
     * @param topic    the Kafka topic name
     * @param isKey    whether we want the key schema (true) of the value schema (false)
     * @return the fetched and cached DataSchema
     * @throws SchemaException if the schema cannot be fetched
     */
    public DataSchema getOrFetchRemoteSchema(Notation notation, String topic, boolean isKey) {
        final var subject = topic + (isKey ? "-key" : "-value");
        final var cacheKey = cacheKey(notation);
        final var notationSchemas = schemas.get(cacheKey);
        if (notationSchemas != null) {
            var schema = notationSchemas.get(subject);
            if (schema != null) {
                log.debug("Using cached remote schema for subject '{}'", subject);
                return schema;
            }
        }

        final var schema = notation.fetchRemoteSchema(topic, isKey);
        if (schema instanceof NamedSchema ns) {
            if (notationSchemas == null) schemas.put(cacheKey, new TreeMap<>());
            schemas.get(cacheKey).put(subject, ns);
        }
        return schema;
    }

    // Two notation entries of the same type can use two registries, so each entry gets its own cache
    private static String cacheKey(Notation notation) {
        return notation.entryName() != null ? notation.entryName() : notation.name();
    }
}
