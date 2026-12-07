package io.axual.ksml.notation;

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

import io.apicurio.registry.resolver.client.RegistryArtifactReference;
import io.apicurio.registry.resolver.client.RegistryClientFacade;
import io.apicurio.registry.resolver.client.RegistryVersionCoordinates;
import io.apicurio.registry.resolver.config.SchemaResolverConfig;
import io.apicurio.registry.resolver.strategy.ArtifactReference;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * An Apicurio registry in memory. A new schema text of an artifact gets a new version with a new global id and
 * content id, and the references of a schema are kept, as in the real registry.
 */
public class MockApicurioSchemaRegistryClient implements RegistryClientFacade {
    private long lastGlobalId = 0;
    private long lastContentId = 10000;

    private record RegistryEntry(long globalId, long contentId, String artifactId, String version, String schema,
                                 List<RegistryArtifactReference> references) {
        RegistryVersionCoordinates coordinates() {
            return RegistryVersionCoordinates.create(globalId, contentId, null, artifactId, version);
        }
    }

    private final Map<String, List<RegistryEntry>> entriesByArtifactId = new HashMap<>();
    private final Map<Long, RegistryEntry> entryByGlobalId = new HashMap<>();
    private final Map<Long, RegistryEntry> entryByContentId = new HashMap<>();

    public Map<String, String> configs() {
        final var result = new HashMap<String, String>();
        result.putIfAbsent(SchemaResolverConfig.AUTO_REGISTER_ARTIFACT, "true");
        return result;
    }

    /**
     * Returns the schema text of the newest version of an artifact.
     *
     * @param artifactId the artifact id, such as {@code topic-value}
     * @return the schema text, or {@code null} when the artifact does not exist
     */
    public synchronized String latestSchema(String artifactId) {
        final var entry = latest(artifactId);
        return entry != null ? entry.schema : null;
    }

    /**
     * @return the ids of all artifacts, sorted
     */
    public synchronized List<String> artifactIds() {
        return entriesByArtifactId.keySet().stream().sorted().toList();
    }

    /**
     * Returns the references of the newest version of an artifact.
     *
     * @param artifactId the artifact id, such as {@code topic-value}
     * @return the references, empty when there are none
     */
    public synchronized List<RegistryArtifactReference> latestReferences(String artifactId) {
        final var entry = latest(artifactId);
        return entry != null ? entry.references : List.of();
    }

    private RuntimeException error() {
        return new RuntimeException("Not implemented");
    }

    private RegistryEntry latest(String artifactId) {
        final var entries = entriesByArtifactId.get(artifactId);
        return entries != null && !entries.isEmpty() ? entries.getLast() : null;
    }

    private RegistryEntry find(String artifactId, String version) {
        if (version == null || version.equals("latest")) return latest(artifactId);
        return entriesByArtifactId.getOrDefault(artifactId, List.of()).stream()
                .filter(entry -> entry.version.equals(version))
                .findFirst()
                .orElse(null);
    }

    private RegistryEntry findByContent(String artifactId, String schemaString) {
        return entriesByArtifactId.getOrDefault(artifactId, List.of()).stream()
                .filter(entry -> entry.schema.equals(schemaString))
                .findFirst()
                .orElse(null);
    }

    private synchronized RegistryVersionCoordinates registerOrFind(String artifactId, String schemaString, Set<RegistryArtifactReference> references) {
        final var existing = findByContent(artifactId, schemaString);
        if (existing != null) return existing.coordinates();
        final var entries = entriesByArtifactId.computeIfAbsent(artifactId, id -> new ArrayList<>());
        final var entry = new RegistryEntry(++lastGlobalId, ++lastContentId, artifactId, String.valueOf(entries.size() + 1),
                schemaString, references != null ? List.copyOf(references) : List.of());
        entries.add(entry);
        entryByGlobalId.put(entry.globalId, entry);
        entryByContentId.put(entry.contentId, entry);
        return entry.coordinates();
    }

    @Override
    public synchronized String getSchemaByContentId(Long contentId) {
        final var entry = entryByContentId.get(contentId);
        return entry != null ? entry.schema : null;
    }

    @Override
    public synchronized String getSchemaByGlobalId(long globalId, boolean dereferenced) {
        final var entry = entryByGlobalId.get(globalId);
        return entry != null ? entry.schema : null;
    }

    @Override
    public synchronized String getSchemaByGAV(String groupId, String artifactId, String version) {
        final var entry = find(artifactId, version);
        return entry != null ? entry.schema : null;
    }

    @Override
    public String getSchemaByContentHash(String contentHash) {
        throw error();
    }

    @Override
    public synchronized List<RegistryArtifactReference> getReferencesByContentId(long contentId) {
        final var entry = entryByContentId.get(contentId);
        return entry != null ? entry.references : List.of();
    }

    @Override
    public synchronized List<RegistryArtifactReference> getReferencesByGlobalId(long globalId) {
        final var entry = entryByGlobalId.get(globalId);
        return entry != null ? entry.references : List.of();
    }

    @Override
    public synchronized List<RegistryArtifactReference> getReferencesByGAV(String groupId, String artifactId, String version) {
        final var entry = find(artifactId, version);
        return entry != null ? entry.references : List.of();
    }

    @Override
    public List<RegistryArtifactReference> getReferencesByContentHash(String contentHash) {
        return List.of();
    }

    @Override
    public synchronized List<RegistryVersionCoordinates> searchVersionsByContent(String schemaString, String artifactType, ArtifactReference reference, boolean canonical) {
        final var artifactId = reference != null ? reference.getArtifactId() : null;
        if (artifactId == null) return List.of();
        // Without the same text the newest version is found, so a serializer with auto-registration off still works
        final var entry = findByContent(artifactId, schemaString);
        final var result = entry != null ? entry : latest(artifactId);
        return result != null ? List.of(result.coordinates()) : List.of();
    }

    @Override
    public RegistryVersionCoordinates createSchema(String artifactType, String groupId, String artifactId, String version, String autoCreateBehavior, boolean canonical, String schemaString, Set<RegistryArtifactReference> schemaReferences) {
        return registerOrFind(artifactId, schemaString, schemaReferences);
    }

    @Override
    public synchronized RegistryVersionCoordinates getVersionCoordinatesByGAV(String groupId, String artifactId, String version) {
        final var entry = find(artifactId, version);
        return entry != null ? entry.coordinates() : null;
    }

    @Override
    public Object getClient() {
        return null;
    }
}
