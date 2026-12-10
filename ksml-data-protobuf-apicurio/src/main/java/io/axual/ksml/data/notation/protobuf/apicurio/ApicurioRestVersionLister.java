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

import io.apicurio.registry.rest.client.RegistryClient;
import io.apicurio.registry.rest.client.models.SearchedVersion;
import io.apicurio.registry.rest.client.models.SortOrder;
import io.apicurio.registry.rest.client.models.VersionSortBy;
import io.apicurio.registry.rest.client.models.VersionState;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/**
 * Lists the versions with the registry API of Apicurio 3.
 */
final class ApicurioRestVersionLister implements ApicurioVersionLister {
    private static final int PAGE_SIZE = 100;
    private final RegistryClient client;

    ApicurioRestVersionLister(RegistryClient client) {
        this.client = client;
    }

    @Override
    public List<ListedVersion> listVersions(String groupId, String artifactId) {
        final var result = new ArrayList<ListedVersion>();
        var offset = 0;
        var more = true;
        while (more) {
            final var start = offset;
            final var page = client.groups().byGroupId(groupId).artifacts().byArtifactId(artifactId).versions().get(config -> {
                config.queryParameters.limit = PAGE_SIZE;
                config.queryParameters.offset = start;
                config.queryParameters.orderby = VersionSortBy.GlobalId;
                config.queryParameters.order = SortOrder.Desc;
            });
            final var versions = page != null && page.getVersions() != null ? page.getVersions() : List.<SearchedVersion>of();
            for (final var version : versions) {
                if (writable(version)) {
                    result.add(new ListedVersion(version.getVersion(), version.getGlobalId(), version.getContentId()));
                }
            }
            offset += versions.size();
            more = versions.size() == PAGE_SIZE && (page.getCount() == null || offset < page.getCount());
        }
        result.sort(Comparator.comparingLong(ListedVersion::globalId).reversed());
        return result;
    }

    // A serializer can not write a disabled version or a draft
    private static boolean writable(SearchedVersion version) {
        return version.getState() != VersionState.DISABLED && version.getState() != VersionState.DRAFT
                && version.getGlobalId() != null && version.getContentId() != null;
    }
}
