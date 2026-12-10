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
import io.apicurio.registry.rest.client.groups.item.artifacts.item.versions.VersionsRequestBuilder;
import io.apicurio.registry.rest.client.models.SearchedVersion;
import io.apicurio.registry.rest.client.models.SortOrder;
import io.apicurio.registry.rest.client.models.VersionSearchResults;
import io.apicurio.registry.rest.client.models.VersionSortBy;
import io.apicurio.registry.rest.client.models.VersionState;
import io.axual.ksml.data.notation.protobuf.apicurio.ApicurioVersionLister.ListedVersion;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.function.Consumer;
import java.util.stream.LongStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class ApicurioRestVersionListerTest {
    private static final String GROUP = "sensors-group";
    private static final String ARTIFACT = "sensors-value";

    // A registry that returns the versions in pages, newest global id first, as the lister asks for
    private static final class FakeRegistry {
        private final List<SearchedVersion> versions;
        private final boolean withCount;
        private final List<Integer> offsets = new ArrayList<>();
        private final RegistryClient client = mock(RegistryClient.class, RETURNS_DEEP_STUBS);

        @SuppressWarnings("unchecked")
        private FakeRegistry(List<SearchedVersion> versions, boolean withCount) {
            this.versions = versions.stream().sorted(Comparator.comparing(SearchedVersion::getGlobalId).reversed()).toList();
            this.withCount = withCount;
            final var builder = mock(VersionsRequestBuilder.class);
            when(client.groups().byGroupId(GROUP).artifacts().byArtifactId(ARTIFACT).versions()).thenReturn(builder);
            when(builder.get(any(Consumer.class))).thenAnswer(call -> {
                final var config = builder.new GetRequestConfiguration();
                config.queryParameters = builder.new GetQueryParameters();
                ((Consumer<VersionsRequestBuilder.GetRequestConfiguration>) call.getArgument(0)).accept(config);
                return page(config.queryParameters);
            });
        }

        private VersionSearchResults page(VersionsRequestBuilder.GetQueryParameters query) {
            assertThat(query.orderby).isEqualTo(VersionSortBy.GlobalId);
            assertThat(query.order).isEqualTo(SortOrder.Desc);
            offsets.add(query.offset);
            final var result = new VersionSearchResults();
            final var from = Math.min(query.offset, versions.size());
            result.setVersions(versions.subList(from, Math.min(from + query.limit, versions.size())));
            if (withCount) result.setCount(versions.size());
            return result;
        }
    }

    private static SearchedVersion version(long globalId, VersionState state) {
        final var version = new SearchedVersion();
        version.setVersion(String.valueOf(globalId));
        version.setGlobalId(globalId);
        version.setContentId(globalId + 1000);
        version.setState(state);
        return version;
    }

    @Test
    void listsTheWritableVersionsOfAllPagesNewestFirst() {
        final var versions = LongStream.rangeClosed(1, 102).mapToObj(id -> version(id, switch ((int) id) {
            case 2 -> VersionState.DISABLED;
            case 50 -> VersionState.DRAFT;
            case 30 -> VersionState.DEPRECATED;
            default -> VersionState.ENABLED;
        })).toList();
        final var registry = new FakeRegistry(versions, true);

        final var listed = new ApicurioRestVersionLister(registry.client).listVersions(GROUP, ARTIFACT);

        assertThat(registry.offsets).containsExactly(0, 100);
        assertThat(listed)
                .hasSize(100)
                .startsWith(new ListedVersion("102", 102, 1102))
                .endsWith(new ListedVersion("1", 1, 1001))
                .extracting(ListedVersion::globalId)
                .doesNotContain(2L, 50L)
                .contains(30L)
                .isSortedAccordingTo(Comparator.reverseOrder());
    }

    @Test
    void asksForTheNextPageWhenTheRegistryGivesNoCount() {
        final var versions = LongStream.rangeClosed(1, 100).mapToObj(id -> version(id, VersionState.ENABLED)).toList();
        final var registry = new FakeRegistry(versions, false);

        final var listed = new ApicurioRestVersionLister(registry.client).listVersions(GROUP, ARTIFACT);

        assertThat(registry.offsets).containsExactly(0, 100);
        assertThat(listed).hasSize(100);
    }

    @Test
    void skipsVersionsWithoutIds() {
        final var withoutContentId = version(2, VersionState.ENABLED);
        withoutContentId.setContentId(null);
        final var registry = new FakeRegistry(List.of(version(1, VersionState.ENABLED), withoutContentId), true);

        final var listed = new ApicurioRestVersionLister(registry.client).listVersions(GROUP, ARTIFACT);

        assertThat(registry.offsets).containsExactly(0);
        assertThat(listed).containsExactly(new ListedVersion("1", 1, 1001));
    }
}
