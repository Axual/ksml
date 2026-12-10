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

import java.util.List;

/**
 * Lists the versions of an Apicurio artifact. The registry client facade has no call for this that reports errors,
 * so KSML calls the registry API itself.
 */
public interface ApicurioVersionLister {
    /**
     * A version of an artifact.
     *
     * @param version   the version
     * @param globalId  the global id of the version
     * @param contentId the content id of the version
     */
    record ListedVersion(String version, long globalId, long contentId) {
    }

    /**
     * @param groupId    the group of the artifact
     * @param artifactId the artifact
     * @return the versions that a serializer may write, newest first
     */
    List<ListedVersion> listVersions(String groupId, String artifactId);
}
