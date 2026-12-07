package io.axual.ksml.data.notation;

/*-
 * ========================LICENSE_START=================================
 * KSML Data Library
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

/**
 * The names of the notation settings in the runner config. A notation gets them in
 * {@link NotationContext#settings()}, apart from the serde configs.
 */
public final class NotationSettings {
    public static final String WIRE_FORMAT = "wireFormat";
    public static final String EXTRA_FIELDS = "extraFields";
    public static final String WRITER_SCHEMA_CHECK = "writerSchemaCheck";

    private NotationSettings() {
    }
}
