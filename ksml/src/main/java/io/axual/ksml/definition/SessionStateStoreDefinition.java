package io.axual.ksml.definition;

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

import io.axual.ksml.store.StoreType;
import io.axual.ksml.type.UserType;
import lombok.EqualsAndHashCode;
import lombok.Getter;

import java.time.Duration;

@Getter
@EqualsAndHashCode
public class SessionStateStoreDefinition extends StateStoreDefinition {
    private final Duration retention;

    public SessionStateStoreDefinition(String name, Boolean persistent, Boolean timestamped, Duration retention, UserType keyType, UserType valueType, Boolean caching, Boolean logging) {
        this(name, persistent, timestamped, retention, keyType, valueType, caching, logging, false);
    }

    public SessionStateStoreDefinition(String name, Boolean persistent, Boolean timestamped, Duration retention, UserType keyType, UserType valueType, Boolean caching, Boolean logging, boolean generatedName) {
        this(name, persistent, timestamped, retention, keyType, valueType, caching, logging, generatedName, null);
    }

    public SessionStateStoreDefinition(String name, Boolean persistent, Boolean timestamped, Duration retention, UserType keyType, UserType valueType, Boolean caching, Boolean logging, boolean generatedName, String ksml1Name) {
        super(StoreType.SESSION_STORE, name, persistent, timestamped, keyType, valueType, caching, logging, generatedName, ksml1Name);
        this.retention = retention != null ? retention : Duration.ZERO;
    }

    // This store with the given retention where it declares none
    public SessionStateStoreDefinition withDefaults(Duration defaultRetention) {
        return new SessionStateStoreDefinition(name(), persistent(), declaredTimestamped(),
                retention.isZero() ? defaultRetention : retention, keyType(), valueType(), caching(), declaredLogging(), generatedName(), ksml1Name());
    }

    @Override
    public SessionStateStoreDefinition withGeneratedName(String name) {
        return new SessionStateStoreDefinition(name, persistent(), declaredTimestamped(), retention, keyType(), valueType(), caching(), declaredLogging(), true, ksml1NameOfGeneratedCopy());
    }
}
