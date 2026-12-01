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

import java.util.Objects;

@Getter
@EqualsAndHashCode
public abstract class StateStoreDefinition extends AbstractDefinition {
    private final StoreType type;
    private final String name;
    private final boolean persistent;
    private final boolean timestamped;
    private final UserType keyType;
    private final UserType valueType;
    // Null when the definition leaves caching out: Kafka Streams caches DSL stores but not processor stores,
    // so the default depends on where the store is used
    private final Boolean caching;
    private final boolean logging;
    // As declared (null when left out), for the KSML 1.x upgrade check. Not part of equals
    @EqualsAndHashCode.Exclude
    private final Boolean declaredTimestamped;
    @EqualsAndHashCode.Exclude
    private final Boolean declaredLogging;
    // True when KSML generated the name because the definition left it out (design D2). Not part of equals
    @EqualsAndHashCode.Exclude
    private final boolean generatedName;
    // The name that KSML 1.x gave a store declared in an operation without a name: the step, like step2. Null for
    // other stores. For the KSML 1.x upgrade check. Not part of equals
    @EqualsAndHashCode.Exclude
    private final String ksml1Name;

    protected StateStoreDefinition(StoreType type, String name, Boolean persistent, Boolean timestamped, UserType keyType, UserType valueType, Boolean caching, Boolean logging) {
        this(type, name, persistent, timestamped, keyType, valueType, caching, logging, false);
    }

    protected StateStoreDefinition(StoreType type, String name, Boolean persistent, Boolean timestamped, UserType keyType, UserType valueType, Boolean caching, Boolean logging, boolean generatedName) {
        this(type, name, persistent, timestamped, keyType, valueType, caching, logging, generatedName, null);
    }

    protected StateStoreDefinition(StoreType type, String name, Boolean persistent, Boolean timestamped, UserType keyType, UserType valueType, Boolean caching, Boolean logging, boolean generatedName, String ksml1Name) {
        Objects.requireNonNull(type, "State stores must have a defined type");
        Objects.requireNonNull(name, "State stores must have a defined name");
        this.type = type;
        this.name = name;
        // Like Kafka Streams, stores are persistent, timestamped and logged unless the definition says otherwise
        this.persistent = persistent == null || persistent;
        this.timestamped = timestamped == null || timestamped;
        this.keyType = keyType;
        this.valueType = valueType;
        this.caching = caching;
        this.logging = logging == null || logging;
        this.declaredTimestamped = timestamped;
        this.declaredLogging = logging;
        this.generatedName = generatedName;
        this.ksml1Name = ksml1Name;
    }

    // A copy with a name that KSML generated, for a definition that left the name out
    public abstract StateStoreDefinition withGeneratedName(String name);

    // The KSML 1.x name of a copy with a generated name: the name the definition had before KSML generated one
    protected String ksml1NameOfGeneratedCopy() {
        return generatedName ? ksml1Name : name;
    }

    @Override
    public String toString() {
        return super.toString() + " [name=" + (name == null ? "Unnamed" : name) + "]";
    }
}
