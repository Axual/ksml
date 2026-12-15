package io.axual.ksml.data.notation.protobuf.apicurio;

/*-
 * ========================LICENSE_START=================================
 * KSML Data Library - Protobuf Apicurio
 * %%
 * Copyright (C) 2021 - 2025 Axual B.V.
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

import io.apicurio.registry.resolver.client.RegistryClientFacade;
import io.apicurio.registry.resolver.client.RegistryClientFacadeFactory;
import io.apicurio.registry.resolver.config.SchemaResolverConfig;
import io.apicurio.registry.rest.client.RegistryClient;
import io.axual.ksml.data.notation.Notation;
import io.axual.ksml.data.notation.NotationContext;
import io.axual.ksml.data.notation.NotationSettings;
import io.axual.ksml.data.notation.apicurio.ApicurioConfigChecks;
import io.axual.ksml.data.notation.protobuf.ProtobufNotation;
import io.axual.ksml.data.notation.protobuf.RegistryCallGuard;
import io.axual.ksml.data.notation.vendor.VendorNotationContext;
import io.axual.ksml.data.notation.vendor.VendorNotationProvider;
import io.axual.ksml.data.util.MapUtil;
import lombok.Getter;

import java.util.Map;
import java.util.Set;

public class ApicurioProtobufNotationProvider extends VendorNotationProvider {
    // Registry Client is mocked by tests
    @Getter
    private final RegistryClientFacade registryClient;

    public ApicurioProtobufNotationProvider() {
        this(null);
    }

    public ApicurioProtobufNotationProvider(RegistryClientFacade registryClient) {
        super(ProtobufNotation.NOTATION_NAME, "apicurio");
        this.registryClient = registryClient;
    }

    @Override
    public Set<String> acceptedSettings() {
        return Set.of(NotationSettings.WIRE_FORMAT, NotationSettings.EXTRA_FIELDS, NotationSettings.WRITER_SCHEMA_CHECK);
    }

    @Override
    public Notation createNotation(NotationContext context) {
        if (context == null) context = new NotationContext();
        ApicurioConfigChecks.rejectV2Configs(context.serdeConfigs());
        final var entryName = context.entryName() != null ? context.entryName() : name();
        ApicurioConfigChecks.requireIdInValue(entryName, context.serdeConfigs());
        final var confluentWireFormat = ApicurioProtobufWireFormat.isConfluent(context.settings());
        ApicurioProtobufWireFormat.check(entryName, context.serdeConfigs(), confluentWireFormat);
        final var serdeConfigs = MapUtil.stringKeys(context.serdeConfigs());
        final var srClient = registryClient != null ? registryClient : createSrClient(context.entryName(), serdeConfigs);
        final var versionLister = registryClient != null ? null : createVersionLister(context.entryName(), serdeConfigs, srClient);
        return new ProtobufNotation(new VendorNotationContext(vendorName(), context,
                new ApicurioProtobufSerdeSupplier(srClient, versionLister, confluentWireFormat), null));
    }

    // Created here rather than by the serde, so it uses the notation's serde configs and wrong settings fail at startup
    RegistryClientFacade createSrClient(String entryName, Map<String, Object> serdeConfigs) {
        if (!serdeConfigs.containsKey(SchemaResolverConfig.REGISTRY_URL))
            return null;
        final var client = RegistryClientFacadeFactory.create(new SchemaResolverConfig(serdeConfigs));
        return guard(entryName, serdeConfigs).wrap(RegistryClientFacade.class, client);
    }

    // Lists versions with the API client of the facade, guarded like the facade
    ApicurioVersionLister createVersionLister(String entryName, Map<String, Object> serdeConfigs, RegistryClientFacade client) {
        if (client == null || !(client.getClient() instanceof RegistryClient restClient)) return null;
        return guard(entryName, serdeConfigs).wrap(ApicurioVersionLister.class, new ApicurioRestVersionLister(restClient));
    }

    private RegistryCallGuard guard(String entryName, Map<String, Object> serdeConfigs) {
        return new RegistryCallGuard(String.valueOf(serdeConfigs.get(SchemaResolverConfig.REGISTRY_URL)),
                entryName != null ? entryName : name(), RegistryCallGuard.CALL_TIMEOUT, new ApicurioRegistryCalls());
    }
}
