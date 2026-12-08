package io.axual.ksml.operation.parser;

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

import io.axual.ksml.parser.FieldParsers;
import io.axual.ksml.data.schema.StructSchema;
import io.axual.ksml.definition.FunctionDefinition;
import io.axual.ksml.definition.StateStoreDefinition;
import io.axual.ksml.definition.TopicDefinition;
import io.axual.ksml.definition.TopologyResource;
import io.axual.ksml.definition.parser.StateStoreDefinitionParser;
import io.axual.ksml.dsl.KSMLDSL;
import io.axual.ksml.exception.ParseException;
import io.axual.ksml.exception.TopologyException;
import io.axual.ksml.generator.TopologyResources;
import io.axual.ksml.metric.MetricTags;
import io.axual.ksml.operation.BaseOperation;
import io.axual.ksml.operation.DualStoreOperationConfig;
import io.axual.ksml.operation.OperationConfig;
import io.axual.ksml.operation.StoreOperationConfig;
import io.axual.ksml.parser.DefinitionParser;
import io.axual.ksml.parser.NamedObjectParser;
import io.axual.ksml.parser.ParseNode;
import io.axual.ksml.parser.StructsParser;
import io.axual.ksml.parser.TopologyResourceFields;
import io.axual.ksml.parser.TopologyResourceParser;
import io.axual.ksml.store.StoreType;

import java.util.List;
import java.util.function.BiFunction;

public abstract class OperationParser<T extends BaseOperation> extends DefinitionParser<T> implements NamedObjectParser {
    private final TopologyResourceFields resourceFields;
    private String defaultLongName;
    protected final String type;

    protected OperationParser(String type, TopologyResources resources) {
        this.resourceFields = new TopologyResourceFields(resources);
        this.type = type;
    }

    protected TopologyResources resources() {
        return resourceFields.resources();
    }

    protected <F extends FunctionDefinition> StructsParser<FunctionDefinition> functionField(String childName, String doc, StructsParser<F> parser) {
        return resourceFields.functionField(childName, doc, parser);
    }

    protected StructsParser<TopicDefinition> topicField(String childName, String doc, DefinitionParser<? extends TopicDefinition> parser) {
        return resourceFields.topicField(childName, doc, parser);
    }

    // Like topicField, but keeps an unknown name if an earlier pipeline saved it with "as"
    protected <F extends TopicDefinition> StructsParser<TopologyResource<TopicDefinition>> targetField(String childName, String section, String doc, DefinitionParser<F> parser) {
        final var resourceParser = new TopologyResourceParser<>(childName, childName, doc, (name, tags) -> resources().topic(name), parser, true);
        // Null when the field is missing, not a made-up name
        return StructsParser.of(node -> node != null && node.get(childName) != null ? resourceFields.requireDefinedOrSaved(node, resourceParser.parse(node), childName, section) : null, resourceParser.schemas());
    }

    // An "as" name has no definition yet, so it is checked when building
    protected <D extends TopicDefinition> TopologyResource<D> targetOf(TopologyResource<TopicDefinition> target, Class<D> expectedType, String error) {
        if (target == null || (target.definition() != null && !expectedType.isInstance(target.definition()))) {
            throw new TopologyException(error);
        }
        return new TopologyResource<>(target.name(), expectedType.cast(target.definition()), target.tags());
    }

    protected <S> StructsParser<S> lookupField(String resourceType, String childName, String doc, BiFunction<String, MetricTags, S> lookup, DefinitionParser<? extends S> parser) {
        return resourceFields.lookupField(resourceType, childName, doc, lookup, parser);
    }

    protected StructsParser<String> operationNameField() {
        final var parser =  FieldParsers.optional(FieldParsers.stringField(KSMLDSL.Operations.NAME_ATTRIBUTE, false, "The name of the operation processor"));
        return new StructsParser<>() {
            @Override
            public String parse(ParseNode node) {
                return parser.parse(node);
            }

            @Override
            public List<StructSchema> schemas() {
                return parser.schemas();
            }
        };
    }

    protected OperationConfig operationConfig(String definedName, MetricTags tags) {
        final var name = FieldParsers.validateName("Operation", definedName, defaultLongName != null ? defaultLongName + "_" + type : type);
        return new OperationConfig(
                name != null ? resources().getUniqueOperationName(name, tags) : resources().getUniqueOperationName(tags),
                definedName,
                tags);
    }

    // An operation with state but no declared store (like the buffer of suppress), or with an internal topic (like
    // repartition): Kafka Streams names them after the operation, so it is named like an operation with a store
    protected OperationConfig statefulOperationConfig(String name, MetricTags tags) {
        return new OperationConfig(storeOperationName(name, tags), name, tags);
    }

    protected StoreOperationConfig storeOperationConfig(String name, MetricTags tags, StateStoreDefinition store) {
        final var operationName = storeOperationName(name, tags);
        // A store without a name takes the name of its operation
        if (store != null && store.generatedName()) store = store.withGeneratedName(operationName);
        else if (store != null) resources().storeOperationIndex().addStore(store.name(), operationName, false);
        return new StoreOperationConfig(operationName, name, tags, store);
    }

    // An operation that has a store only when one is declared, like a filter on a table. Without a store it is
    // stateless, so it is named after its step like peek, and adding one before another doesn't rename a store.
    protected StoreOperationConfig optionalStoreOperationConfig(String name, MetricTags tags, StateStoreDefinition store) {
        if (store != null) return storeOperationConfig(name, tags, store);
        return new StoreOperationConfig(operationConfig(name, tags).name(), name, tags, null);
    }

    protected DualStoreOperationConfig dualStoreOperationConfig(String name, MetricTags tags, StateStoreDefinition store1, StateStoreDefinition store2) {
        final var operationName = storeOperationName(name, tags);
        // Stores without a name take the name of their operation, with a suffix because they need different names
        store1 = operationStore(store1, name, operationName, "_this");
        store2 = operationStore(store2, name, operationName, "_other");
        return new DualStoreOperationConfig(operationName, name, tags, store1, store2);
    }

    private StateStoreDefinition operationStore(StateStoreDefinition store, String name, String operationName, String suffix) {
        if (store == null) return null;
        if (!store.generatedName()) {
            resources().storeOperationIndex().addStore(store.name(), operationName, false);
            return store;
        }
        final var result = store.withGeneratedName(operationName + suffix);
        // Without name: the operation name is generated, and so is the store name made from it
        resources().storeOperationIndex().addStore(result.name(), operationName, name == null);
        return result;
    }

    // Named after the pipeline and the type, not the step, because Kafka Streams names stores and topics after it
    private String storeOperationName(String name, MetricTags tags) {
        if (name == null) return resources().getStoreOperationName(tags, type);
        final var result = resources().getExactStoreOperationName(name, tags);
        resources().storeOperationIndex().addOperation(result, name, type, tags, false);
        return result;
    }

    // The store of an operation with one store. Without a name, it takes the operation name in storeOperationConfig.
    protected StructsParser<StateStoreDefinition> storeField(boolean required, String doc, StoreType expectedStoreType) {
        return storeField(KSMLDSL.Operations.STORE_ATTRIBUTE, required, doc, expectedStoreType);
    }

    // A store of an operation. Without a name, it is named after the operation in storeOperationConfig or
    // dualStoreOperationConfig.
    protected StructsParser<StateStoreDefinition> storeField(String childName, boolean required, String doc, StoreType expectedStoreType) {
        final var stateStoreParser = new StateStoreDefinitionParser(expectedStoreType, false);
        final var resourceParser = new TopologyResourceParser<>("state store", childName, doc, (name, context) -> resources().stateStore(name), stateStoreParser);
        final var schemas = required ? resourceParser.schemas() : FieldParsers.optional(resourceParser).schemas();
        return new StructsParser<>() {
            @Override
            public StateStoreDefinition parse(ParseNode node) {
                stateStoreParser.defaultShortName(node.name());
                stateStoreParser.defaultLongName(node.longName());
                final var resource = resourceParser.parse(node);
                if (resource != null && resource.definition() instanceof StateStoreDefinition def) {
                    // Marked here, named in storeOperationConfig or dualStoreOperationConfig, because the operation name isn't known yet
                    return isInlineWithoutName(node.get(childName)) ? def.withGeneratedName(def.name()) : def;
                }
                if (!required) return null;
                throw new ParseException(node, "Missing \"" + childName + "\": this operation needs a state store");
            }

            @Override
            public List<StructSchema> schemas() {
                return schemas;
            }
        };
    }

    // A store defined in the step without a name, not a reference to a store under stores:
    private static boolean isInlineWithoutName(ParseNode storeNode) {
        return storeNode != null && storeNode.isObject() && storeNode.get(KSMLDSL.Stores.NAME) == null;
    }

    @Override
    public void defaultLongName(String name) {
        this.defaultLongName = name;
    }
}
