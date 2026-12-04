package io.axual.ksml.definition.parser;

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
import io.axual.ksml.definition.PipelineDefinition;
import io.axual.ksml.definition.TopicDefinition;
import io.axual.ksml.definition.TopologyResource;
import io.axual.ksml.dsl.KSMLDSL;
import io.axual.ksml.exception.TopologyException;
import io.axual.ksml.generator.TopologyResources;
import io.axual.ksml.metric.MetricTags;
import io.axual.ksml.operation.AsOperation;
import io.axual.ksml.operation.BranchOperation;
import io.axual.ksml.operation.ForEachOperation;
import io.axual.ksml.operation.OperationConfig;
import io.axual.ksml.operation.PrintOperation;
import io.axual.ksml.operation.StreamOperation;
import io.axual.ksml.operation.ToOperation;
import io.axual.ksml.operation.ToTopicNameExtractorOperation;
import io.axual.ksml.operation.parser.AsOperationParser;
import io.axual.ksml.operation.parser.BranchOperationParser;
import io.axual.ksml.operation.parser.ForEachOperationParser;
import io.axual.ksml.operation.parser.PipelineOperationParser;
import io.axual.ksml.operation.parser.PrintOperationParser;
import io.axual.ksml.operation.parser.ToOperationParser;
import io.axual.ksml.operation.parser.ToTopicNameExtractorOperationParser;
import io.axual.ksml.parser.DefinitionParser;
import io.axual.ksml.parser.IgnoreParser;
import io.axual.ksml.parser.NamedObjectParser;
import io.axual.ksml.parser.StructsParser;
import io.axual.ksml.parser.TopologyResourceFields;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.stream.Stream;

@Slf4j
public class PipelineDefinitionParser extends DefinitionParser<PipelineDefinition> implements NamedObjectParser {
    private final TopologyResourceFields resourceFields;
    private final boolean parseSource;
    private final AsOperationParser asParser;
    private final BranchOperationParser branchParser;
    private final ForEachOperationParser forEachParser;
    private final PrintOperationParser printParser;
    private final ToOperationParser toTopic;
    private final ToTopicNameExtractorOperationParser toTne;
    private String defaultShortName;
    private String defaultLongName;

    protected PipelineDefinitionParser(TopologyResources resources) {
        this(resources, true);
    }

    protected PipelineDefinitionParser(TopologyResources resources, boolean parseSource) {
        this.resourceFields = new TopologyResourceFields(resources);
        this.parseSource = parseSource;
        asParser = new AsOperationParser(resourceFields.resources());
        branchParser = new BranchOperationParser(resourceFields.resources(), parseSource);
        forEachParser = new ForEachOperationParser(resourceFields.resources());
        printParser = new PrintOperationParser(resourceFields.resources());
        toTopic = new ToOperationParser(resourceFields.resources());
        toTne = new ToTopicNameExtractorOperationParser(resourceFields.resources());
    }

    @Override
    public StructsParser<PipelineDefinition> parser() {
        final var sourceField = resourceFields.topologyResourceField("source", KSMLDSL.Pipelines.FROM, "Pipeline source", (name, _) -> resourceFields.resources().topic(name), new TopicDefinitionParser(resourceFields.resources(), true));

        return FieldParsers.structsParser(
                PipelineDefinition.class,
                parseSource ? "" : "WithoutSource",
                "Defines a pipeline through a source, a series of operations to perform on it and a sink operation to close the stream with",
                FieldParsers.optional(FieldParsers.stringField(KSMLDSL.Pipelines.NAME, true, "The name of the pipeline. If this field is not defined, then the name is derived from the context.")),
                parseSource ? sourceField : new IgnoreParser<>(),
                FieldParsers.optional(FieldParsers.listField(KSMLDSL.Pipelines.VIA, "step", "step", "A series of operations performed on the input stream", new PipelineOperationParser(resourceFields.resources()))),
                FieldParsers.optional(asParser),
                FieldParsers.optional(branchParser),
                FieldParsers.optional(forEachParser),
                FieldParsers.optional(printParser),
                FieldParsers.optional(toTopic),
                FieldParsers.optional(toTne),
                this::buildPipelineDefinition);
    }

    private PipelineDefinition buildPipelineDefinition(String name, TopologyResource<TopicDefinition> from, List<StreamOperation> via,
                                                       AsOperation as, BranchOperation branch, ForEachOperation forEach, PrintOperation print,
                                                       ToOperation toTopic, ToTopicNameExtractorOperation toTne, MetricTags tags) {
        final var shortName = FieldParsers.validateName("Pipeline", name, defaultShortName, true);
        final var longName = FieldParsers.validateName("Pipeline", name, defaultLongName, false);
        via = via != null ? via : new ArrayList<>();
        // Only one sink is used, so reject a definition with more, instead of ignoring the others
        final var sinks = Stream.of(as, branch, forEach, print, toTopic, toTne)
                .filter(Objects::nonNull)
                .count();
        if (sinks > 1) {
            throw new TopologyException(TopologyResources.pipelineOf(tags) + " has more than one sink. Use only one of \"as\", \"branch\", \"forEach\", \"print\", \"to\" and \"toTopicNameExtractor\"");
        }
        if (as != null) return new PipelineDefinition(longName, from, via, as);
        if (branch != null) return new PipelineDefinition(longName, from, via, branch);
        if (forEach != null) return new PipelineDefinition(longName, from, via, forEach);
        if (print != null) return new PipelineDefinition(longName, from, via, print);
        if (toTopic != null) return new PipelineDefinition(longName, from, via, toTopic);
        if (toTne != null) return new PipelineDefinition(longName, from, via, toTne);
        // If no sink operation was specified, then we create an AS operation here with the name provided.
        // This means that pipeline results can be referred to by other pipelines using the pipeline's name
        // as identifier.
        if (shortName == null) return new PipelineDefinition(name, from, via, null);
        final var resources = resourceFields.resources();
        final var section = resources.sectionOf(shortName);
        if (section != null) {
            log.warn("Pipeline \"{}\" has no sink and its name is also under \"{}\": \"from\" gets the pipeline result, joins and merges get the defined one. Add \"as\" with another name, and use it in the later \"from\" or \"cogroup\"", shortName, section);
        }
        final var earlier = resources.pipelineSaving(shortName);
        if (earlier != null) {
            // No parse node here; the pipeline map adds the pipeline name to this error
            throw new TopologyException("Without a sink, " + TopologyResources.pipelineOf(tags) + " saves its result under \"" + shortName + "\", which is already used by " + earlier + ". Add a sink, or rename the pipeline");
        }
        resources.registerSavedName(shortName, tags);
        final var sinkOperation = new AsOperation(new OperationConfig(resources.getUniqueOperationName(longName, tags), tags), shortName);
        return new PipelineDefinition(shortName, from, via, sinkOperation);
    }

    @Override
    public void defaultShortName(String name) {
        this.defaultShortName = name;
        asParser.defaultShortName(name);
        branchParser.defaultShortName(name);
        forEachParser.defaultShortName(name);
        printParser.defaultShortName(name);
        toTopic.defaultShortName(name);
        toTne.defaultShortName(name);
    }

    @Override
    public void defaultLongName(String name) {
        this.defaultLongName = name;
        asParser.defaultLongName(name);
        branchParser.defaultLongName(name);
        forEachParser.defaultLongName(name);
        printParser.defaultLongName(name);
        toTopic.defaultLongName(name);
        toTne.defaultLongName(name);
    }
}
