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

import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.squareup.wire.schema.internal.parser.EnumConstantElement;
import com.squareup.wire.schema.internal.parser.EnumElement;
import com.squareup.wire.schema.internal.parser.ExtendElement;
import com.squareup.wire.schema.internal.parser.FieldElement;
import com.squareup.wire.schema.internal.parser.MessageElement;
import com.squareup.wire.schema.internal.parser.OneOfElement;
import com.squareup.wire.schema.internal.parser.OptionElement;
import com.squareup.wire.schema.internal.parser.ProtoFileElement;
import com.squareup.wire.schema.internal.parser.TypeElement;
import metadata.ProtobufSchemaMetadata;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Adds the options and {@code extend} blocks of a parsed {@code .proto} file that Apicurio leaves out to the schema
 * that Apicurio prints from its descriptor. The rest stays Apicurio's print, so a file without them registers the same text as
 * before, and comments or the way a type name is written do not change the registered schema.
 */
final class ProtobufCustomOptions {
    private static final Set<String> APICURIO_OPTIONS = Set.of(
            ProtobufSchemaMetadata.metadataKey.getDescriptor().getFullName(),
            ProtobufSchemaMetadata.metadataValue.getDescriptor().getFullName());

    private ProtobufCustomOptions() {
    }

    static ProtoFileElement add(ProtoFileElement printed, ProtoFileElement parsed, FileDescriptor file) {
        return new ProtoFileElement(printed.getLocation(), printed.getPackageName(), printed.getSyntax(),
                printed.getImports(), printed.getPublicImports(), printed.getWeakImports(),
                types(printed.getTypes(), parsed.getTypes(), file.getMessageTypes()), printed.getServices(),
                extendBlocks(parsed.getExtendDeclarations(), file.getExtensions()),
                options(printed.getOptions(), parsed.getOptions()));
    }

    private static List<TypeElement> types(List<TypeElement> printed, List<TypeElement> parsed, List<Descriptor> messages) {
        final var parsedByName = byName(parsed, TypeElement::getName);
        final var messagesByName = byName(messages, Descriptor::getName);
        final var result = new ArrayList<TypeElement>(printed.size());
        for (final var type : printed) {
            final var source = parsedByName.get(type.getName());
            result.add(switch (type) {
                case MessageElement message when source instanceof MessageElement sourceMessage ->
                        message(message, sourceMessage, messagesByName.get(message.getName()));
                case EnumElement enumType when source instanceof EnumElement sourceEnum -> enumType(enumType, sourceEnum);
                default -> type;
            });
        }
        return result;
    }

    private static MessageElement message(MessageElement printed, MessageElement parsed, Descriptor descriptor) {
        final var parsedFields = new HashMap<String, FieldElement>();
        parsed.getFields().forEach(f -> parsedFields.put(f.getName(), f));
        parsed.getOneOfs().forEach(o -> o.getFields().forEach(f -> parsedFields.put(f.getName(), f)));
        final var parsedOneOfs = byName(parsed.getOneOfs(), OneOfElement::getName);
        final var oneOfs = printed.getOneOfs().stream()
                .map(o -> oneOf(o, parsedOneOfs.get(o.getName()), parsedFields))
                .toList();
        final var nestedMessages = descriptor != null ? descriptor.getNestedTypes() : List.<Descriptor>of();
        final var extensions = descriptor != null ? descriptor.getExtensions() : List.<FieldDescriptor>of();
        return new MessageElement(printed.getLocation(), printed.getName(), printed.getDocumentation(),
                types(printed.getNestedTypes(), parsed.getNestedTypes(), nestedMessages),
                options(printed.getOptions(), parsed.getOptions()), printed.getReserveds(),
                fields(printed.getFields(), parsedFields), oneOfs, printed.getExtensions(), printed.getGroups(),
                extendBlocks(parsed.getExtendDeclarations(), extensions));
    }

    private static OneOfElement oneOf(OneOfElement printed, OneOfElement parsed, Map<String, FieldElement> parsedFields) {
        final var parsedOptions = parsed != null ? parsed.getOptions() : List.<OptionElement>of();
        return new OneOfElement(printed.getName(), printed.getDocumentation(), fields(printed.getFields(), parsedFields),
                printed.getGroups(), options(printed.getOptions(), parsedOptions), printed.getLocation());
    }

    private static List<FieldElement> fields(List<FieldElement> printed, Map<String, FieldElement> parsed) {
        return printed.stream().map(field -> {
            final var source = parsed.get(field.getName());
            if (source == null) return field;
            return new FieldElement(field.getLocation(), field.getLabel(), field.getType(), field.getName(),
                    field.getDefaultValue(), field.getJsonName(), field.getTag(), field.getDocumentation(),
                    options(field.getOptions(), source.getOptions()));
        }).toList();
    }

    private static EnumElement enumType(EnumElement printed, EnumElement parsed) {
        final var parsedConstants = byName(parsed.getConstants(), EnumConstantElement::getName);
        final var constants = printed.getConstants().stream().map(constant -> {
            final var source = parsedConstants.get(constant.getName());
            if (source == null) return constant;
            return new EnumConstantElement(constant.getLocation(), constant.getName(), constant.getTag(),
                    constant.getDocumentation(), options(constant.getOptions(), source.getOptions()));
        }).toList();
        return new EnumElement(printed.getLocation(), printed.getName(), printed.getDocumentation(),
                options(printed.getOptions(), parsed.getOptions()), constants, printed.getReserveds());
    }

    // Apicurio prints only the options it knows, so the others come from the file. Apicurio prints a custom option
    // with the number of one of its own options under its own name: that one is left out.
    private static List<OptionElement> options(List<OptionElement> printed, List<OptionElement> parsed) {
        final var result = new ArrayList<OptionElement>(printed.size() + parsed.size());
        for (final var option : printed) {
            if (!APICURIO_OPTIONS.contains(option.getName()) || hasOption(parsed, option)) result.add(option);
        }
        for (final var option : parsed) {
            if (!hasOption(result, option)) result.add(option);
        }
        return result;
    }

    private static boolean hasOption(List<OptionElement> options, OptionElement option) {
        return options.stream().anyMatch(o -> o.getName().equals(option.getName()) && o.isParenthesized() == option.isParenthesized());
    }

    // Type names come from the descriptor, so they do not depend on how the file writes them
    private static List<ExtendElement> extendBlocks(List<ExtendElement> parsed, List<FieldDescriptor> extensions) {
        final var extensionsByName = byName(extensions, FieldDescriptor::getName);
        return parsed.stream().map(extend -> {
            String extendee = extend.getName();
            final var fields = new ArrayList<FieldElement>(extend.getFields().size());
            for (final var field : extend.getFields()) {
                final var descriptor = extensionsByName.get(field.getName());
                if (descriptor != null) extendee = "." + descriptor.getContainingType().getFullName();
                fields.add(new FieldElement(field.getLocation(), field.getLabel(), typeName(field, descriptor),
                        field.getName(), field.getDefaultValue(), field.getJsonName(), field.getTag(), "",
                        field.getOptions()));
            }
            return new ExtendElement(extend.getLocation(), extendee, "", fields);
        }).toList();
    }

    private static String typeName(FieldElement field, FieldDescriptor descriptor) {
        if (descriptor == null) return field.getType();
        return switch (descriptor.getJavaType()) {
            case MESSAGE -> "." + descriptor.getMessageType().getFullName();
            case ENUM -> "." + descriptor.getEnumType().getFullName();
            default -> field.getType();
        };
    }

    private static <T> Map<String, T> byName(List<T> items, Function<T, String> name) {
        return items.stream().collect(Collectors.toMap(name, Function.identity(), (a, b) -> a));
    }
}
