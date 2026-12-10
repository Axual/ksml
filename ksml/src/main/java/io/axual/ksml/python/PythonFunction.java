package io.axual.ksml.python;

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


import io.axual.ksml.data.mapper.DataObjectConverter;
import io.axual.ksml.data.object.DataNull;
import io.axual.ksml.data.object.DataObject;
import io.axual.ksml.data.object.DataString;
import io.axual.ksml.data.object.DataTuple;
import io.axual.ksml.definition.FunctionDefinition;
import io.axual.ksml.definition.InjectedParameter;
import io.axual.ksml.definition.ParameterDefinition;
import io.axual.ksml.dsl.KSMLDSL;
import io.axual.ksml.exception.ExecutionException;
import io.axual.ksml.exception.TopologyException;
import io.axual.ksml.execution.ExecutionContext;
import io.axual.ksml.proxy.store.StoreIteratorProxy;
import io.axual.ksml.type.UserTupleType;
import io.axual.ksml.type.UserType;
import io.axual.ksml.user.UserFunction;
import lombok.extern.slf4j.Slf4j;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.PolyglotException;
import org.graalvm.polyglot.Value;

import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static io.axual.ksml.type.UserType.DEFAULT_NOTATION;

@Slf4j
public class PythonFunction extends UserFunction {
    private static final PythonNativeMapper NATIVE_MAPPER = new PythonNativeMapper();
    private static final String QUOTE = "\"";
    private static final String CALLER_SUFFIX = "_caller";
    private static final String GLOBAL_CODE_MARKER = "# global Python code goes here (first argument)";
    private static final String FUNCTION_MARKER = "# function definition and expression go here (second argument)";
    // The "(source, line N)" at the end of a Python syntax error
    private static final Pattern PYTHON_SOURCE_SUFFIX = Pattern.compile("\\(([^(),]*+), line \\d++\\)$");
    // Line numbers that Python puts inside the text, like "on line 14" or "(detected at line 28)"
    private static final Pattern PYTHON_INNER_LINE = Pattern.compile(" on line (\\d+)| \\(detected at line (\\d+)\\)");
    private final DataObjectConverter converter;
    private final PythonContext pythonContext;
    private final Context context;
    private final PythonDataObjectMapper dataObjectMapper;
    private final Value function;

    public static PythonFunction forFunction(PythonContext context, FunctionDefinition definition) {
        return new PythonFunction(context, definition);
    }

    public static PythonFunction forGenerator(PythonContext context, FunctionDefinition definition) {
        return new PythonFunction(context, definition.withType(KSMLDSL.Functions.TYPE_GENERATOR));
    }

    public static PythonFunction forPredicate(PythonContext context, FunctionDefinition definition) {
        return new PythonFunction(context, definition.withType(KSMLDSL.Functions.TYPE_PREDICATE));
    }

    private PythonFunction(PythonContext context, FunctionDefinition def) {
        super(def);
        validateNoNameClashes(definition);
        converter = context.converter();
        this.pythonContext = context;
        this.context = context.context();
        dataObjectMapper = new PythonDataObjectMapper(this.context);
        final var pyCode = generatePythonCode(definition);
        function = load(context, definition, pyCode);
    }

    private static Value load(PythonContext context, FunctionDefinition definition, String pyCode) {
        final var functionName = definition.namespace() + "." + definition.name();
        try {
            final var result = context.loadFunction(pyCode, definition.name() + CALLER_SUFFIX);
            if (result != null) return result;
            throw new ExecutionException("Error in function " + functionName + ": the Python code does not define " + definition.name() + CALLER_SUFFIX);
        } catch (RuntimeException e) {
            final var sourceName = definition.name() + CALLER_SUFFIX + PythonContext.PY_EXTENSION;
            final var line = e instanceof PolyglotException pe ? errorLine(pe, sourceName) : 0;
            final var userLine = userLine(definition, pyCode, line);
            if (userLine == null || log.isDebugEnabled()) logGeneratedCode(definition, pyCode, userLine == null);
            final var hint = context.nativeModuleHint(e);
            final var message = "Error in function " + functionName + ": " + pythonMessage(definition, pyCode, sourceName, e)
                    + (userLine != null ? ", " + userLine : "")
                    + (hint != null ? ". " + hint : "");
            if (userLine != null) log.debug("Python error of function {}", functionName, e);
            // The cause only when the user's line is not known: its line numbers are about the generated code
            throw new ExecutionException(message, userLine == null ? e : null);
        }
    }

    // The Python message, with the line numbers of the generated code changed into lines of the user's code.
    // An error in another file, like a module of the user, keeps its message: its line numbers are about that file.
    private static String pythonMessage(FunctionDefinition definition, String pyCode, String sourceName, RuntimeException e) {
        final var original = String.valueOf(e.getMessage());
        final var suffix = PYTHON_SOURCE_SUFFIX.matcher(original);
        final var found = suffix.find();
        if (found && !sourceName.equals(suffix.group(1))) return original;
        final var message = found ? original.substring(0, suffix.start()).stripTrailing() : original;
        return PYTHON_INNER_LINE.matcher(message).replaceAll(match -> {
            final var detected = match.group(2) != null;
            final var place = userPlace(definition, pyCode, Integer.parseInt(match.group(detected ? 2 : 1)));
            if (place == null) return "";
            if (detected) return Matcher.quoteReplacement(" (detected at " + place + ")");
            return Matcher.quoteReplacement(" on " + place);
        });
    }

    // The line of the generated code where the error is, or 0 when not known. A stack frame has the
    // exact line of an error while running, the source location covers all the code then.
    private static int errorLine(PolyglotException e, String sourceName) {
        for (final var frame : e.getPolyglotStackTrace()) {
            final var frameLocation = frame.getSourceLocation();
            if (frame.isGuestFrame() && frameLocation != null && sourceName.equals(frameLocation.getSource().getName()))
                return frameLocation.getStartLine();
        }
        final var location = e.getSourceLocation();
        if (location != null && sourceName.equals(location.getSource().getName())) return location.getStartLine();
        return 0;
    }

    /**
     * Says which line of the user's code a line of the generated Python code comes from, like
     * {@code in line 1 of "expression": value["amount" > 1}. The parts are found with the comment
     * lines of the template in {@link #generatePythonCode}.
     *
     * @return the text, or null when the line is not in the user's code
     */
    private static String userLine(FunctionDefinition definition, String pyCode, int lineNumber) {
        final var location = locate(definition, pyCode, lineNumber);
        return location != null ? "in " + location.place() + ": " + location.text() : null;
    }

    // Like userLine, without the text of the line: line 1 of "expression"
    private static String userPlace(FunctionDefinition definition, String pyCode, int lineNumber) {
        final var location = locate(definition, pyCode, lineNumber);
        return location != null ? location.place() : null;
    }

    private record UserLocation(String part, int index, String text) {
        String place() {
            return "line " + (index + 1) + " of \"" + part + "\"";
        }
    }

    private static UserLocation locate(FunctionDefinition definition, String pyCode, int lineNumber) {
        if (lineNumber <= 0) return null;
        final var lines = pyCode.split("\n", -1);
        final var index = lineNumber - 1;

        final var globalCode = linesOf(definition.globalCode());
        final var globalStart = indexOf(lines, GLOBAL_CODE_MARKER) + 1;
        if (globalStart > 0 && index >= globalStart && index < globalStart + globalCode.length)
            return describe(KSMLDSL.Functions.GLOBAL_CODE, index - globalStart, globalCode);

        final var defLine = indexOf(lines, FUNCTION_MARKER) + 1;
        if (defLine <= 0) return null;
        final var initLines = (initializeInjectedParams(definition.injectedParameters())
                + initializeStoreNames(definition.storeNames())
                + initializeOptionalParams(definition.parameters())).split("\n", -1).length - 1;
        final var codeStart = defLine + 1 + initLines;
        final var code = linesOf(definition.code());
        if (index >= codeStart && index < codeStart + code.length)
            return describe(KSMLDSL.Functions.CODE, index - codeStart, code);

        final var expression = linesOf(definition.expression());
        final var expressionStart = codeStart + code.length;
        if (index >= expressionStart && index < expressionStart + expression.length)
            return describe(KSMLDSL.Functions.EXPRESSION, index - expressionStart, expression);
        return null;
    }

    private static String[] linesOf(String[] code) {
        return String.join("\n", code).split("\n", -1);
    }

    private static int indexOf(String[] lines, String marker) {
        for (int index = 0; index < lines.length; index++) {
            if (lines[index].strip().equals(marker)) return index;
        }
        return -1;
    }

    private static UserLocation describe(String part, int index, String[] lines) {
        return new UserLocation(part, index, lines[index].strip());
    }

    private static void logGeneratedCode(FunctionDefinition definition, String pyCode, boolean asError) {
        final var pyCodeLines = pyCode.split("\n");
        final var builder = new StringBuilder();
        for (int index = 1; index <= pyCodeLines.length; index++) {
            builder.append(index).append("  ").append(pyCodeLines[index - 1]).append("\n");
        }
        final var text = """
                Function {} {}
                Error in generated Python code:

                {}
                """;
        if (asError) {
            log.error(text, definition.namespace(), definition.name(), builder);
        } else {
            log.debug(text, definition.namespace(), definition.name(), builder);
        }
    }

    // Parameters, injected parameters and stores all become local variables of the generated Python function. A name
    // used twice makes one variable silently replace the other.
    private static void validateNoNameClashes(FunctionDefinition definition) {
        final var namesInUse = new HashMap<String, String>();
        for (final var param : definition.parameters())
            checkNameNotInUse(definition, namesInUse, param.name(), "parameter");
        for (final var injected : definition.injectedParameters())
            checkNameNotInUse(definition, namesInUse, injected.name(), "injected variable");
        for (final var storeName : new LinkedHashSet<>(definition.storeNames()))
            checkNameNotInUse(definition, namesInUse, storeName, "store");
    }

    private static void checkNameNotInUse(FunctionDefinition definition, Map<String, String> namesInUse, String nameToAdd, String kind) {
        final var existing = namesInUse.putIfAbsent(nameToAdd, kind);
        if (existing != null)
            throw new TopologyException("The %s \"%s\" of function %s.%s clashes with the %s of the same name, rename the %s".formatted(kind, nameToAdd, definition.namespace(), definition.name(), existing, kind));
    }

    @Override
    public DataObject call(Map<String, Object> injections, DataObject... parameters) {
        // Validate that the defined parameter list matches the amount of passed in parameters
        if (definition.fixedParameterCount() > parameters.length) {
            throw new TopologyException("Function %s.%s - parameter list does not match function spec: minimally expected %d, got %d".formatted(definition.namespace(), definition.name(), definition.parameters().length, parameters.length));
        }
        if (definition.parameters().length < parameters.length) {
            throw new TopologyException("Function %s.%s - parameter list does not match function spec: maximally expected %d, got %d".formatted(definition.namespace(), definition.name(), definition.parameters().length, parameters.length));
        }
        // Validate the parameter types
        for (int index = 0; index < parameters.length; index++) {
            final var declaredParameter = definition.parameters()[index];
            final var actualParameter = parameters[index];
            final var assignable = declaredParameter.type().isAssignableFrom(actualParameter);
            if (assignable.isNotAssignable()) {
                throw new TopologyException("Function %s.%s expects parameter #%d (\"%s\") to be %s but %s was passed in: %s".formatted(definition.namespace(), definition.name(), index + 1, declaredParameter.name(), declaredParameter.type(), actualParameter.type(), assignable));
            }
        }

        // Only the variables that the caller injects are set in Python
        for (final var variable : injections.keySet()) {
            if (!hasInjectedParameter(variable))
                throw new ExecutionException("Python function %s.%s - can not inject unknown variable '%s'".formatted(definition.namespace(), definition.name(), variable));
        }
        var arguments = convertParameters(injections, parameters);

        final int iteratorMark = StoreIteratorProxy.beginCall();
        try {
            // Call the prepared function
            log.debug("Calling Python function: namespace={}, name={}, arguments={}", definition.namespace(), definition.name(), arguments);
            Value pyResult = function.execute(arguments);

            if (pyResult.canExecute()) {
                throw new ExecutionException("Python function %s.%s - Code results in a function instead of a value".formatted(definition.namespace(), definition.name()));
            }

            // Check if the function is supposed to return a result value
            if (definition.resultType() != null) {
                DataObject result = dataObjectMapper.toDataObject(definition.resultType().dataType(), pyResult);
                logCall(parameters, result);
                // Only convert a value that does not fit yet; converting again copies every list, map and struct
                if (converter != null && definition.resultType().dataType().isAssignableFrom(result).isNotAssignable())
                    result = converter.convert(DEFAULT_NOTATION, result, definition.resultType());
                checkType(definition.resultType().dataType(), result);
                final var notation = ExecutionContext.INSTANCE.notationLibrary().getIfExists(definition.resultType().notation());
                if (notation != null) notation.checkValue(definition.resultType().dataType(), result);
                checkLostData(definition.resultType(), result, parameters);
                return result;
            } else {
                logCall(parameters, null);
                return DataNull.INSTANCE;
            }
        } catch (Exception e) {
            logCall(parameters, null);
            final var hint = pythonContext.nativeModuleHint(e);
            // Not logged here: the error handler of the pipeline, or KSMLRunner for a producer, logs it once
            throw new TopologyException("Error while executing function %s.%s : %s%s".formatted(definition.namespace(), definition.name(), e.getMessage(), hint != null ? " " + hint : ""), e);
        } finally {
            // Closes store iterators that the function left open, for example after break or return in a loop
            final int closed = StoreIteratorProxy.endCall(iteratorMark);
            if (closed > 0) log.debug("Closed {} store iterator(s) left open by {}.{}", closed, definition.namespace(), definition.name());
        }
    }

    private void checkLostData(UserType type, DataObject result, DataObject[] parameters) {
        if (type.dataType() instanceof UserTupleType tupleType && result instanceof DataTuple tuple) {
            for (int index = 0; index < tuple.elements().size() && index < tupleType.subTypeCount(); index++)
                checkLostData(tupleType.getUserType(index), tuple.elements().get(index), parameters);
            return;
        }
        final var notation = ExecutionContext.INSTANCE.notationLibrary().getIfExists(type.notation());
        if (notation != null) notation.checkFunctionResult(definition.name(), type.dataType(), result, parameters);
    }

    private Object[] convertParameters(Map<String, Object> injections, DataObject... parameters) {
        Object[] result = new Object[parameters.length + 1];
        result[0] = NATIVE_MAPPER.toRealPythonValue(context, injections);
        for (var index = 0; index < parameters.length; index++) {
            checkType(definition.parameters()[index], parameters[index]);
            // Convert DataObject to Python value
            result[index + 1] = dataObjectMapper.fromDataObject(parameters[index]);
        }
        return result;
    }

    private static String generatePythonCode(FunctionDefinition definition) {
        // Prepend two spaces of indentation before the function code
        String[] functionCode = getFunctionCode(definition.code(), "  ");
        String[] expressionCode = Arrays.stream(definition.expression()).map(line -> "    " + line).toArray(String[]::new);

        // Prepare a list of parameters for the function definition
        String[] defParams = Arrays.stream(definition.parameters()).map(p -> p.name() + (p.isOptional() ? "=None" : "")).toArray(String[]::new);
        // Prepare a list of parameters for the function calling
        String[] callParams = Arrays.stream(definition.parameters()).map(ParameterDefinition::name).toArray(String[]::new);

        // prepare globalCode from the function definition
        String[] globalCodeLines = getFunctionCode(definition.globalCode(), "");
        final var globalCode = String.join("\n", globalCodeLines) + "\n";

        // The classes of the ksml module that wrap injected objects
        final var proxyCode = definition.injectedParameters().stream()
                .map(InjectedParameter::proxyClassName)
                .filter(Objects::nonNull)
                .distinct()
                .map(className -> "from " + PythonContext.KSML_MODULE_NAME + " import " + className)
                .collect(Collectors.joining("\n"));

        // Prepare the return statement
        final var returnStatement = "return" +
                (definition.resultType() != null && definition.resultType().dataType() != DataNull.DATATYPE
                        ? " " + String.join("\n", expressionCode) + "\n"
                        : "")
                + "\n";

        // Compose the function (if any) and the return statement together
        final var functionParams = String.join(",", defParams) + (defParams.length > 0 ? ", " : "") + "*, _ksml_injected=None";
        final var functionAndExpression = "def " + definition.name() + "(" + functionParams+ "):\n" +
                // Code to read the injected parameters, including the stores, as local variables of the function
                initializeInjectedParams(definition.injectedParameters()) +
                // Code to assign store names as variables
                initializeStoreNames(definition.storeNames()) +
                // Code to initialize optional parameters with default values
                initializeOptionalParams(definition.parameters()) +
                String.join("\n", functionCode) + "\n" +
                "  " + returnStatement + "\n";

        // Prepare the actual caller for the code
        // Parameters are now pre-converted to Python types by PythonTypeConverter in Java
        // Return value is passed as-is; PythonDataObjectMapper handles GraalVM Value conversion
        // Sets the function that the log variable logs for, also in helper functions, and restores it afterwards because
        // calls can nest (a punctuator's context.forward runs a filter). Its own names start with _ksml_, so they do not
        // hide a function or parameter.
        final var callerParams = String.join(",", callParams) + (callParams.length > 0 ? ", " : "") + "_ksml_injected=_ksml_injected";
        final var pyCallerCode = "def " + definition.name() + "_caller(_ksml_injected," + String.join(",", defParams) + "):\n" +
                "  _ksml_token = _ksml_current_function.set(\"" + loggerName(definition.namespace(), definition.type(), definition.name()) + "\")\n" +
                "  try:\n" +
                "    return " + definition.name() + "(" + callerParams + ")\n" +
                "  finally:\n" +
                "    _ksml_current_function.reset(_ksml_token)\n";

        // Python code template - no longer needs convert_to_python/convert_from_python
        // as Java-side PythonTypeConverter handles all collection conversion
        final var pythonCodeTemplate =
                """
                        import polyglot
                        from ksml import _current_function as _ksml_current_function
                        _ksml_injected_parameters = {}

                        # imports of the Python classes for injected parameters go here (fourth argument)
                        %4$s
                        
                        %5$s
                        %1$s
                        
                        %6$s
                        %2$s
                        
                        # caller definition goes here (third argument)
                        @polyglot.export_value
                        %3$s
                        """;

        return pythonCodeTemplate.formatted(globalCode, functionAndExpression, pyCallerCode, proxyCode, GLOBAL_CODE_MARKER, FUNCTION_MARKER);
    }

    private static String[] getFunctionCode(String[] code, String spaces) {
        return Arrays.stream(code).map(line -> spaces + line).toArray(String[]::new);
    }

    private static String initializeInjectedParams(List<InjectedParameter> params) {
        final var result = new StringBuilder();
        for (final var param : params) {
            final var value = "(_ksml_injected or {}).get(\"" + param.name() + "\")";
            result.append("  ").append(param.name()).append(" = ");
            if (param.proxyClassName() != null)
                result.append(param.proxyClassName()).append("(").append(value).append(") if ").append(value).append(" is not None else None\n");
            else
                result.append(value).append("\n");
        }
        return result.toString();
    }

    private static String initializeStoreNames(List<String> storeNames) {
        return storeNames.stream()
                .map(storeName -> "  " + storeName + " = stores[\"" + storeName + "\"]\n")
                .collect(Collectors.joining());
    }

    private static String initializeOptionalParams(ParameterDefinition[] parameters) {
        return Arrays.stream(parameters)
                .filter(ParameterDefinition::isOptional)
                .filter(p -> p.defaultValue() != null)
                .map(p -> "  if " + p.name() + " is None:\n    " + p.name() + " = " + (p.type() == DataString.DATATYPE ? QUOTE : "") + p.defaultValue() + (p.type() == DataString.DATATYPE ? QUOTE : "") + "\n")
                .collect(Collectors.joining());
    }
    private static String loggerName(String namespace, String type, String name) {
        return namespace + "." + type + "." + name;
    }
}
