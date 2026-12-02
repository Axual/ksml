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
import io.axual.ksml.exception.ExecutionException;
import io.axual.ksml.metric.Metrics;
import io.axual.ksml.proxy.log.LoggerBridge;
import io.axual.ksml.proxy.metric.MetricsBridge;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.EnvironmentAccess;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.PolyglotAccess;
import org.graalvm.polyglot.Source;
import org.graalvm.polyglot.Value;
import org.graalvm.polyglot.io.FileSystem;
import org.graalvm.polyglot.io.IOAccess;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;

@Slf4j
public class PythonContext implements AutoCloseable {

    private static final LoggerBridge LOGGER_BRIDGE = new LoggerBridge();
    private static final MetricsBridge METRICS_BRIDGE = new MetricsBridge(Metrics.registry());
    static final String PYTHON = "python";
    static final String PY_EXTENSION = ".py";
    /** The name of the Python module that ships with KSML. */
    public static final String KSML_MODULE_NAME = "ksml";
    private static final String KSML_MODULE_RESOURCE = "ksml.py";

    // With HostAccess.EXPLICIT, only classes with @HostAccess.Export annotations are accessible
    // Java collections (ArrayList, HashMap, TreeMap) are no longer needed since PythonTypeConverter
    // converts them to Python-native types before passing to Python code
    private static final List<String> ALLOWED_JAVA_CLASSES = List.of(
            "io.axual.ksml.proxy.log.LoggerBridge$PythonLogger",
            "io.axual.ksml.proxy.metric.MetricsBridge",
            "io.axual.ksml.proxy.metric.CounterBridge",
            "io.axual.ksml.proxy.metric.MeterBridge",
            "io.axual.ksml.proxy.metric.TimerBridge",
            "io.axual.ksml.proxy.context.ProcessorContextProxy",
            "io.axual.ksml.proxy.store.KeyValueStoreProxy",
            "io.axual.ksml.proxy.store.SessionStoreProxy",
            "io.axual.ksml.proxy.store.WindowStoreProxy",
            "io.axual.ksml.proxy.store.TimestampedWindowStoreProxy",
            "io.axual.ksml.proxy.store.TimestampedKeyValueStoreProxy",
            "io.axual.ksml.proxy.store.VersionedKeyValueStoreProxy");
    /** For value conversion and the test runner only - bypasses registerFunction(). */
    @Getter
    private final Context context;
    @Getter
    private final DataObjectConverter converter;
    private final boolean allowNativeAccess;

    public PythonContext(PythonContextConfig config) {
        this.converter = new DataObjectConverter();
        this.allowNativeAccess = config.allowNativeAccess();

        log.debug("Setting up new Python context: {}", config);
        try {
            var contextBuilder = Context.newBuilder(PYTHON)
                    .allowIO(IOAccess.newBuilder()
                            .allowHostFileAccess(config.allowHostFileAccess())
                            .allowHostSocketAccess(config.allowHostSocketAccess())
                            .build())
                    .allowNativeAccess(config.allowNativeAccess())
                    .allowCreateProcess(config.allowCreateProcess())
                    .allowCreateThread(config.allowCreateThread())
                    .allowEnvironmentAccess(
                            config.inheritEnvironmentVariables()
                                    ? EnvironmentAccess.INHERIT
                                    : EnvironmentAccess.NONE)
                    .allowPolyglotAccess(
                            PolyglotAccess.newBuilder()
                                    .allowBindingsAccess(PYTHON)
                                    .build())
                    .allowHostAccess(HostAccess.EXPLICIT)
                    .allowHostClassLookup(ALLOWED_JAVA_CLASSES::contains);

            // Canonicalize the configured modulePath once, up front. toRealPath() resolves
            // symlinks (notably macOS /var -> /private/var) so the same canonical string
            // flows into both the sys.path injection below and the FileSystem selector
            // prefix in createReadOnlyFileSystem. Without this, the two would disagree and
            // legitimate module imports would be denied on platforms where the configured
            // path traverses a symlink.
            final String canonicalModulePath = StringUtils.isEmpty(config.modulePath())
                    ? config.modulePath()
                    : Path.of(config.modulePath()).toRealPath().toString();

            // set up configured I/O access
            IOAccess ioAccess = createIOAccess(config.allowHostFileAccess(), config.allowHostSocketAccess(), canonicalModulePath);

            context = contextBuilder
                    .allowIO(ioAccess)
                    .build();

            if (!allowNativeAccess) {
                blockCExtensions();
            }

            if (!StringUtils.isEmpty(canonicalModulePath)) {
                addModulePathToSysPath(Path.of(canonicalModulePath));
            }

            registerKsmlModule();
        } catch (Exception e) {
            log.error("Error setting up a new Python context", e);
            throw new ExecutionException("Could not setup a new Python context", e);
        }
    }

    /**
     * Register a function in the Python context.
     *
     * @param pyCode     the function source code.
     * @param callerName the name of the function to be registered.
     * @return a GraalVM {@link Value} object that can be used to call the registered function.
     */
    public Value registerFunction(String pyCode, String callerName) {
        try {
            return loadFunction(pyCode, callerName);
        } catch (Exception e) {
            final var hint = nativeModuleHint(e);
            if (hint != null) {
                log.error(hint);
            }
            log.error("Error loading Python code", e);
        }
        return context.getPolyglotBindings().getMember(callerName);
    }

    /**
     * Runs the Python code and returns the function it exports. Unlike {@link #registerFunction}, an
     * error in the code is thrown and not logged, so the caller can say where it is.
     *
     * @param pyCode     the Python code
     * @param callerName the name of the exported function, also the source name ({@code <callerName>.py})
     *                   in Python error locations
     * @return the exported function, or null if the code does not export it
     */
    public Value loadFunction(String pyCode, String callerName) {
        context.eval(Source.newBuilder(PYTHON, pyCode, callerName + PY_EXTENSION).buildLiteral());
        return context.getPolyglotBindings().getMember(callerName);
    }

    /**
     * Makes every C extension import fail with an ImportError when native access is off. GraalPy 25.5
     * takes its one C extension place for the whole process before it checks native access, so without
     * this a denied import in one context makes the same import in every later context fail with a
     * SystemError, which code like {@code import getpass} or {@code except ImportError} does not expect.
     */
    private void blockCExtensions() {
        context.eval(PYTHON, """
                import importlib.machinery as _m
                def _ksml_no_c_ext(self, spec):
                    raise ImportError("Cannot run any C extensions because native access is not allowed.", name=spec.name)
                _m.ExtensionFileLoader.create_module = _ksml_no_c_ext
                del _m, _ksml_no_c_ext
                """);
    }

    /**
     * Explains GraalPy's error when a C extension module cannot load because another Python context
     * already loaded one. GraalPy's own text names an option that KSML users cannot set.
     *
     * @param e the error from Python.
     * @return a hint for the log, or null when the error is about something else.
     */
    public String nativeModuleHint(Throwable e) {
        final var message = String.valueOf(e.getMessage());
        if (!allowNativeAccess
                || (!message.contains("IsolateNativeModules") && !message.contains("C API initialization has previously failed"))) {
            return null;
        }
        return "Only one Python context per KSML process can load C extension modules such as ctypes, sqlite3 or termios. See allowNativeAccess in the KSML configuration reference.";
    }

    /**
     * Returns the source code of the ksml module that ships with KSML.
     */
    public static String ksmlModuleCode() {
        try (var stream = PythonContext.class.getResourceAsStream(KSML_MODULE_RESOURCE)) {
            if (stream == null) throw new ExecutionException("Could not find the Python module " + KSML_MODULE_RESOURCE);
            return new String(stream.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new ExecutionException("Could not read the Python module " + KSML_MODULE_RESOURCE, e);
        }
    }

    /**
     * Load the ksml module that ships with KSML, so Python code can import it and KSML can wrap its proxies in the
     * classes it defines. The module also makes log and metrics available to all Python code. It is registered before any user code runs, so a ksml.py in the module path does not hide it.
     */
    private void registerKsmlModule() {
        final var moduleCode = ksmlModuleCode();
        final var pyCode = """
                import polyglot

                @polyglot.export_value
                def register_ksml_module(source, logger_bridge, metrics_bridge):
                  import sys, types
                  module = types.ModuleType("%1$s")
                  exec(compile(source, "%1$s.py", "exec"), module.__dict__)
                  sys.modules["%1$s"] = module
                  module._ksml_init(logger_bridge, metrics_bridge)
                """.formatted(KSML_MODULE_NAME);
        final var register = registerFunction(pyCode, "register_ksml_module");
        if (register == null) {
            throw new ExecutionException("Could not register the Python module " + KSML_MODULE_NAME);
        }
        // Passes the bridges for the log and metrics variables, which the module makes available everywhere
        register.execute(moduleCode, LOGGER_BRIDGE, METRICS_BRIDGE);
    }

    /**
     * Create an GraalVM IOAccess object based on the settings in the configuration.
     *
     * @param allowHostFileAccess   indicate if host file access should be allowed.
     * @param allowHostSocketAccess indicate if host socket access should be allowed.
     * @param modulePath            the path where customer Python modules are located.
     * @return an IOAccess object based on the settings in the configuration.
     */
    private IOAccess createIOAccess(boolean allowHostFileAccess, boolean allowHostSocketAccess, String modulePath) {
        log.debug("createIOAccess({}, {}, {})", allowHostFileAccess, allowHostSocketAccess, modulePath);

        if (allowHostFileAccess) {
            return IOAccess.newBuilder()
                    .allowHostFileAccess(true)
                    .allowHostSocketAccess(allowHostSocketAccess)
                    .build();
        }
        // Deny all files, or allow read-only modulePath. allowInternalResources adds read-only access
        // to GraalVM's resource cache (all languages), which GraalPy needs for its own files.
        FileSystem restricted = StringUtils.isEmpty(modulePath)
                ? new DenyAllFileSystem()
                : createReadOnlyFileSystem(modulePath);
        return IOAccess.newBuilder()
                .fileSystem(FileSystem.allowInternalResources(restricted))
                .allowHostSocketAccess(allowHostSocketAccess)
                .build();
    }

    /**
     * Create a FileSystem with read-only access to the given path and everything below it.
     * Python's own files are allowed by {@link FileSystem#allowInternalResources} before this one is asked.
     * <p>
     * The selector normalizes paths (lexically), so {@code ../..} cannot escape. Symlinks are not resolved:
     * that is safe only because the guest cannot write. Change it if write access is ever added.
     *
     * @param modulePath the canonical path where customer Python modules are located.
     * @return a FileSystem with read-only access to the given path and everything below it.
     */
    private FileSystem createReadOnlyFileSystem(String modulePath) {
        log.debug("createReadOnlyFileSystem({})", modulePath);
        FileSystem modulesFileSystem = FileSystem.newDefaultFileSystem();
        FileSystem denyAllAccess = new DenyAllFileSystem();
        // Pre-normalize the allowed prefix once - the per-call selector then only has to
        // normalize the candidate path and run one startsWith check.
        final Path modulePathNormalized = Path.of(modulePath).toAbsolutePath().normalize();
        FileSystem restricted = FileSystem.newCompositeFileSystem(
                // the default/fallback file system is: deny access
                denyAllAccess,
                // add a selector that returns the modulesFileSystem only if the normalized path
                // is within modulePath
                FileSystem.Selector.of(modulesFileSystem, path -> {
                    if (path == null || !path.isAbsolute()) {
                        return false;
                    }
                    Path normalized = path.toAbsolutePath().normalize();
                    if (!normalized.startsWith(modulePathNormalized)) {
                        log.warn("Refusing path {} which is outside of modulePath {}", normalized, modulePathNormalized);
                        return false;
                    }
                    return true;
                })
        );

        return FileSystem.newReadOnlyFileSystem(restricted);
    }

    /**
     * Add a directory to Python's sys.path for module imports
     */
    private void addModulePathToSysPath(Path modulePath) {
        log.debug("addModulePathToSysPath({})", modulePath.toAbsolutePath().toString().replace("\\", "\\\\").replace("'", "\\'"));
        try {
            String absolutePath = modulePath.toAbsolutePath().toString();
            String pythonCode = String.format(
                """
                    import sys
                    if '%s' not in sys.path:
                        sys.path.insert(0, '%s')
                    """,
                    absolutePath.replace("\\", "\\\\").replace("'", "\\'"),
                    absolutePath.replace("\\", "\\\\").replace("'", "\\'")
            );

            context.eval(PYTHON, pythonCode);
            log.info("Added Python module path to sys.path: {}", absolutePath);
        } catch (Exception e) {
            log.error("Failed to add module path to sys.path: {}", modulePath, e);
            throw new ExecutionException("Could not configure Python module path", e);
        }
    }

    /**
     * Show the configured Python sys.path for debugging.
     */
    public void debugPythonPath() {
        try {
            var result = context.eval(PYTHON, "import sys; sys.path");
            log.debug("Python sys.path: {}", result);
        } catch (Exception e) {
            log.warn("Could not read Python sys.path", e);
        }
    }

    @Override
    public void close() {
        PythonNativeMapper.forget(context);
        context.close();
    }
}
