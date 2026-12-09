package io.axual.ksml.data.notation.protobuf;

/*-
 * ========================LICENSE_START=================================
 * KSML Data Library - PROTOBUF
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

import io.axual.ksml.data.exception.RecordSchemaException;
import io.axual.ksml.data.exception.SchemaRegistryUnreachableException;
import org.apache.kafka.common.errors.InterruptException;

import javax.net.ssl.SSLException;
import java.io.IOException;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.net.URI;
import java.time.Duration;
import java.util.Arrays;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

/**
 * Wraps the schema registry client of a Protobuf notation. Each call gets a time limit, and the errors of the
 * Apicurio and Confluent clients become KSML exceptions whose first sentence names the registry, the call and the
 * cause: {@link SchemaRegistryUnreachableException} for a timeout, a 401, a 403, a 5xx, a TLS error or no
 * connection, and {@link RecordSchemaException} for a schema id that the registry does not know (404). Other errors
 * pass unchanged. The retries of the client stay, because they happen inside the call.
 */
public final class RegistryCallGuard {
    /**
     * The time limit of one registry call.
     */
    public static final Duration CALL_TIMEOUT = Duration.ofSeconds(10);
    private static final int MAX_CAUSE_DEPTH = 32;
    private static final ExecutorService EXECUTOR = Executors.newThreadPerTaskExecutor(
            Thread.ofVirtual().name("ksml-registry-call-", 0).factory());

    /**
     * What the guard must know of a registry client.
     */
    public interface Client {
        /**
         * @param error an error in the cause chain of a failed call
         * @return the HTTP status of the error, or 0 when the error has none
         */
        int httpStatus(Throwable error);

        /**
         * @param method the called method
         * @param args   the arguments of the call
         * @return the call in words, after "when KSML", for example "fetched schema id 42"; null when the method
         * makes no registry call and needs no guard
         */
        String describe(Method method, Object[] args);

        /**
         * @param method the called method
         * @return whether the method fetches a schema by the id in a record, so that a 404 is a problem of the record
         */
        boolean fetchesById(Method method);
    }

    private final String registry;
    private final String entryName;
    private final Duration timeout;
    private final Client client;

    /**
     * @param registryUrl the URL of the registry, for errors; user info in the URL is left out
     * @param entryName   the name of the notation entry, for errors
     * @param timeout     the time limit of a call, or null when the client has its own time limit
     * @param client      the knowledge of the client
     */
    public RegistryCallGuard(String registryUrl, String entryName, Duration timeout, Client client) {
        this.registry = withoutUserInfo(registryUrl);
        this.entryName = entryName;
        this.timeout = timeout;
        this.client = client;
    }

    /**
     * Returns a proxy of the client that guards every call that {@link Client#describe} names.
     *
     * @param type     the interface of the client
     * @param delegate the real client
     * @param <T>      the interface of the client
     * @return the guarded client
     */
    public <T> T wrap(Class<T> type, T delegate) {
        final InvocationHandler handler = (proxy, method, args) -> {
            final var description = method.getDeclaringClass() == Object.class ? null : client.describe(method, args);
            if (description == null) return invoke(method, delegate, args);
            return call(description, client.fetchesById(method), () -> invoke(method, delegate, args));
        };
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type}, handler));
    }

    private Object call(String description, boolean fetchesById, Callable<Object> call) throws Exception {
        if (timeout == null) {
            try {
                return call.call();
            } catch (Exception e) {
                throw translate(e, description, fetchesById);
            }
        }
        final Future<Object> future = EXECUTOR.submit(call);
        try {
            return future.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            // The HTTP request of the client may go on in the background; KSML stops on this error
            future.cancel(true);
            throw unreachable("did not answer within " + inWords(timeout), description,
                    "Check that the registry runs and that KSML can reach it", e);
        } catch (ExecutionException e) {
            if (e.getCause() instanceof Error error) throw error;
            throw translate((Exception) e.getCause(), description, fetchesById);
        } catch (InterruptedException e) {
            future.cancel(true);
            Thread.currentThread().interrupt();
            throw new InterruptException(e);
        }
    }

    /**
     * Returns the KSML exception for a failed call, or the error itself when it does not come from the registry, so
     * that the callers of the client still get the exception types they expect.
     */
    private Exception translate(Exception error, String description, boolean fetchesById) {
        final int status = statusOf(error);
        if (status == 401) {
            return unreachable("did not accept KSML's credentials (HTTP 401)", description,
                    "Check the authentication settings of notation '" + entryName + "'", error);
        }
        if (status == 403) {
            return unreachable("refused access (HTTP 403)", description,
                    "Check that the credentials of notation '" + entryName + "' may use this subject", error);
        }
        if (status >= 500) {
            return unreachable("answered with a server error (HTTP " + status + ")", description,
                    "Check the logs of the schema registry", error);
        }
        if (status == 404 && fetchesById) {
            return new RecordSchemaException("Schema registry " + registry + " does not know the schema (HTTP 404) when KSML "
                    + description + ". Check that the schema id is in the registry", error);
        }
        if (status > 0) return error;
        final var tls = findCause(error, SSLException.class);
        if (tls != null) {
            return unreachable("refused the TLS connection (" + tls.getMessage() + ")", description,
                    "Check the trust store and key store settings of notation '" + entryName + "'", error);
        }
        final var timedOut = findCause(error, TimeoutException.class);
        if (timedOut != null) {
            return unreachable("did not answer in time (" + timedOut.getMessage() + ")", description,
                    "Check that the registry runs and that KSML can reach it", error);
        }
        final var io = findCause(error, IOException.class);
        if (io != null) {
            return unreachable("could not be reached (" + io.getClass().getSimpleName() + ": " + io.getMessage() + ")", description,
                    "Check the URL of notation '" + entryName + "' and the network", error);
        }
        return error;
    }

    private SchemaRegistryUnreachableException unreachable(String problem, String description, String advice, Throwable cause) {
        return new SchemaRegistryUnreachableException("Schema registry " + registry + " " + problem + " when KSML " + description, advice + ".", cause);
    }

    private int statusOf(Throwable error) {
        var cause = error;
        for (var depth = 0; cause != null && depth < MAX_CAUSE_DEPTH; depth++) {
            final int status = client.httpStatus(cause);
            if (status > 0) return status;
            cause = cause.getCause();
        }
        return 0;
    }

    static <E extends Throwable> E findCause(Throwable error, Class<E> type) {
        var cause = error;
        for (var depth = 0; cause != null && depth < MAX_CAUSE_DEPTH; depth++) {
            if (type.isInstance(cause)) return type.cast(cause);
            cause = cause.getCause();
        }
        return null;
    }

    private static String inWords(Duration duration) {
        return duration.toMillis() % 1000 == 0 ? duration.toSeconds() + " seconds" : duration.toMillis() + " milliseconds";
    }

    @SuppressWarnings("java:S112") // passes on the checked exception of the client as it is
    private static Object invoke(Method method, Object target, Object[] args) throws Exception {
        try {
            return method.invoke(target, args);
        } catch (InvocationTargetException e) {
            if (e.getCause() instanceof Error error) throw error;
            throw (Exception) e.getCause();
        }
    }

    private static String withoutUserInfo(String urls) {
        if (urls == null || urls.isBlank()) return "(no URL)";
        return Arrays.stream(urls.split(",")).map(RegistryCallGuard::urlWithoutUserInfo).collect(Collectors.joining(","));
    }

    private static String urlWithoutUserInfo(String url) {
        try {
            final var uri = URI.create(url.trim());
            if (uri.getUserInfo() == null) return url.trim();
            return new URI(uri.getScheme(), null, uri.getHost(), uri.getPort(), uri.getPath(), uri.getQuery(), uri.getFragment()).toString();
        } catch (Exception _) {
            return url.trim();
        }
    }
}
