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
import org.junit.jupiter.api.Test;

import javax.net.ssl.SSLHandshakeException;
import java.lang.reflect.Method;
import java.net.ConnectException;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RegistryCallGuardTest {
    interface Registry {
        String schemaById(long id);

        String register(String subject);

        String localName();
    }

    static class HttpError extends RuntimeException {
        final int status;

        HttpError(int status) {
            super("HTTP " + status);
            this.status = status;
        }
    }

    private static final RegistryCallGuard.Client CALLS = new RegistryCallGuard.Client() {
        @Override
        public int httpStatus(Throwable error) {
            return error instanceof HttpError http ? http.status : 0;
        }

        @Override
        public String describe(Method method, Object[] args) {
            return switch (method.getName()) {
                case "schemaById" -> "fetched schema id " + args[0];
                case "register" -> "registered a schema for artifact '" + args[0] + "'";
                default -> null;
            };
        }

        @Override
        public boolean fetchesById(Method method) {
            return method.getName().equals("schemaById");
        }
    };

    private static Registry failing(RuntimeException error) {
        return new Registry() {
            @Override
            public String schemaById(long id) {
                throw error;
            }

            @Override
            public String register(String subject) {
                throw error;
            }

            @Override
            public String localName() {
                throw error;
            }
        };
    }

    private static Registry guarded(Registry registry) {
        return new RegistryCallGuard("https://user:secret@sr.example.com:8081/apis", "my_protobuf", Duration.ofSeconds(5), CALLS)
                .wrap(Registry.class, registry);
    }

    @Test
    void namesTheRegistryTheCallAndTheCauseForAnHttp401WithoutTheUserInfo() {
        final var registry = guarded(failing(new RuntimeException(new HttpError(401))));

        assertThatThrownBy(() -> registry.schemaById(42))
                .isInstanceOf(SchemaRegistryUnreachableException.class)
                .hasMessage("KSML schema registry error: Schema registry https://sr.example.com:8081/apis did not accept KSML's credentials "
                        + "(HTTP 401) when KSML fetched schema id 42. Check the authentication settings of notation 'my_protobuf'.")
                .hasRootCauseInstanceOf(HttpError.class);
    }

    @Test
    void treatsHttp403And5xxAsNotReachable() {
        final var forbidden = guarded(failing(new HttpError(403)));
        final var down = guarded(failing(new HttpError(503)));

        assertThatThrownBy(() -> forbidden.register("orders-value"))
                .isInstanceOf(SchemaRegistryUnreachableException.class)
                .hasMessageContaining("refused access (HTTP 403) when KSML registered a schema for artifact 'orders-value'");
        assertThatThrownBy(() -> down.register("orders-value"))
                .isInstanceOf(SchemaRegistryUnreachableException.class)
                .hasMessageContaining("answered with a server error (HTTP 503)");
    }

    @Test
    void treatsA404ForASchemaIdAsAProblemOfTheRecord() {
        final var registry = guarded(failing(new HttpError(404)));

        assertThatThrownBy(() -> registry.schemaById(42))
                .isInstanceOf(RecordSchemaException.class)
                .hasMessageContaining("does not know the schema (HTTP 404) when KSML fetched schema id 42");
    }

    @Test
    void keepsOtherHttpErrorsAsTheyAre() {
        final var notFound = new HttpError(404);
        final var conflict = new HttpError(409);

        final var notFoundRegistry = guarded(failing(notFound));
        final var conflictRegistry = guarded(failing(conflict));

        assertThatThrownBy(() -> notFoundRegistry.register("orders-value")).isSameAs(notFound);
        assertThatThrownBy(() -> conflictRegistry.register("orders-value")).isSameAs(conflict);
    }

    @Test
    void treatsTlsAndConnectionErrorsAsNotReachable() {
        final var untrusted = guarded(failing(new RuntimeException(new SSLHandshakeException("PKIX path building failed"))));
        final var refused = guarded(failing(new RuntimeException(new ConnectException("Connection refused"))));

        assertThatThrownBy(() -> untrusted.schemaById(1))
                .isInstanceOf(SchemaRegistryUnreachableException.class)
                .hasMessageContaining("refused the TLS connection (PKIX path building failed)")
                .hasMessageContaining("Check the trust store and key store settings of notation 'my_protobuf'");
        assertThatThrownBy(() -> refused.schemaById(1))
                .isInstanceOf(SchemaRegistryUnreachableException.class)
                .hasMessageContaining("could not be reached (ConnectException: Connection refused)");
    }

    @Test
    void keepsErrorsThatDoNotComeFromTheRegistry() {
        final var error = new IllegalArgumentException("bad schema");

        final var registry = guarded(failing(error));

        assertThatThrownBy(() -> registry.register("orders-value")).isSameAs(error);
    }

    @Test
    void doesNotGuardCallsThatTheClientDoesNotName() {
        final var error = new RuntimeException(new HttpError(401));

        final var registry = guarded(failing(error));

        assertThatThrownBy(registry::localName).isSameAs(error);
    }

    @Test
    @SuppressWarnings("java:S2925")
    void stopsACallThatTakesLongerThanTheTimeLimit() throws InterruptedException {
        final var interrupted = new CountDownLatch(1);
        final Registry slow = new Registry() {
            @Override
            public String schemaById(long id) {
                try {
                    Thread.sleep(10_000);
                } catch (InterruptedException _) {
                    interrupted.countDown();
                    Thread.currentThread().interrupt();
                }
                return "late";
            }

            @Override
            public String register(String subject) {
                return subject;
            }

            @Override
            public String localName() {
                return "local";
            }
        };
        final var registry = new RegistryCallGuard("https://sr", "my_protobuf", Duration.ofMillis(100), CALLS).wrap(Registry.class, slow);

        assertThatThrownBy(() -> registry.schemaById(42))
                .isInstanceOf(SchemaRegistryUnreachableException.class)
                .hasMessage("KSML schema registry error: Schema registry https://sr did not answer within 100 milliseconds when KSML "
                        + "fetched schema id 42. Check that the registry runs and that KSML can reach it.");
        assertThat(interrupted.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(registry.register("orders-value")).isEqualTo("orders-value");
        assertThat(registry.localName()).isEqualTo("local");
    }

    @Test
    void callsTheClientDirectlyWithoutATimeLimit() {
        final var callingThread = Thread.currentThread();
        final var registry = new RegistryCallGuard("https://sr", "my_protobuf", null, CALLS).wrap(Registry.class, new Registry() {
            @Override
            public String schemaById(long id) {
                return Thread.currentThread() == callingThread ? "same thread" : "other thread";
            }

            @Override
            public String register(String subject) {
                throw new HttpError(401);
            }

            @Override
            public String localName() {
                return "local";
            }
        });

        assertThat(registry.schemaById(1)).isEqualTo("same thread");
        assertThatThrownBy(() -> registry.register("orders-value")).isInstanceOf(SchemaRegistryUnreachableException.class);
    }

    interface CheckedRegistry {
        String lookUp(String subject) throws RestError;
    }

    static class RestError extends Exception {
        final int status;

        RestError(int status) {
            super("HTTP " + status);
            this.status = status;
        }
    }

    @Test
    void keepsACheckedErrorOfTheClientAndTranslatesARegistryOne() {
        final var calls = new RegistryCallGuard.Client() {
            @Override
            public int httpStatus(Throwable error) {
                return error instanceof RestError rest ? rest.status : 0;
            }

            @Override
            public String describe(Method method, Object[] args) {
                return "looked up the schema id of subject '" + args[0] + "'";
            }

            @Override
            public boolean fetchesById(Method method) {
                return false;
            }
        };
        final var conflict = new RestError(409);
        final CheckedRegistry conflicting = subject -> {
            throw conflict;
        };
        final CheckedRegistry down = subject -> {
            throw new RestError(500);
        };
        final var guard = new RegistryCallGuard("https://sr", "my_protobuf", null, calls);

        final var conflictingGuarded = guard.wrap(CheckedRegistry.class, conflicting);
        final var downGuarded = guard.wrap(CheckedRegistry.class, down);

        assertThatThrownBy(() -> conflictingGuarded.lookUp("orders-value")).isSameAs(conflict);
        assertThatThrownBy(() -> downGuarded.lookUp("orders-value"))
                .isInstanceOf(SchemaRegistryUnreachableException.class)
                .hasMessageContaining("answered with a server error (HTTP 500) when KSML looked up the schema id of subject 'orders-value'");
    }
}
