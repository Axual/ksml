package io.axual.ksml.integration;

/*-
 * ========================LICENSE_START=================================
 * KSML Integration Tests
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

import io.apicurio.registry.resolver.config.SchemaResolverConfig;
import io.axual.ksml.data.exception.RecordSchemaException;
import io.axual.ksml.data.exception.SchemaRegistryUnreachableException;
import io.axual.ksml.data.notation.Notation;
import io.axual.ksml.data.notation.NotationContext;
import io.axual.ksml.data.notation.protobuf.ProtoFileParser;
import io.axual.ksml.data.notation.protobuf.ProtobufDescriptorSchemaMapper;
import io.axual.ksml.data.notation.protobuf.apicurio.ApicurioProtobufNotationProvider;
import io.axual.ksml.data.notation.protobuf.confluent.ConfluentProtobufNotationProvider;
import io.axual.ksml.data.object.DataString;
import io.axual.ksml.data.object.DataStruct;
import io.axual.ksml.data.schema.StructSchema;
import io.axual.ksml.data.type.StructType;
import io.axual.ksml.integration.testutil.SharedKsmlInfra;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.utility.MountableFile;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * KSML's own Protobuf registry clients against real registries: Apicurio Registry with basic auth, OAuth, TLS and
 * mTLS, and Confluent Schema Registry with basic auth and mTLS. A good setting writes a record; a wrong one stops with
 * an error that names the registry and the cause.
 */
class ProtobufRegistryInteropIT {
    private static final String ENTRY = "protobuf_interop";
    private static final String STORE_PASSWORD = "changeit";
    private static final String APICURIO_IMAGE = "apicurio/apicurio-registry:3.3.0";
    private static final String CERTS = "/certs/";
    private static final int APICURIO_HTTP = 8080;
    private static final int APICURIO_HTTPS = 8443;
    private static final int KEYCLOAK_HTTP = 8080;
    private static final int CONFLUENT_HTTPS = 8443;
    private static final int MTLS_PROXY_HTTPS = 8443;
    private static final StructType ORDER = new StructType((StructSchema) new ProtobufDescriptorSchemaMapper().toDataSchema(
            ProtoFileParser.parse(Map.of("shop.proto", """
                    syntax = "proto3";
                    package shop;
                    message Order { string id = 1; }
                    """), "shop.proto").findMessageTypeByName("Order")));

    @TempDir
    static Path certs;

    private static GenericContainer<?> keycloak;
    private static GenericContainer<?> apicurioOidc;
    private static GenericContainer<?> apicurioTls;
    private static GenericContainer<?> mtlsProxy;
    private static GenericContainer<?> confluent;

    @BeforeAll
    static void startRegistries() throws Exception {
        makeCertificates();
        final var network = SharedKsmlInfra.network();
        keycloak = new GenericContainer<>("quay.io/keycloak/keycloak:26.0")
                .withNetwork(network)
                .withNetworkAliases("keycloak")
                .withExposedPorts(KEYCLOAK_HTTP)
                .withEnv("KC_BOOTSTRAP_ADMIN_USERNAME", "admin")
                .withEnv("KC_BOOTSTRAP_ADMIN_PASSWORD", "admin")
                .withCopyFileToContainer(MountableFile.forClasspathResource("/registry-interop/realm.json", 0644), "/opt/keycloak/data/import/realm.json")
                .withCommand("start-dev", "--import-realm")
                .waitingFor(Wait.forHttp("/realms/registry").forPort(KEYCLOAK_HTTP).withStartupTimeout(Duration.ofMinutes(3)));
        apicurioOidc = apicurio(false, Map.of(
                "QUARKUS_OIDC_TENANT_ENABLED", "true",
                "QUARKUS_OIDC_AUTH_SERVER_URL", "http://keycloak:" + KEYCLOAK_HTTP + "/realms/registry",
                "QUARKUS_OIDC_CLIENT_ID", "registry-api",
                // KSML gets its token from the mapped port, so the issuer differs from the URL above
                "QUARKUS_OIDC_TOKEN_ISSUER", "any",
                "APICURIO_AUTHN_BASIC_CLIENT_CREDENTIALS_ENABLED", "true"))
                .dependsOn(keycloak);
        apicurioTls = apicurio(true, Map.of()).withNetworkAliases("apicurio-tls");
        // The Apicurio image fixes quarkus.http.ssl.client-auth at build time, so a proxy asks for the client certificate
        mtlsProxy = new GenericContainer<>("haproxy:3.0-alpine")
                .withNetwork(network)
                .withExposedPorts(MTLS_PROXY_HTTPS)
                .withCopyFileToContainer(MountableFile.forHostPath(certs.resolve("server.pem"), 0644), CERTS + "server.pem")
                .withCopyFileToContainer(MountableFile.forHostPath(certs.resolve("client.pem"), 0644), CERTS + "client.pem")
                .withCopyFileToContainer(MountableFile.forClasspathResource("/registry-interop/haproxy.cfg", 0644), "/usr/local/etc/haproxy/haproxy.cfg")
                .waitingFor(Wait.forListeningPort())
                .dependsOn(apicurioTls);
        confluent = new GenericContainer<>("confluentinc/cp-schema-registry:8.0.0")
                .withNetwork(network)
                .withNetworkAliases("confluent-schema-registry")
                .withExposedPorts(CONFLUENT_HTTPS)
                .withCopyFileToContainer(MountableFile.forHostPath(certs.resolve("server.p12"), 0644), CERTS + "server.p12")
                .withCopyFileToContainer(MountableFile.forHostPath(certs.resolve("server-trust.p12"), 0644), CERTS + "server-trust.p12")
                .withCopyFileToContainer(MountableFile.forClasspathResource("/registry-interop/confluent-jaas.conf", 0644), "/etc/schema-registry/interop/jaas.conf")
                .withCopyFileToContainer(MountableFile.forClasspathResource("/registry-interop/confluent-passwords", 0644), "/etc/schema-registry/interop/passwords")
                .withEnv("SCHEMA_REGISTRY_HOST_NAME", "confluent-schema-registry")
                .withEnv("SCHEMA_REGISTRY_LISTENERS", "https://0.0.0.0:" + CONFLUENT_HTTPS)
                .withEnv("SCHEMA_REGISTRY_INTER_INSTANCE_PROTOCOL", "https")
                .withEnv("SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS", "PLAINTEXT://broker:9093")
                .withEnv("SCHEMA_REGISTRY_KAFKASTORE_TOPIC", "_schemas_protobuf_interop")
                .withEnv("SCHEMA_REGISTRY_SSL_KEYSTORE_LOCATION", CERTS + "server.p12")
                .withEnv("SCHEMA_REGISTRY_SSL_KEYSTORE_PASSWORD", STORE_PASSWORD)
                .withEnv("SCHEMA_REGISTRY_SSL_KEY_PASSWORD", STORE_PASSWORD)
                .withEnv("SCHEMA_REGISTRY_SSL_KEYSTORE_TYPE", "PKCS12")
                .withEnv("SCHEMA_REGISTRY_SSL_TRUSTSTORE_LOCATION", CERTS + "server-trust.p12")
                .withEnv("SCHEMA_REGISTRY_SSL_TRUSTSTORE_PASSWORD", STORE_PASSWORD)
                .withEnv("SCHEMA_REGISTRY_SSL_TRUSTSTORE_TYPE", "PKCS12")
                .withEnv("SCHEMA_REGISTRY_SSL_CLIENT_AUTHENTICATION", "REQUIRED")
                .withEnv("SCHEMA_REGISTRY_AUTHENTICATION_METHOD", "BASIC")
                .withEnv("SCHEMA_REGISTRY_AUTHENTICATION_REALM", "SchemaRegistry")
                .withEnv("SCHEMA_REGISTRY_AUTHENTICATION_ROLES", "admin")
                .withEnv("SCHEMA_REGISTRY_OPTS", "-Djava.security.auth.login.config=/etc/schema-registry/interop/jaas.conf")
                .waitingFor(Wait.forLogMessage(".*Server started, listening for requests.*\\n", 1).withStartupTimeout(Duration.ofMinutes(3)))
                .dependsOn(SharedKsmlInfra.kafka());
        Startables.deepStart(keycloak, apicurioOidc, apicurioTls, mtlsProxy, confluent).join();
    }

    @AfterAll
    static void stopRegistries() {
        for (var container : new GenericContainer<?>[]{confluent, mtlsProxy, apicurioTls, apicurioOidc, keycloak}) {
            if (container != null) container.stop();
        }
    }

    // --- Apicurio --------------------------------------------------------------------------------

    @Test
    void apicurioWithBasicAuthWrites() {
        final var configs = apicurioConfigs(apicurioOidc, false);
        configs.put(SchemaResolverConfig.AUTH_USERNAME, "ksml");
        configs.put(SchemaResolverConfig.AUTH_PASSWORD, "ksml-secret");
        assertThat(write(apicurio(configs))).isNotEmpty();
    }

    @Test
    void apicurioWithAWrongPasswordStops() {
        final var configs = apicurioConfigs(apicurioOidc, false);
        configs.put(SchemaResolverConfig.AUTH_USERNAME, "ksml");
        configs.put(SchemaResolverConfig.AUTH_PASSWORD, "wrong");
        final var notation = apicurio(configs);
        assertThatThrownBy(() -> write(notation))
                .isInstanceOf(SchemaRegistryUnreachableException.class)
                .hasMessageContaining("did not accept KSML's credentials (HTTP 401)")
                .hasMessageContaining("Check the authentication settings of notation '" + ENTRY + "'");
    }

    @Test
    void apicurioWithOAuthWrites() {
        final var configs = apicurioConfigs(apicurioOidc, false);
        configs.put(SchemaResolverConfig.AUTH_TOKEN_ENDPOINT, "http://" + keycloak.getHost() + ":" + keycloak.getMappedPort(KEYCLOAK_HTTP) + "/realms/registry/protocol/openid-connect/token");
        configs.put(SchemaResolverConfig.AUTH_CLIENT_ID, "ksml");
        configs.put(SchemaResolverConfig.AUTH_CLIENT_SECRET, "ksml-secret");
        assertThat(write(apicurio(configs))).isNotEmpty();
    }

    @Test
    void apicurioWithoutCredentialsStops() {
        final var notation = apicurio(apicurioConfigs(apicurioOidc, false));
        assertThatThrownBy(() -> write(notation))
                .isInstanceOf(SchemaRegistryUnreachableException.class)
                .hasMessageContaining("(HTTP 401)");
    }

    @Test
    void apicurioWithTlsWrites() {
        final var configs = apicurioConfigs(apicurioTls, true);
        trustTheServer(configs);
        assertThat(write(apicurio(configs))).isNotEmpty();
    }

    @Test
    void apicurioWithAnUntrustedCertificateStops() {
        final var notation = apicurio(apicurioConfigs(apicurioTls, true));
        assertThatThrownBy(() -> write(notation))
                .isInstanceOf(SchemaRegistryUnreachableException.class)
                .hasMessageContaining("refused the TLS connection")
                .hasMessageContaining("Check the trust store");
    }

    @Test
    void apicurioWithMutualTlsWrites() {
        final var configs = mtlsConfigs();
        configs.put(SchemaResolverConfig.TLS_KEYSTORE_LOCATION, certs.resolve("client.p12").toString());
        configs.put(SchemaResolverConfig.TLS_KEYSTORE_PASSWORD, STORE_PASSWORD);
        configs.put(SchemaResolverConfig.TLS_KEYSTORE_TYPE, "PKCS12");
        assertThat(write(apicurio(configs))).isNotEmpty();
    }

    @Test
    void apicurioWithoutAClientCertificateStops() {
        final var configs = mtlsConfigs();
        final var notation = apicurio(configs);
        assertThatThrownBy(() -> write(notation))
                .isInstanceOf(SchemaRegistryUnreachableException.class)
                .hasMessageStartingWith("KSML schema registry error: Schema registry " + configs.get(SchemaResolverConfig.REGISTRY_URL));
    }

    @Test
    void apicurioThatDoesNotAnswerStopsAfterTenSeconds() throws IOException {
        // The socket accepts the connection, but nothing reads or answers it
        try (var silent = new ServerSocket(0)) {
            final var configs = new HashMap<String, String>();
            configs.put(SchemaResolverConfig.REGISTRY_URL, "http://localhost:" + silent.getLocalPort() + "/apis/registry/v3");
            configs.put(SchemaResolverConfig.AUTO_REGISTER_ARTIFACT, "true");
            assertStopsWithinTheTimeLimit(apicurio(configs));
        }
    }

    // --- Confluent -------------------------------------------------------------------------------

    @Test
    void confluentWithBasicAuthOverTlsWrites() {
        final var configs = confluentConfigs("ksml-secret");
        assertThat(write(confluent(configs))).isNotEmpty();
    }

    @Test
    void confluentWithAWrongPasswordStops() {
        final var notation = confluent(confluentConfigs("wrong"));
        assertThatThrownBy(() -> write(notation))
                .isInstanceOf(SchemaRegistryUnreachableException.class)
                .hasMessageContaining("did not accept KSML's credentials (HTTP 401)")
                .hasMessageContaining("Check the authentication settings of notation '" + ENTRY + "'");
    }

    @Test
    void confluentWithAnUntrustedCertificateStops() {
        final var configs = confluentConfigs("ksml-secret");
        configs.remove("schema.registry.ssl.truststore.location");
        configs.remove("schema.registry.ssl.truststore.password");
        configs.remove("schema.registry.ssl.truststore.type");
        final var notation = confluent(configs);
        assertThatThrownBy(() -> write(notation))
                .isInstanceOf(SchemaRegistryUnreachableException.class)
                .hasMessageContaining("refused the TLS connection");
    }

    @Test
    void confluentWithoutAClientCertificateStops() {
        final var configs = confluentConfigs("ksml-secret");
        configs.keySet().removeIf(key -> key.startsWith("schema.registry.ssl.key"));
        final var notation = confluent(configs);
        assertThatThrownBy(() -> write(notation))
                .isInstanceOf(SchemaRegistryUnreachableException.class)
                .hasMessageStartingWith("KSML schema registry error: Schema registry " + configs.get("schema.registry.url"))
                .hasMessageContaining("refused the TLS connection")
                .hasMessageContaining("when KSML looked up the subject of the topic")
                .hasMessageContaining("Check the trust store and key store settings");
    }

    @Test
    void confluentThatDoesNotAnswerStopsAfterTenSeconds() throws IOException {
        try (var silent = new ServerSocket(0)) {
            // The default retries of the client stay, the time limit covers them
            final var notation = confluent(Map.of("schema.registry.url", "http://localhost:" + silent.getLocalPort()));
            assertStopsWithinTheTimeLimit(notation);
        }
    }

    @Test
    void confluentWithAnUnknownSchemaIdIsAnErrorOfTheRecord() {
        final var configs = confluentConfigs("ksml-secret");
        configs.put("auto.register.schemas", "false");
        configs.put("use.schema.id", "99999");
        final var notation = confluent(configs);
        assertThatThrownBy(() -> write(notation))
                .isNotInstanceOf(SchemaRegistryUnreachableException.class)
                .satisfies(error -> assertThat(causes(error)).hasAtLeastOneElementOfType(RecordSchemaException.class));
    }

    // --- helpers ---------------------------------------------------------------------------------

    private static void assertStopsWithinTheTimeLimit(Notation notation) {
        final var start = System.nanoTime();
        assertThatThrownBy(() -> write(notation))
                .isInstanceOf(SchemaRegistryUnreachableException.class)
                .hasMessageContaining("did not answer within 10 seconds");
        assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(15));
    }

    private static List<Throwable> causes(Throwable error) {
        final var result = new ArrayList<Throwable>();
        for (var cause = error; cause != null && result.size() < 32; cause = cause.getCause()) result.add(cause);
        return result;
    }


    private static GenericContainer<?> apicurio(boolean tls, Map<String, String> env) {
        final var port = tls ? APICURIO_HTTPS : APICURIO_HTTP;
        final var container = new GenericContainer<>(APICURIO_IMAGE)
                .withNetwork(SharedKsmlInfra.network())
                .withExposedPorts(port)
                .withEnv("QUARKUS_PROFILE", "prod")
                .withEnv("APICURIO_STORAGE_KIND", "sql")
                .withEnv("APICURIO_STORAGE_SQL_KIND", "h2")
                .withEnv("QUARKUS_HTTP_PORT", String.valueOf(APICURIO_HTTP))
                .withEnv(env)
                .waitingFor(Wait.forLogMessage(".*Listening on.*\\n", 1).withStartupTimeout(Duration.ofMinutes(3)));
        if (tls) {
            container.withCopyFileToContainer(MountableFile.forHostPath(certs.resolve("server.p12"), 0644), CERTS + "server.p12")
                    .withEnv("QUARKUS_HTTP_SSL_PORT", String.valueOf(APICURIO_HTTPS))
                    .withEnv("QUARKUS_HTTP_INSECURE_REQUESTS", "disabled")
                    .withEnv("QUARKUS_HTTP_SSL_CERTIFICATE_KEY_STORE_FILE", CERTS + "server.p12")
                    .withEnv("QUARKUS_HTTP_SSL_CERTIFICATE_KEY_STORE_PASSWORD", STORE_PASSWORD)
                    .withEnv("QUARKUS_HTTP_SSL_CERTIFICATE_KEY_STORE_FILE_TYPE", "PKCS12");
        }
        return container;
    }

    private static Map<String, String> apicurioConfigs(GenericContainer<?> registry, boolean tls) {
        final var configs = new HashMap<String, String>();
        final var url = (tls ? "https://localhost:" + registry.getMappedPort(APICURIO_HTTPS) : "http://localhost:" + registry.getMappedPort(APICURIO_HTTP)) + "/apis/registry/v3";
        configs.put(SchemaResolverConfig.REGISTRY_URL, url);
        configs.put(SchemaResolverConfig.AUTO_REGISTER_ARTIFACT, "true");
        return configs;
    }

    private static Map<String, String> mtlsConfigs() {
        final var configs = new HashMap<String, String>();
        configs.put(SchemaResolverConfig.REGISTRY_URL, "https://localhost:" + mtlsProxy.getMappedPort(MTLS_PROXY_HTTPS) + "/apis/registry/v3");
        configs.put(SchemaResolverConfig.AUTO_REGISTER_ARTIFACT, "true");
        trustTheServer(configs);
        return configs;
    }

    private static void trustTheServer(Map<String, String> configs) {
        configs.put(SchemaResolverConfig.TLS_TRUSTSTORE_LOCATION, certs.resolve("client-trust.p12").toString());
        configs.put(SchemaResolverConfig.TLS_TRUSTSTORE_PASSWORD, STORE_PASSWORD);
        configs.put(SchemaResolverConfig.TLS_TRUSTSTORE_TYPE, "PKCS12");
    }

    private static Map<String, String> confluentConfigs(String password) {
        final var configs = new HashMap<String, String>();
        configs.put("schema.registry.url", "https://localhost:" + confluent.getMappedPort(CONFLUENT_HTTPS));
        configs.put("basic.auth.credentials.source", "USER_INFO");
        configs.put("basic.auth.user.info", "ksml:" + password);
        configs.put("schema.registry.ssl.truststore.location", certs.resolve("client-trust.p12").toString());
        configs.put("schema.registry.ssl.truststore.password", STORE_PASSWORD);
        configs.put("schema.registry.ssl.truststore.type", "PKCS12");
        configs.put("schema.registry.ssl.keystore.location", certs.resolve("client.p12").toString());
        configs.put("schema.registry.ssl.keystore.password", STORE_PASSWORD);
        configs.put("schema.registry.ssl.key.password", STORE_PASSWORD);
        configs.put("schema.registry.ssl.keystore.type", "PKCS12");
        configs.put("max.retries", "0");
        return configs;
    }

    private static Notation apicurio(Map<String, String> configs) {
        return new ApicurioProtobufNotationProvider().createNotation(new NotationContext(ENTRY, Map.of(), null, null, null, configs));
    }

    private static Notation confluent(Map<String, String> configs) {
        return new ConfluentProtobufNotationProvider().createNotation(new NotationContext(ENTRY, Map.of(), null, null, null, configs));
    }

    private static byte[] write(Notation notation) {
        final var order = new DataStruct(ORDER.schema());
        order.put("id", new DataString("o1"));
        // A new topic per write, so each write registers its own schema
        final var topic = "interop_" + UUID.randomUUID();
        return notation.serde(ORDER, false).serializer().serialize(topic, new RecordHeaders(), order);
    }

    // A server certificate for localhost and a client certificate, each self-signed and trusted by the other side
    private static void makeCertificates() throws IOException, InterruptedException, GeneralSecurityException {
        keytool("-genkeypair", "-alias", "server", "-keyalg", "RSA", "-keysize", "2048", "-validity", "2",
                "-dname", "CN=localhost", "-ext", "SAN=dns:localhost,ip:127.0.0.1",
                "-storetype", "PKCS12", "-keystore", file("server.p12"), "-storepass", STORE_PASSWORD, "-keypass", STORE_PASSWORD);
        keytool("-exportcert", "-alias", "server", "-keystore", file("server.p12"), "-storepass", STORE_PASSWORD, "-file", file("server.crt"));
        keytool("-importcert", "-noprompt", "-alias", "server", "-file", file("server.crt"),
                "-storetype", "PKCS12", "-keystore", file("client-trust.p12"), "-storepass", STORE_PASSWORD);
        keytool("-genkeypair", "-alias", "client", "-keyalg", "RSA", "-keysize", "2048", "-validity", "2",
                "-dname", "CN=ksml", "-storetype", "PKCS12", "-keystore", file("client.p12"), "-storepass", STORE_PASSWORD, "-keypass", STORE_PASSWORD);
        keytool("-exportcert", "-alias", "client", "-keystore", file("client.p12"), "-storepass", STORE_PASSWORD, "-file", file("client.crt"));
        keytool("-importcert", "-noprompt", "-alias", "client", "-file", file("client.crt"),
                "-storetype", "PKCS12", "-keystore", file("server-trust.p12"), "-storepass", STORE_PASSWORD);
        // HAProxy reads PEM: the server certificate with its key, and the client certificate that it trusts
        Files.writeString(certs.resolve("server.pem"), pem("server", true));
        Files.writeString(certs.resolve("client.pem"), pem("client", false));
    }

    private static String pem(String alias, boolean withKey) throws GeneralSecurityException, IOException {
        final var store = KeyStore.getInstance("PKCS12");
        try (var in = Files.newInputStream(certs.resolve(alias + ".p12"))) {
            store.load(in, STORE_PASSWORD.toCharArray());
        }
        final var encoder = Base64.getMimeEncoder(64, "\n".getBytes());
        var result = "-----BEGIN CERTIFICATE-----\n" + encoder.encodeToString(store.getCertificate(alias).getEncoded()) + "\n-----END CERTIFICATE-----\n";
        if (withKey) {
            result += "-----BEGIN PRIVATE KEY-----\n" + encoder.encodeToString(store.getKey(alias, STORE_PASSWORD.toCharArray()).getEncoded()) + "\n-----END PRIVATE KEY-----\n";
        }
        return result;
    }

    private static String file(String name) {
        return certs.resolve(name).toString();
    }

    private static void keytool(String... args) throws IOException, InterruptedException {
        final var command = new ArrayList<>(List.of(Path.of(System.getProperty("java.home"), "bin", "keytool").toString()));
        command.addAll(List.of(args));
        final var process = new ProcessBuilder(command).redirectErrorStream(true).start();
        final var output = new String(process.getInputStream().readAllBytes());
        if (!process.waitFor(1, TimeUnit.MINUTES) || process.exitValue() != 0) {
            throw new IllegalStateException("keytool " + String.join(" ", args) + " failed: " + output);
        }
    }
}
