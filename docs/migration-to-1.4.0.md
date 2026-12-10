# Upgrading to 1.4.0

KSML 1.4.0 moves the Apicurio notations (`apicurio_avro`, `apicurio_jsonschema`, `apicurio_protobuf`) from the Apicurio Registry 2 client to the Apicurio Registry 3 client. To make this possible, it also upgrades Protobuf to 4.x and Wire to 6.x. Nothing else changes: KSML 1.4.0 has the same Kafka, Jackson and GraalVM versions as 1.3.x.

If you do not use an Apicurio notation, you have nothing to do.

## What to change

* Update every Apicurio registry URL to the `/apis/registry/v3` endpoint.
* Rename the Apicurio basic-auth keys from `apicurio.auth.*` to `apicurio.registry.auth.*`.
* Replace any `apicurio.registry.auto-register.if-exists: RETURN` with a valid v3 value such as `FIND_OR_CREATE_VERSION`.
* Remove `apicurio.registry.as-confluent`, and replace `Legacy4ByteIdHandler` with `Default4ByteIdHandler` if you set `apicurio.registry.id-handler` yourself.
* Move Apicurio TLS settings from `apicurio.registry.request.ssl.*` to `apicurio.registry.tls.*`.

## Apicurio Registry 3 in detail

KSML 1.4.0 upgrades to the Apicurio Registry 3 client. Point `apicurio.registry.url` at the `/apis/registry/v3` endpoint of an Apicurio 3.x server. The client can still fall back to the v2 API when the URL contains `/apis/registry/v2`, or when you set `apicurio.registry.url.version` to `2`, but KSML 1.4.0 is only tested against Apicurio 3.x and we do not support that path. If you cannot upgrade your registry yet, stay on KSML 1.3.x.

### Registry URL must use the v3 endpoint

Use the v3 endpoint. The v2 endpoint is not tested or supported by KSML 1.4.0.

Update the `apicurio.registry.url` in your schema registry config:

```yaml
# Before (KSML 1.3.x)
apicurio.registry.url: http://schema-registry:8081

# After (KSML 1.4.0)
apicurio.registry.url: http://schema-registry:8081/apis/registry/v3
```

If you use the Confluent-compatible endpoint of Apicurio, that path stays `/apis/ccompat/v7`.

### Basic-auth config keys were renamed

Apicurio v3 renamed the basic-auth keys. KSML no longer maps these keys itself, it passes them straight to Apicurio.

Update the keys:

```yaml
# Before (KSML 1.3.x)
apicurio.auth.username: my-user
apicurio.auth.password: my-secret

# After (KSML 1.4.0)
apicurio.registry.auth.username: my-user
apicurio.registry.auth.password: my-secret
```

To protect you from a silent failure, KSML now stops at startup with a clear error if it still finds the old `apicurio.auth.username` or `apicurio.auth.password` keys. This is on purpose: if the old keys were simply ignored, KSML would connect without a login and you would only find out later with a `401` error.

### The `auto-register.if-exists` values changed

Apicurio v3 changed the accepted values for `apicurio.registry.auto-register.if-exists`. The old `RETURN` value is gone. The valid values are now `FAIL`, `CREATE_VERSION` and `FIND_OR_CREATE_VERSION`. Apicurio validates this value at startup even when auto-register is off, so a stale value fails the serde immediately.

```yaml
# Before (KSML 1.3.x)
apicurio.registry.auto-register.if-exists: RETURN

# After (KSML 1.4.0)
apicurio.registry.auto-register.if-exists: FIND_OR_CREATE_VERSION
```

### The id-handler settings changed

Apicurio v3 dropped the `apicurio.registry.as-confluent` key, and removed the `Legacy4ByteIdHandler` class. The payload id format is now set by `apicurio.registry.id-handler` and `apicurio.registry.use-id` alone.

KSML sets both for you, so most users have nothing to do. But KSML never overwrites a value you set yourself, so a leftover v2 setting would quietly change your wire format or fail when the serde tries to load a class that is gone. KSML therefore stops at startup if it still finds either of them.

```yaml
# Before (KSML 1.3.x)
apicurio.registry.as-confluent: true
apicurio.registry.id-handler: io.apicurio.registry.serde.Legacy4ByteIdHandler

# After (KSML 1.4.0): drop as-confluent, and use the new handler if you set one at all
apicurio.registry.id-handler: io.apicurio.registry.serde.Default4ByteIdHandler
```

### The Apicurio on-wire format is unchanged

Good news: nothing to do here. The Apicurio notations (`apicurio_avro`, `apicurio_jsonschema`, `apicurio_protobuf`) keep the same on-wire format as KSML 1.3.x.

KSML still sets the Apicurio serde options explicitly (now using the Apicurio v3 config keys) so the format is pinned by KSML rather than left to Apicurio's defaults: the schema id is a 4-byte content id in the message payload, headers are off. We verified this on KSML 1.4.0 for all three notations: the message value starts with a `0x00` magic byte, then a 4-byte schema id, then the payload, and no schema id is written into Kafka headers. So existing topics keep working and you do not need to reprocess them.

If you deliberately want the header-based id format instead, set `apicurio.registry.headers.enabled: true` in the notation config; KSML only applies the payload-id defaults when headers are off, and your own settings always win.

### Resolving pre-registered schemas (issue #290)

KSML keeps defaulting `apicurio.registry.find-latest` to `true` for `apicurio_avro` (Avro only), so that with auto-register disabled and a pre-registered schema, the serializer resolves the artifact by its coordinates instead of by its content. This is the same default that was introduced in KSML 1.3.0, and it keeps working on Apicurio v3. You do not need to change anything for this. If you had set `find-latest` yourself, KSML still respects your value.

### TLS and mutual TLS settings

Apicurio v3 has its own TLS settings. KSML stops at startup when it finds an Apicurio v2 `apicurio.registry.request.ssl.*` key, so move the trust store to the v3 keys:

```yaml
apicurio.registry.tls.truststore.location: /path/to/truststore.jks
apicurio.registry.tls.truststore.password: my-secret
apicurio.registry.tls.truststore.type: JKS   # JKS, PKCS12 or PEM
```

For a registry that requires mutual TLS, set the client certificate with the Apicurio v3 key store keys:

```yaml
apicurio.registry.tls.keystore.location: /path/to/keystore.jks
apicurio.registry.tls.keystore.password: my-secret   # also unlocks the private key
apicurio.registry.tls.keystore.type: JKS             # JKS (default), PKCS12 or PEM
# For a PEM certificate and key, instead of the key store:
# apicurio.registry.tls.client-certificate: /path/to/client.crt   # file path or PEM content
# apicurio.registry.tls.client-key: /path/to/client.key           # file path or PEM content
```

KSML creates the registry client when it starts, so incomplete TLS settings stop KSML at startup.
