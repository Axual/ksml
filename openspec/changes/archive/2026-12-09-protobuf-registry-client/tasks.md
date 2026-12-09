## 1. Errors

- [x] 1.1 Add `SchemaRegistryUnreachableException` and `RecordSchemaException` to `ksml-data`
- [x] 1.2 Let `DataObjectSerde` rethrow `SchemaRegistryUnreachableException` without a wrapper
- [x] 1.3 Stop in `ErrorHandling` when the registry can not be reached, on consume, process and produce

## 2. Registry calls

- [x] 2.1 Add `RegistryCallGuard` with the 10 second limit and the mapping of HTTP status, TLS and network errors
- [x] 2.2 Guard the registry clients of the Apicurio and Confluent Protobuf notation providers
- [x] 2.3 Turn a registry error on write into `SchemaRegistryUnreachableException` with the topic in `ProtobufSerde`

## 3. Tests and docs

- [x] 3.1 Unit tests for the guard, the providers, `ProtobufSerde`, `DataObjectSerde` and `ErrorHandling`
- [x] 3.2 `ProtobufRegistryInteropIT` with Apicurio (basic auth, OAuth, TLS, mTLS) and Confluent (basic auth, TLS)
- [x] 3.3 Describe the registry errors in `docs/reference/configuration-reference.md`, `docs/migration-to-2.0.0.md` and `docs/release-notes.md`
