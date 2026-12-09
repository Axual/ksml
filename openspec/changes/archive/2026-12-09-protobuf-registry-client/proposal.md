## Why

A Protobuf notation calls its schema registry when it writes a record. Before this change, a call could hang for a long time, and an error of the registry (a wrong password, a certificate that KSML does not trust, a server error) followed the error handler. With `continueOnFail`, KSML then skipped every record while the registry was down, and the first line of the error did not name the registry.

## What Changes

- The registry client of a Protobuf notation uses the settings of its serde: authentication, TLS and mTLS, the proxy and the subject naming strategy.
- Each registry call ends after 10 seconds, retries of the registry client included.
- A timeout, HTTP 401, HTTP 403, HTTP 5xx, a TLS error or a network error means that the registry can not be reached. KSML stops, also with `continueOnFail`. A read does not call the registry.
- HTTP 404 for the schema id that a write uses (Confluent `use.schema.id`), and a record header that KSML can not read, are errors of the record. KSML follows the error handler.
- The first line of the error names the registry, the subject or the schema id, and the cause.
- Avro and JSON Schema notations do not change.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `protobuf-notation`: the new requirement for registry errors, and the exception in the error handling requirement.

## Impact

- Code: `ksml-data` (`SchemaRegistryUnreachableException`, `RecordSchemaException`, `DataObjectSerde`), `ksml-data-protobuf` (`RegistryCallGuard`, `ProtobufSerde`), `ksml-data-protobuf-apicurio`, `ksml-data-protobuf-confluent`, and `ErrorHandling` in `ksml`.
- Tests: unit tests for each part, and `ProtobufRegistryInteropIT` with real registries (Apicurio with basic auth, OAuth, TLS and mTLS, Confluent with basic auth and TLS).
- Docs: `docs/reference/configuration-reference.md`, `docs/migration-to-2.0.0.md`, `docs/release-notes.md`.
- Users: a write to a registry that does not answer now stops KSML after 10 seconds. Before, it could wait without an end. Java code that uses the Confluent Protobuf module gets a read and connect timeout of 10 seconds when it sets none.
