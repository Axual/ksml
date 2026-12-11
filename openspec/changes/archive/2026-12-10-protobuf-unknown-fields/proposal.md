## Why

A producer can write a Protobuf record with a newer schema than the local `.proto` of KSML. KSML lost the fields that it did not know, and it read a record silently wrong when a field had changed its type in the producer's schema.

## What Changes

- KSML keeps the fields that the local message does not have, and writes them back when the record goes to a topic of the same message. A Python dict of a Protobuf message gets the keys `@descriptor` and `@unknown`.
- KSML warns, with a rate limit, and counts it when a Python function returns a dict without the unknown fields of its input.
- KSML checks the producer's schema of each schema id once, and fails or warns on a difference (`writerSchemaCheck: fail` or `warn`).
- New metrics: `protobuf_dropped_fields`, `protobuf_writer_schema_differences`, `protobuf_newer_schemas`.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `protobuf-notation`: unknown fields, the writer schema check, and the value `warn` of `writerSchemaCheck`.
- `python-data-mapping`: the keys `@descriptor` and `@unknown` of a Protobuf dict.

## Impact

- Code: `ksml-data` (hidden keys, the mapper, the serdes), `ksml-data-protobuf`, `ksml-data-protobuf-apicurio`, `ksml-data-protobuf-confluent`, `ksml` (the check of function results), `ksml-runner` (metric help texts).
- Tests: unit tests for the mapper, the check, the compare and the warning; the conformance suite.
- Docs: `docs/reference/data-and-formats-reference.md`, `docs/reference/metrics-reference.md`, `docs/reference/configuration-reference.md`, `docs/migration-to-2.0.0.md`, `docs/release-notes.md`.
- Users: records of a producer schema with a changed field type now fail by default.
