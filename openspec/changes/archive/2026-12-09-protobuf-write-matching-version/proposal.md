## Why

A topic that another app owns has schemas that the owner registered, often with other comments, options or layout than KSML's local `.proto` file. With auto-registration off, the serializer looked the schema up by its text and failed, or with `find-latest` wrote the id of the newest version, also after the owner added a field. Readers that decode with the schema of the id (the Confluent deserializer, Kafka Connect, ksqlDB, KSML's own check) need the id to name the version that the bytes were written with.

## What Changes

- With auto-registration off, KSML reads the versions of the subject of each output topic at startup, and at the first record of a topic from a topic name extractor.
- KSML takes the newest version whose message has the same shape as the local message, and writes its id in every record.
- No matching version stops KSML at startup, with an error that names the topic, the subject and the first difference.
- Apicurio: the schema check of the serializer is off for this write, and each topic gets its own serializer.
- Confluent: the lookup uses `normalize.schemas: true`, with the shape match when the registry answers `40403`. The write uses `use.schema.id` with `normalize.schemas: false`.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `protobuf-notation`: the new requirement for topics that KSML does not own.

## Impact

- Code: `ksml-data` (`Notation.checkWrite`), `ksml-data-protobuf` (`ProtobufShapeMatch`, `ProtobufVersionPinner`, `ProtobufSerde`, `ProtobufNotation`), `ksml-data-protobuf-apicurio`, `ksml-data-protobuf-confluent`, `ksml` (`ExecutionContext`, `BaseOperation`, `ToOperation`) and `ksml-runner` (`KSMLRunner`, `ExecutableProducer`).
- Tests: unit tests for each part, and `ProtobufWriteMatchingVersionIT` with real Apicurio and Confluent registries.
- Docs: `docs/reference/configuration-reference.md`, `docs/migration-to-2.0.0.md`, `docs/release-notes.md`.
- Users: a KSML app that writes to a topic it does not own now stops at startup when no registered version has the shape of its local message.
