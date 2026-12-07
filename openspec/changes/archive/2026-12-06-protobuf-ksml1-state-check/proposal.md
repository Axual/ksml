## Why

KSML 2.0 writes Protobuf keys and values in internal topics and state stores with a header of its own, and can not read the registry format that KSML 1.x wrote there. The migration guide tells users to reset the application before the first start on 2.0. A user who forgets this gets no help: a store with a Protobuf value fails at the first old record, and a store with a Protobuf key does not fail at all. KSML never finds the old entries, so counts and aggregates start again from zero without an error.

## What Changes

- At startup, KSML reads the first records of each changelog and repartition topic that holds Protobuf keys or values.
- When such a topic holds Protobuf data that KSML 1.x wrote, KSML stops with an error that names every such topic and says how to reset the application.
- When KSML can not read a topic, it logs a warning and starts anyway.
- The migration guide and the release notes describe the check and what it does not see.

## Capabilities

### New Capabilities

- `protobuf-state-upgrade-check`: The startup check that finds Protobuf data of KSML 1.x in the internal topics of an application.

### Modified Capabilities

None.

## Impact

- Code: `ksml-runner` (new `ProtobufKsml1StateCheck`, called from `KafkaStreamsRunner`), `ksml` (new `ProtobufInternalTopics`, filled by `TopologyBuildContext` and `OperationChain`, read through `TopologyGenerator.protobufInternalTopics()`).
- Startup: one short-lived consumer without a group, only when the topology has such topics. It reads at most 100 records and takes at most 5 seconds for each topic.
- Users: an application with Protobuf state of KSML 1.x that was not reset now stops at startup. After a reset it starts.
- Tests: `ProtobufKsml1StateCheckTest`, and new cases in `ProtobufInternalTopicsTest`.
- Docs: `docs/migration-to-2.0.0.md`, `docs/release-notes.md`.
- No new setting, and no change to the data that KSML writes.
