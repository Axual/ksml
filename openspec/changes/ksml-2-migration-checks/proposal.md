## Why

KSML 2.0 shows its key changes to Kafka Streams (AXPD-12893). Kafka Streams then puts some repartition topics in another place, and gives them other names. For an application that already runs on KSML 1.x, records left in a 1.x repartition topic are lost, processed twice or skip a step, and a store whose step moved keeps 1.x state in the wrong partitions. Nothing checked this: the upgrade guide asked the team to drain the lag by hand, and the local check of the first start reads only the state directory, which is empty with an `emptyDir` or on a new pod (AXPD-13074).

## What Changes

- Before Kafka Streams starts, KSML checks Kafka until the application is migrated:
  - C3: the consumer group has no members, so KSML 1.x doesn't run.
  - C1: a store whose step moved has no records in its changelog and no local files.
  - C2: the topics at risk have no records after the committed offset. These are the repartition and subscription topics that no step reads, and the repartition topics with moved steps.
- KSML creates a compacted state topic `<application.id>-ksml-state` for every application, and writes the marker `migration/2.0-repartition` to it after a good first start. Later starts skip C3, the changelog part of C1, and C2, so they read no topic for these checks.
- KSML reads the key `ksml/min-level` of the state topic, and stops when a later release raised the level. KSML 2.0 never writes it.
- The startup steps get a fixed order: first all checks that can stop, with one joined message, then the descriptor check of the Protobuf state, then the steps that change state, with the marker last. A stop changes nothing.
- The new runner setting `ksml.skipMigrationChecks` (default false) skips C1, C2 and C3 on purpose and writes the marker, for an application that was drained and cleaned up by hand.
- All startup checks share one deadline: the limit after the JVM started (the new runner setting `ksml.startupChecksTimeoutSeconds`, 90 seconds by default), but at least 30 seconds for the checks.
- KSML lists the topics on every start of every application, and stops when the listing fails. `allowUnusedKsml1State` no longer lets such a start go on.
- **BREAKING**: an unused repartition or subscription topic with records after the committed offset now stops the start; before, it only gave a warning. A KSML 1.x instance that still runs stops the start of 2.0.

## Capabilities

### New Capabilities

- `migration-checks`: the checks C1, C2 and C3, the state topic and its records, the marker, the order of the startup steps and the shared deadline.

### Modified Capabilities

- `state-store-configuration`: the topic listing on every start, the stop on a failed listing without `allowUnusedKsml1State`, the stop on unused internal topics with records, and the name length check of the state topic.
- `protobuf-state-upgrade-check`: the Protobuf 1.x check and the descriptor check use the shared deadline, and the descriptor check runs after all other startup checks passed.

## Impact

- Code: `ksml-runner` (`StartupChecks`, `StartupProblems`, `StartupDeadline`, `StartupAdmin`, `KafkaStateTopic`, `StateRecords`, `GroupCheck`, `MovedStoreCheck`, `LagCheck`, `TopicReader`, `KafkaStreamsRunner`, `KafkaDescriptorTopic`, `ProtobufKsml1StateCheck`, `KSMLConfig`, `KSMLRunner`), the Helm chart (`ksmlRunnerConfig.startupChecksTimeoutSeconds`), `ksml` (`StoreUpgrade` split into check and apply, `RepartitionPlacement`, `MigrationPlacement`, the key and value changes of the operations), `ksml-client` (`ResolvingAdmin.describeStreamsGroups`).
- Tests: unit tests for each check, the state topic, the records, the shared deadline and the placement rule; `KafkaStreamsRunnerMigrationTest`; changed setup of the runner tests; a new `MigrationChecksUpgradeIT` with a KSML 1.x image.
- Docs: `docs/migration-to-2.0.0.md`, `docs/reference/configuration-reference.md`, `docs/release-notes.md`, the list of keys of the state topic in `developerdocs/`.
- Users: every application needs Create, Read and Write on `<application.id>-ksml-state`, and Read on the group `<application.id>`. DescribeConfigs on the topic is advised. The first 2.0 start stops while KSML 1.x still runs.
