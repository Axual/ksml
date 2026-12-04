# Proposal

## Why

A stateful operation (`count`, `reduce`, joins, `toTable`, `suppress`) without a declared store gets a name that Kafka Streams generates from a counter that runs across the whole topology, for example `KSTREAM-AGGREGATE-STATE-STORE-0000000001`. Adding a pipeline above it moves the counter, so the store and its changelog topic get a new name and the state silently restarts from zero. The old changelog topic is left behind, and nothing warns about it.

Repro from the ticket: pipeline `count_clicks` counts `a=2, b=1`. After adding pipeline `count_pages` above it and restarting, the expected counts are `a=4, b=2`, but the result is `a=2, b=1`, because the store became `...-0000000009` (AXPD-12452).

KSML already gives operations stable processor names from the pipeline and step. It can give their stores and internal topics stable names too, which Kafka Streams can't do for the user.

## What Changes

- **BREAKING** A stateful operation without a declared store gets a store named by KSML instead of Kafka Streams: the namespace, the pipeline name and the operation type (for example `myapp_count_clicks_count`). A second operation of the same type without a name in the same pipeline stops the definition, because its name would follow the order of these operations. Adding, removing or reordering pipelines, or adding stateless steps, no longer renames the store. A step `name:` or a `store.name` still wins. Stores that KSML 1.x left unnamed get a new name once, so they start empty in 2.0 unless the user pins the old name (see the migration guide).
- **BREAKING** Internal topics that Kafka Streams names from the same counter get stable names the same way: the subscription and response topics of foreign-key table joins, and the repartition topics of joins and `repartition`.
- **BREAKING** Operations with a store (count, aggregate, reduce, joins, `toTable`, ...) and without `name:` are named the same way, instead of `<namespace>_step<n>` with a counter across the topology. Kafka Streams names the foreign-key join topics and subscription store, and the stream-table join repartition topic, after the operation, so these names change once in 2.0 and are stable afterwards.
- Before Kafka Streams starts, the runner checks that every internal topic name, with the application id and the Axual topic prefix, fits in Kafka's 249 characters, and stops with an error naming the step if it doesn't. Names are not shortened or hashed.
- Generated stores are built from their name and serdes only (`Materialized.as(name)`), so Kafka Streams chooses the store type (`dsl.store.suppliers.class`), the format, caching and logging, as it does without a `Materialized`: by default persistent, logged, timestamped and cached. Only the name changes.
- KSML logs every generated store and internal topic name at startup (INFO), so users can find them and pin them with an explicit name.
- Every store that KSML 1.x left unnamed can be named in YAML, so users can keep its state on the upgrade by setting the old `KSTREAM-...` name. Where a store can't be named, the docs say that it resets.
- On the first start, KSML stops when KSML 1.x left state, local files or a changelog topic, of a store that no step uses, and names the setting that keeps it. `ksml.allowUnusedKsml1State: true` starts without that state on purpose. On every start, KSML warns about internal topics of the application that no step uses.
- The KSML tests run with `ensure.explicit.internal.resource.naming=true`, so a store or topic that Kafka Streams still names fails the build. The runner doesn't set it; users can enable it in their Kafka config.
- Documentation explains how names are generated, which changes keep state, why naming stores is still the safest choice, and how to keep the state of unnamed 1.x stores.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `state-store-configuration`: adds how KSML names stores and internal topics that the definition doesn't name, leaves generated stores out of the upgrade check, and checks the state that KSML 1.x left under its names.

## Impact

- Code: `ksml` `BaseOperation` (`materializedOf`, `streamJoinedOf`, `repartitionedOf`, the table join paths), the stateful operations (count, aggregate, reduce on grouped, windowed and session streams and tables, `toTable`, `suppress`, joins, `repartition`), `TopologyBuildContext` (a helper that generates store definitions and names), `TopologyResources` (unique names), `TopologyGenerator` (store registration, the upgrade check and the startup log).
- Runtime: applications with unnamed stores get new store names, changelog topics and repartition topics once on the upgrade to 2.0. Their state starts empty unless they pin the old names. The old topics stay behind until the user deletes them.
- Tests: topology comparison tests for added, removed and reordered pipelines; a check that no example or docs definition has a `KSTREAM-`/`KTABLE-` store or topic; `ksml-integration-tests` gets the ticket's repro and a 1.x migration test; a parity case.
- Docs: `docs/reference/state-store-reference.md`, `docs/migration-to-2.0.0.md`, `docs/release-notes.md`.
- Dependencies: none new. `ensure.explicit.internal.resource.naming` is in Kafka Streams since 4.1 (KIP-1111); KSML uses 4.4.0.
- Builds on the store defaults of `store-kafka-streams-defaults` (#767).
