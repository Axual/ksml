# Tasks

Each implementation task follows TDD: first commit the failing test, then the fix that makes it pass.

## 1. Preparation

- [x] 1.1 Print `topology.describe()` for the ticket's repro definition (v1 and v2) and record the current operation, store and topic names in design Open Questions. Verify the v2 store of `count_clicks` has a different `KSTREAM-...` name than in v1.
- [x] 1.2 Check in the Kafka Streams 4.4 code whether the name counter advances only for generated names, and whether processor and store names may be equal. Record the answers in design Open Questions.

## 2. Generated store names (design D1, D2)

- [x] 2.1 Add a failing unit test that builds the repro's v1 and v2 definitions and compares `topology.describe()`: the stores and topics of `count_clicks` must match. Add cases for removing and reordering pipelines, for a `peek` added at the start of the pipeline, and for two `count` operations in one pipeline (`_2`). Verify the tests fail for the right reason.
- [x] 2.2 Name operations with a store and without `name:` with scheme B (`storeOperationConfig`, `dualStoreOperationConfig`; design D2 "Store operations are named with scheme B too"). Add parser tests: the name doesn't change when a pipeline is added above or a `peek` is added before the operation, and a second operation of the same type gets `_2`. Verify they pass.
- [x] 2.3 Add the store helper on `TopologyBuildContext`: the generated store takes the operation name (scheme B, or the step `name:`), with the operation's key and value types and no other options; validated with `Named.validate`; a collision with another store, with `.` and `_` treated as the same character, fails instead of getting a suffix (design D2 "Collisions fail"); `store.name` wins. Add unit tests for the naming rules. Window and session stores need the retention and window size of the windowing, so their helpers come with 2.4.
- [x] 2.3a Name a declared store without `store.name` (an inline `store:` with options only) after its operation too. Today the store parser falls back to the step position without namespace (`step2`), so two pipelines with such a store at the same step conflict, and adding a step renames it. Add failing tests first (pipeline added above, `peek` added, two pipelines with an unnamed inline store at the same step), then the fix. Applies to operations with one store; the stores of stream-stream joins are named in 3.2.
- [x] 2.4 Use the helper for count and reduce on grouped streams and tables, time windows and session windows (`StoreOperation.*StoreOrGenerated`). Generated window and session stores get the window size and retention that Kafka Streams would give them, which the windowed stream wrappers carry. `aggregate` always declares a store (the parser requires one), so it has nothing to generate; its unnamed inline store is named in 2.3a. Verify the 2.1 tests pass for these operations. Run the tests on GraalVM: on another JDK the `KSMLTest` and docs example tests are skipped.
- [x] 2.5 Use the helper for `toTable`, which then always has a store (design D1). Name `suppress` with scheme B instead of the long name, because its buffer is state and the long name moves when a step is added before it (decided in this task; migration note in design). Add tests and verify they pass.
- [x] 2.6 Add a test that a `count` without a store gets a persistent, timestamped, cached and logged store (spec "Generated stores use the declared store defaults"). Verify it passes. Checked on the stores Kafka Streams builds (`TopologyTestDriver`, store layers), also for windowed and session `count`.

## 3. Joins and internal topics (design D1)

- [x] 3.1 Add failing tests that the stores and repartition topics of stream-stream joins, and the subscription and response topics, the subscription store and the result store of foreign-key table joins, keep their names when a pipeline is added above and when a `peek` is added before the join. Verify they fail.
- [x] 3.2 Name the join stores (`StreamJoined.withStoreName`), also a `thisStore` / `otherStore` declared without a name (they still take the step position, 2.3a), the foreign-key join topics and subscription store (`TableJoined.withName`), the foreign-key join result store (`Materialized`) and the repartition topics of joins and `repartition` (`Repartitioned.withName`) with the generated names. Verify the 3.1 tests pass.
  Found: the foreign-key join topics and subscription store and the stream-table join and stream-stream join repartition topics were already stable since 2.2 (they use the operation name). Stream-stream joins require both stores, so only stores declared without a name were left: they get `<operation>_this` and `<operation>_other` (user decision). `repartition` is named with scheme B and always passes `Repartitioned`. No double count of the per-type counter was seen for joins.
- [x] 3.3 Check that tables and global tables under `tables:` / `globalTables:` without a store keep the topic as store name. Verify with an existing or new test.
  Found: they get an in-memory store named after the topic (`TopologyBuildContext.getStreamWrapper`), so nothing changes. New test `TopologyGeneratorStableStoreNamesTest.tablesWithoutStoreAreNamedAfterTheirTopic`; checked that it fails when the name changes.

## 4. Safety net (design D4)

- [x] 4.1 Set `ensure.explicit.internal.resource.naming=true` in the topology tests (not in the runner). Fix every place it reports. Verify `mvn -pl ksml test` passes.
  Found: nothing to fix, groups 2 and 3 already name every store and internal topic. The tests build KSML topologies with `testutil.TestStreamsBuilder`; the parity reference side (plain Kafka Streams) keeps the default, so its unnamed resources still only log a warning. `TestStreamsBuilderTest` checks that the builder fails on an unnamed `count`.
- [x] 4.2 Add a test that builds every example and docs definition and asserts that no `KSTREAM-`/`KTABLE-` store or topic name remains. Verify it passes.
  Found: `ExampleDefinitionsNamingTest` builds 253 definitions (`examples/`, `docs/`, both `docs-examples` directories) with the 4.1 test builder, schema names replaced by stand-ins. All pass; checked that a store named `KSTREAM-...` fails it. Only `introduction/example-pipeline-definition.yaml` is left out: it is a pipeline without its streams. Three docs definitions that did not build were fixed in a separate commit.
- [x] 4.3 Log every generated store and internal topic name at startup (INFO), with its pipeline and step. Add a test on the log output. Verify it passes.
  Done: `GeneratedNames` logs one line per operation without `name:` that has generated stores or internal topics (user decision: per operation, changelogs explained once in the header). `TopologyResources` records the generated operation names (and the `_this` / `_other` store names made from them); the names in the built topology are matched to them. Test: `TopologyGeneratorGeneratedNamesLogTest`.
- [x] 4.4 Log the operations with a number in their generated name (`_2`, `_3`) once more at WARN, because adding or removing an operation of the same type before them moves their state (review of AXPD-12452). Add a test on the log output. Verify it passes.
  Done: `GeneratedNames.log` warns for the operations whose name ends in `_<type>_<n>`. Tests: `TopologyGeneratorGeneratedNamesLogTest` (two counts warn; no warning when the first count has `name:` or the second has a store name).
- [x] 4.5 Stop with an error instead of the WARN of 4.4, because a WARN is easy to miss and the data is wrong without it (review 07 of AXPD-12452, user decision). Add tests and update the docs. Verify `mvn -pl ksml test` and `ExampleDefinitionsNamingTest` pass.
  Done: `GeneratedNames.checkNumbered` throws a `TopologyException` that lists the numbered operations and the earlier ones of the same type. Tests: `TopologyGeneratorGeneratedNamesLogTest` (two counts fail; the `name:` from the error makes it start; no error when the first count has `name:` or the second has a store name), `TopologyGeneratorStableStoreNamesTest.secondCountInPipeline`. No example or docs definition had two unnamed steps of the same type in a pipeline.

## 4a. Name length (design D7)

- [x] 4a.1 Have `TopologyGenerator` keep every generated name with its pipeline, step and the longest Kafka Streams suffix of its operation. Add a generator test with a foreign-key join, a stream-table join and a `count`.
  Done: `TopologyGenerator.generatedNames()` returns the `GeneratedNames.Operation`s of 4.3; `longestTopic(applicationId)` is the longest of the operation's internal topics from the built topology and its stores' changelog topics, so no suffix table is needed. Test: `TopologyGeneratorGeneratedNamesTest`. Replaced in 4a.2 by `TopologyGenerator.internalTopics()`, which also has the topics of named steps and stores (user decision: check all internal topics).
- [x] 4a.2 Add failing `KafkaStreamsRunner` tests: with `axual.topic.pattern` set, a name whose full topic (prefix, application id, name, suffix) is longer than 249 characters stops the start with an error naming the pipeline, the step and the full topic name; names that fit start, unchanged. Then add the check before `KafkaStreams` is created, resolving the prefix with the configured pattern. Verify the tests pass.
  Done: `InternalTopics` lists every store's changelog and every topic named after an operation or store, with its origin (`pipeline "p", step2 (join)` or `store "x"`). `KafkaStreamsRunner.checkInternalTopicNames` resolves each with the configured topic resolver and stops with a `TopologyException` listing every name over 249 characters. Tests: `KafkaStreamsRunnerTopicNameLengthTest` (foreign-key join too long / fits unchanged, long step `name:`, long store name), `TopologyGeneratorGeneratedNamesTest` (the internal topics of a count, a foreign-key join, a stream-table join and a table).

## 5. Nameable 1.x stores (design D3)

- [x] 5.0 Check that `name: step1` (or `step1_001`) on a foreign-key join or stream-table join step gives the 1.x operation name, subscription store and topics again, and record what happens to the join's result store in design D3.
  Found: it does, for both joins, also with `_001` for a second pipeline (`TopologyGeneratorStableStoreNamesTest.foreignKeyJoinNamedAsInOneDotX`, `streamTableJoinNamedAsInOneDotX`). The foreign-key join's result store then takes the operation name (`myapp_step2`), not its 1.x `KTABLE-FK-JOIN-OUTPUT-STATE-STORE-<n>` name; the join's `store` field can name it (checked in 5.1).
- [x] 5.1 For each place in D1, check that YAML can set the store name: `store` on count/aggregate/reduce and `tables:`, `thisStore`/`otherStore` on stream-stream joins, and the shared outer-join store, the foreign-key join subscription store, `toTable` and `suppress`. Record the result in design D3.
  Found: every store 1.x generated can get its 1.x name back. `store.name` on count, reduce, aggregate (also windowed and session), `toTable` and the foreign-key join result store; `name:` on the step for the foreign-key join subscription store (5.0) and `suppress` (2.5). The shared store of a left or outer stream-stream join is named after `thisStore` by Kafka Streams, in 1.x too, so it keeps its name with `thisStore`. A store under `tables:` is always named after its topic (`store.name` is ignored, as in 1.x), so it has no generated name. Tests: `TopologyGeneratorStableStoreNamesTest.storePinnedToOneDotXName`, `tableWithStoreIsNamedAfterItsTopic`.
- [x] 5.2 Where a store can't be named, add a field (with parser, JSON schema and docs) or document that it resets. Verify the parser tests pass.
  Found: nothing to do, 5.1 found a way to name every store, and none resets.

- [x] 5.3 Give a window or session store declared on a windowed `count`, `reduce` or `aggregate` (also cogrouped) without `retention` the retention that Kafka Streams gives a store it builds for those windows, and a window store without `windowSize` the window size of the windows, as generated stores get (2.4). Found in 7.2: a 1.x store pinned with only `name` and `type` stopped the start (retention 0), and without `windowSize` the store fails on the first record. Add failing tests first, then the fix with spec, design D3 and docs. Verify the tests pass.
  Done: `StoreOperation.materializedOf` builds a declared window or session store with the retention and window size of its windows (`withDefaults`), and registers it as declared. Tests: `DeclaredWindowStoreDefaultsTest`.

## 6. Store upgrade check (design D5)

- [x] 6.1 Add a failing `TopologyGenerator` test: a generated store is in `kafkaStreamsCreatedStores` and not in `userStateStores` or `upgradeCheckedStores()`; a store pinned to a `KSTREAM-...` name stays in `upgradeCheckedStores()`. Then change the registration. Verify the test passes.
  Done: `TopologyGenerator.create` leaves stores with a generated name (`StateStoreDefinition.generatedName`) out of `upgradeCheckedStores()`, also a declared store without `store.name`. They were already not in `userStateStores`. Test: `TopologyGeneratorUpgradeStoresTest.generatedStoresAreNotUpgradeChecked` (a `count` without a store, one with an unnamed store, one pinned to `KSTREAM-AGGREGATE-STATE-STORE-0000000001`).
- [x] 6.2 Add a failing `StoreUpgrade` test: a store pinned to a name that Kafka Streams generated in 1.x (`KSTREAM-AGGREGATE-STATE-STORE-0000000001`, `KTABLE-...`) that leaves out `logging` and has 1.x local state does not stop the first start, because Kafka Streams gave it a changelog in 1.x; a store whose name only starts with `KSTREAM-` still does. Then leave such stores out of the check for stores without a 1.x changelog. Verify the test passes. Found in task 8.2: the procedure pins `name` and `type` only, and with the 1.x local state kept (a persistent volume) the check stopped and advised `logging: false`. The integration test of 7.2 does not cover it (user decision): KSML 1.3.2 doesn't close Kafka Streams when it stops, so a short run leaves no `.sst` files and the check never fires.
- [x] 6.3 Add a failing `StoreUpgrade` test: a store declared in an operation without a name, which 2.0 names after the pipeline, stops the first start when there is local state under the name KSML 1.x gave it (the step, `step2`), and changes nothing. Then keep the 1.x name in the store definition and check it. Verify the test passes. Found in the review of AXPD-12452 (user decision).
  Done: `StateStoreDefinition.ksml1Name`, `StoreUpgrade` stops with the advice to set `name: step2` or delete the files (commit 60dfd386). Tests: `StoreUpgradeTest.stopsForStateUnderKsml1NameOfStoreDeclaredWithoutName`, `startsWithoutStateUnderKsml1Name`.
- [x] 6.4 Add a failing `StoreUpgrade` test: local state of a store that Kafka Streams named in 1.x (`KSTREAM-AGGREGATE-STATE-STORE-0000000003`) that the topology doesn't have stops the first start, and changes nothing; a store that is still in the topology, or has no data, doesn't. Then give the check the names of all stores of the topology. Verify the test passes. Found in the review of AXPD-12452 (user decision): the store of a step with a `name:` but without `store` started empty without an error.
  Done: `TopologyGenerator.storeNames()`, `StoreUpgrade` stops with the advice to pin the name with `store` or delete the files (commit 9071b1b5). Tests: `StoreUpgradeTest.stopsForStateOfUnusedGeneratedStore`, `startsForGeneratedStoreInTopologyOrWithoutData`, `TopologyGeneratorUpgradeStoresTest.storeNames`, and through the runner `KafkaStreamsRunnerStoreUpgradeTest` (commit 3e763006).
- [x] 6.5 Add a failing `StoreUpgrade` test: local state of the subscription store of a foreign-key join that KSML 1.x named after its step (`myapp_step2-subscription-store`, `myapp_step2_001-subscription-store`) that the topology doesn't have stops the first start, and changes nothing. Then check these names too. Verify the test passes. Found in the review of AXPD-12452 (user decision): the migration guide promised the check for every store that the definition no longer uses.
  Done: `StoreUpgrade` stops with the advice to set `name: step2` on the join or delete the files (commit 6843c1ac). Tests: `StoreUpgradeTest.stopsForStateOfUnusedKsml1SubscriptionStore`, `startsForKsml1SubscriptionStoreInTopology`, `KafkaStreamsRunnerStoreUpgradeTest.stopsForUnusedKsml1SubscriptionStore`, `startsForForeignKeyJoinWithKsml1Name`.

## 7. Integration tests

- [x] 7.1 Add the ticket's repro as an integration test, based on the `WindowStoreUpgradeIT` setup: run v1, count, stop, add pipeline `count_pages` above, restart, expect `a=4, b=2`. Verify it passes.
- [x] 7.2 Add an integration test for the 1.x migration procedure: state that KSML 1.x wrote under a `KSTREAM-...` store name is restored when the 2.0 definition sets `store.name` to that name. Include a windowed and a session store. Verify it passes.
- [x] 7.3 Add a parity case to the parity suite (`ksml/src/test/java/io/axual/ksml/parity`, after C47) for adding a pipeline above a stateful one. Verify it passes.

## 8. Docs

- [x] 8.1 `docs/reference/state-store-reference.md`: how names are generated, which changes keep state (the table of design D2), why naming stores is still safest, and B's ⚠️ case. Check the references of design D2 before quoting them. Verify the docs build.
- [x] 8.2 `docs/migration-to-2.0.0.md`: the procedure of the design Migration Plan, the renamed repartition and foreign-key join topics and subscription stores (and how `name:` on the step keeps them), the new processor names of store operations, and deleting the old topics. Verify the docs build.
- [x] 8.3 `docs/release-notes.md`: the breaking rename, the startup log, the name length check, and `ensure.explicit.internal.resource.naming`. Verify the docs build.
- [x] 8.4 `docs/reference/state-store-reference.md` and `docs/reference/configuration-reference.md` (Axual section): the name length budget with the Axual topic prefix, and that a shorter `name:` on the step fixes a too long name. Verify the docs build.

## 9. Integration verification

- [x] 9.1 Run the full Maven build (`mvn clean verify`) for all modules. Verify it passes.
- [x] 9.2 Run the ticket's Docker reproduction with the KSML runner. Verify `a=4, b=2`, and the logged generated names.
- [x] 9.3 Run `openspec validate stable-store-names --strict`. Verify it reports no issues.

## Workflow follow-up

- Share the change with the ticket reporter for review before or alongside the PR.
- Archive the change (`/opsx:archive`) in the ticket's PR after review.
