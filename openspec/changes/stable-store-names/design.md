# Design

## Context

See proposal.md (Why) for motivation, and the delta spec for the required behavior.

How stores and internal topics are named today (Kafka Streams 4.4.0):

```
 pipeline step (YAML)
        |
        v
 OperationParser.operationConfig     processor name from namespace + parse path
        |                            (pipeline + step index) + type, or the step's `name:`
        v
 BaseOperation
   |-- groupBy: Grouped.as(name)     repartition topic stable already
   |-- materializedOf(store)         declared store -> Materialized.as(supplier)
   |                                 no store       -> null
   v
 count(named) / aggregate(...) / join(...) without Materialized
        |
        v
 Kafka Streams generates the name from a topology-wide counter:
 KSTREAM-AGGREGATE-STATE-STORE-0000000001, ...-changelog, ...-repartition
```

Facts that shape the approach:

- Operations without a store have stable processor names. `OperationParser.operationConfig(...)` builds them from the namespace, the parse path (pipeline and step index) and the type, or takes the step's `name:` (`TopologyResources.getUniqueOperationName`), for example `myapp_pipelines_count_clicks_via_step3_toStream`.
- Operations with a store (`storeOperationConfig`, `dualStoreOperationConfig`: count, aggregate, reduce, joins, `toTable`, ...) do **not**. Without `name:` they take the short default name, the step index only (`myapp_step2`), and `getUniqueOperationName` adds a counter across the whole topology when another pipeline has a store operation at the same step (`myapp_step2_001`). So their processor names, and the internal topics Kafka Streams derives from them (foreign-key join subscription and response topics, the repartition topic of a stream-table join), move when a pipeline is added above, and they don't show the pipeline. Found in task 1.1.
- `reduce` on a grouped stream without a store passes no `Named` at all (Kafka Streams has no `reduce(reducer, named)`), so its processor is `KSTREAM-REDUCE-<n>`.
- `groupBy` and `groupByKey` pass the operation name to `Grouped`, so their repartition topic is `<operation name>-repartition`. They are store operations (`storeOperationConfig`), so before task 2.2 that was the short name and moved with it; scheme B makes it stable. `suppress` names its buffer store `<operation name>-store`, and `repartition` its topic after the operation name; both use the long name, which doesn't move when a pipeline is added, but does when a step is added before them. Task 2.5 names `suppress` with scheme B, because its buffer is state.
- `BaseOperation.materializedOf(...)` returns `null` when no store is declared, so for example `CountOperation` calls `count(named)` without a `Materialized`, and Kafka Streams generates the store name.
- Tables and global tables under `tables:` / `globalTables:` without a store already get a store named after the topic (`TopologyBuildContext.getStreamWrapper`), so their names don't depend on other pipelines.
- The shared store of a stream-stream left or outer join is named after `thisStore` (`<thisStore>-outer-shared-join-store`, `TopologyGenerator.collectSharedJoinStores`).

### Kafka Streams background

- Kafka Streams does **not** make stable names itself, and doesn't detect or migrate a renamed store. It only offers manual naming: `Materialized.as`, `Grouped.as`, `Repartitioned.as`, `StreamJoined.withStoreName`, `TableJoined.withName` and `Named.as`.
- Since Kafka 4.1 (KIP-1111), `ensure.explicit.internal.resource.naming` makes the application fail at startup when an internal topic or store has a generated name. KSML uses Kafka 4.4.0 (`pom.xml`), so it is available. With the setting off, Kafka Streams logs a WARN at build time that lists every unnamed store and changelog topic.
- One counter (`InternalStreamsBuilder.index`) numbers both processors and stores. Processor names always advance it, also when the operation is named (`NamedInternal.orElseGenerateWithPrefix`, "to keep topology backward compatibility"). Store names advance it only when the store has no name (`MaterializedInternal`); `count`, windowed `count` and table `filter`/`mapValues` advance it once more for an unnamed store ("we used to burn a topology name here"). So naming a store removes numbers from the counter, and the later unnamed stores get other numbers.
- Processor names and store names are separate namespaces in Kafka Streams (`InternalTopologyBuilder`: `nodeFactories` and `stateFactories`). A table's processor and store are both named after the topic today (`Processor: lookup (stores: [lookup])`).
- KSML's added value: it knows the pipeline and step names, and can fill in stable names for YAML users automatically.

## Goals / Non-Goals

**Goals:**

- Adding, removing or reordering pipelines doesn't rename the stores or internal topics of other pipelines. The ticket's repro gives `a=4, b=2`.
- Adding a stateless step (`peek`, `filter`, `mapValues`, ...) to a pipeline doesn't rename its stores.
- One helper on `TopologyBuildContext` that every operation uses to get a store when none is declared.
- Users can see every generated name, and pin it with an explicit name.

**Non-Goals:**

- Keeping the state of unnamed 1.x stores automatically. The migration guide describes how to pin the old names, and KSML stops on the first start when it finds local 1.x state that would be lost (D5, D6).
- Names that survive renaming a pipeline, or inserting a stateful step of the same type before an existing one. Explicit names stay the advice for that (D2).
- A strict mode that requires explicit names for stateful steps (D4).
- Copying or migrating changelog topics between names.
- A startup warning for old `KSTREAM-*` changelog topics (D6).

## Decisions

### D1. Generate a store definition when none is declared

`BaseOperation.materializedOf(...)` and the join, `toTable` and `suppress` paths no longer return `null`. When the definition has no store, they get a store definition from a new helper on `TopologyBuildContext`: the generated name (D2), the operation's key and value types, and no other options. The store is built with only its name and serdes (`Materialized.as(name)`, `StoreUtil.materializeGenerated`), so Kafka Streams chooses the rest as it does without a `Materialized`: the store type (`dsl.store.suppliers.class`, by default persistent RocksDB), the format (`dsl.store.format`), the retention of window and session stores, caching and logging. Only the name changes (review of PR #794). Except for `toTable` and the result store of a foreign-key join: Kafka Streams builds these only when a later step reads the table, and a store changes the output of a filter on the table (parity cases C10b, C36g, C36h, review of PR #794). So without a declared store they get a generated store only when the next step reads the table (a table join, `groupBy` or `suppress`, see `OperationChain`), where Kafka Streams would build one anyway (C36i). When Kafka Streams still builds one, for another later step, `GeneratedNames.checkUnnamedTableStores` fails at startup and asks for a `store` (user decision: look-ahead instead of always failing or building the topology twice).

Every place where Kafka Streams generates a name is covered:

- Stores: `count` and `reduce` on grouped streams and tables, time windows and session windows (`aggregate` always declares a store); Kafka Streams gives generated window and session stores their window size and retention itself (time windows: size, size + grace; sliding: time difference, 2 × time difference + grace; sessions: inactivity gap + grace); `toTable`, which then always has a store: Kafka Streams can only name it by materializing it, and without a store it materializes the table anyway once a later step reads it by key, so only a `toTable` whose table nothing reads gets a store it didn't have; the result store of a foreign-key table join (`KTABLE-FK-JOIN-OUTPUT-STATE-STORE-<n>`), which Kafka Streams names even when it doesn't materialize it, so the join now always materializes it, like `toTable`; the window stores of a stream-stream join that are declared without a name. The parser requires `thisStore` and `otherStore`, so a join always has both; without a name they get `<operation>_this` and `<operation>_other` (`OperationParser.dualStoreOperationConfig`), and the shared store of a left or outer join is named after `thisStore` (`<operation>_this-outer-shared-join-store`). In 1.x both took the step position, so such a join failed with "Both StoreSuppliers have the same name" and has no state to keep. `suppress` holds its buffer without declaring a store, so it is named with scheme B like an operation with a store (`OperationParser.statefulOperationConfig`): `myapp_<pipeline>_suppress-store`.
- Internal topics: the subscription and response topics of foreign-key table joins (`TableJoined.withName`), and the repartition topics of joins and `repartition`. The join topics use the operation name, so scheme B for operations with a store (task 2.2) made them stable. `repartition` names its topic after the operation only when it passes `Repartitioned`, so it now always does, and it is named with scheme B like `suppress` (`statefulOperationConfig`): `myapp_<pipeline>_repartition-repartition`.
- Tables under `tables:` without a store are named after their topic already (Context); this change only checks that they stay that way.

- *Alternative: build the generated store like a declared store without options, with an explicit store supplier (`Materialized.as(supplier)`).* This was the first version. Rejected in the review of PR #794: an explicit supplier ignores `dsl.store.suppliers.class`, so a store that was in-memory on `main` became a RocksDB store. The reason to prefer it, the store format of #767, is gone: in Kafka Streams 4.4 `Materialized.as(String)` follows `dsl.store.format` too (`KeyValueStoreMaterializer`, `WindowStoreMaterializer`). `StoreUpgrade` reads `dsl.store.suppliers.class` (and `default.dsl.store`) to know whether generated stores can get local state.

### D2. Naming scheme B: per-type count within the pipeline

Example pipeline: `count_clicks` with `groupByKey` (step 1), `count` (step 2), `toStream` (step 3). Names below are simplified; real ones also start with the namespace.

- **A. Position-based** (the current operation name): `count_clicks_step2_count`
- **B. Per-type count**: `count_clicks_count`. A second `count` in the same pipeline is `count_clicks_count_2`, and so on. The counter counts only operations of the same type within the pipeline.
- In both, a step `name:` or a `store.name` set by the user is used instead.

| Change | Today | A (position) | B (per-type count) |
|---|---|---|---|
| Add, remove or reorder other pipelines | ❌ | ✅ | ✅ |
| Add a stateless step (e.g. `peek`) in the same pipeline | ✅ / ❌ | ❌ | ✅ |
| Add a store step after this one | ✅ / ❌ | ✅ | ✅ |
| Add the same type of store step before this one | ❌ | ⚠️ inherits other store's data | ⚠️ inherits other store's data |
| Rename the pipeline | ❌ | ❌ | ❌ |
| Name the step or store explicitly | ✅ | ✅ | ✅ |

Decision: **B**, because it survives the common edits: adding logging, filter or map steps, and adding pipelines. Explicit `name:` / `store.name` always wins. Generated names are run through `Named.validate`, and a collision fails instead of getting a suffix (see "Collisions fail" below).

#### Store operations are named with scheme B too

Kafka Streams names some internal topics and stores after the operation, not after a store KSML passes. A foreign-key table join takes one name (`TableJoined.withName`) and builds its processors, its subscription and response topics, and its subscription store (`<name>-subscription-store`, with a changelog) from it. A stream-table join names its repartition topic after the operation (`<name>-repartition`). Today these operations have short, position-based names with a topology-wide counter (Context), so they move when a pipeline is added above.

Decision: an operation with a store (`storeOperationConfig`, `dualStoreOperationConfig`) and without `name:` is named with scheme B, so its processors, topics and stores follow the same rule as its declared or generated store. Example, a foreign-key join at step 1 of pipeline `enrich_orders`:

```
today:   myapp_step1            -> myapp_step1-subscription-registration-topic, myapp_step1-subscription-store
A:       myapp_pipelines_enrich_orders_via_step1_join  -> ...-subscription-registration-topic
B:       myapp_enrich_orders_join                      -> myapp_enrich_orders_join-subscription-registration-topic,
                                                          myapp_enrich_orders_join-subscription-store
```

| Change | Today | A (long, position-based) | B |
|---|---|---|---|
| Add a pipeline above with a store operation at the same step | ❌ | ✅ | ✅ |
| Add a `peek` before the join | ❌ | ❌ topics and subscription store renamed | ✅ |
| Add a second foreign-key join before it in the same pipeline | ❌ | ❌ | ⚠️ takes over the first join's state |
| Rename the pipeline | ❌ | ❌ | ❌ |
| Step sets `name:` | ✅ | ✅ | ✅ |

- *Alternative: A, the long name that other operations get (`<namespace>_pipelines_<pipeline>_via_step<n>_<type>`).* Rejected: the subscription store is state, and with A a `peek` added before the join would reset it, while the join's result store, named with B, survives. One rule for everything that holds state or names a topic keeps the promise of the table above simple.

#### Collisions fail

A store without a name takes the name of its operation, so it follows the same rule: scheme B, or the step `name:`. A declared store without `store.name` is unnamed too: today the store parser falls back to the step position without namespace (`step2`), so it moves like the 1.x operation names. The store parser marks such a store (`StateStoreDefinition.generatedName`), and `OperationParser.storeOperationConfig` gives it the operation name, because the operation name is only known there (task 2.3a). The two stores of a stream-stream join get the operation name with `_this` and `_other` in `dualStoreOperationConfig` (task 3.2). The mark also makes it register with the collision check below.

Collisions fail instead of getting a suffix. A generated name that is already used, or a later `name:` equal to it, stops the topology with an error that asks for a different `name:`. So does a `name:` of an operation with a store that another step already uses, in either order (`TopologyResources.getExactStoreOperationName`). The `_001` suffix of `getUniqueOperationName` depends on the order of the pipelines, so it would move the stores and topics again. A 1.x name with a suffix is written in full (`name: step2_001`). The per-type counter counts by the parts of the name, not by the joined name, so pipeline `a_branch1` and the first branch of pipeline `a` collide (`myapp_a_branch1_count`) instead of one of them silently getting `_2`. The same holds for generated stores: a declared or generated store with the same name, or one that differs only in `.` and `_` (D7), stops the topology in either order. Declared stores are not compared with each other, as before.

Trade-off: processors of store operations look different from the others in the topology log (`myapp_enrich_orders_join` next to `myapp_pipelines_enrich_orders_via_step2_toStream`). The processor names of operations without a store don't change. Processors of store operations get new names once in 2.0, together with the stores and topics.

Operations in a branch also get the branch in their name: `myapp_enrich_orders_branch1_join`, and in a nested branch every level (`myapp_enrich_orders_branch1_branch2_join`, tag keys `branch`, `branch_2`, ...). The counter for `_2` counts per pipeline and branch. A step added before the `branch` keeps these names; a branch inserted before another one renames the stores of the later branches, like B's ⚠️ case, so an unnamed operation with generated stores or topics in a branch stops the topology (D4).

The rule covers every operation that uses `storeOperationConfig` or `dualStoreOperationConfig`, also `groupBy` / `groupByKey`, which name their repartition topic after it. Their processor names change in 2.0 as well. Operations that have a store only when one is declared (`filter`, `filterNot`, `transformValue`, which also parses `mapValue` and `mapValues`) use `optionalStoreOperationConfig`: only with a `store` they follow the rule. Without one they are stateless and keep the step name like `peek`, so a stateless `filter` added before a table `filter` with a store doesn't rename its store, and their metric labels keep the step.

A processor and a store may have the same name (separate namespaces in Kafka Streams), so a generated store can take the name of its operation.

#### Is B a best practice? How other systems do it

B is not an established best practice. Across streaming systems the best practice is **explicit names for stateful operators**, and generated names are only a fallback that is documented as unsafe across topology changes. The question is which fallback breaks least. The references below were collected from memory and must be checked before they are quoted in the docs.

Explicit naming is the stated best practice:

- **Kafka Streams**: "Naming Operators in a Kafka Streams DSL Application" (KIP-307, KIP-372) says generated names shift when the topology changes, and recommends naming stateful operators and repartition topics. KIP-1111 (`ensure.explicit.internal.resource.naming`) enforces it. https://kafka.apache.org/documentation/streams/developer-guide/dsl-topology-naming.html
- **Apache Flink**: set `uid()` on every stateful operator. Without it the ID is a hash of the operator's position in the job graph (= option A), so changing the topology loses state. `pipeline.auto-generate-uids: false` makes uids mandatory. https://nightlies.apache.org/flink/flink-docs-stable/docs/ops/upgrading/
- **Spark Structured Streaming**: state is tied to the operator's position in the query plan (= option A); the docs list which query changes are not allowed when restarting from a checkpoint. https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html#recovery-semantics-after-changes-in-a-streaming-query

Fallbacks close to B:

- **ksqlDB** (on Kafka Streams, the closest match): stores and internal topics are named from the query ID plus the logical step type, not a global counter, for example `_confluent-ksql-default_query_CTAS_X_1-Aggregate-Aggregate-Materialize-changelog`. Scope + operation type = B.
- **Apache Beam / Google Dataflow**: transforms get a hierarchical name (parent path + transform name, which defaults to the type). In the Java SDK a duplicate gets a numeric suffix (`ParDo(Foo)2`) plus a warning that the transform "does not have a stable unique label". Dataflow's in-place update matches state by these names. That is B's `_2` suffix, including B's ⚠️ case. https://cloud.google.com/dataflow/docs/guides/updating-a-pipeline
- **Terraform `count` vs `for_each`** (not streaming, same lesson): index-based addresses shift when an item is removed from the middle; HashiCorp recommends meaningful keys. B moves from "global index" towards "meaningful key". https://developer.hashicorp.com/terraform/language/meta-arguments/count

Conclusion:

- Use B as the fallback: it handles the common edits and has precedent in ksqlDB and Beam.
- Keep explicit names as the documented best practice, in line with Kafka Streams, Flink and Beam.
- Address B's weak spot: inserting a same-type stateful step before an existing one silently inherits the other store's data, which is arguably worse than starting from zero. Beam and Flink warn or fail instead. KSML logs every generated name at startup, and stops when a name has a number (D4).

- *Alternative: A (position-based).* Rejected: adding a `peek` for debugging would rename every store after it.

### D3. Every store 1.x left unnamed must be nameable in YAML

The migration procedure (D6) pins the old `KSTREAM-...` names, so every place in D1 needs a YAML field for the store name:

- `count`, `aggregate` and `reduce` (grouped, windowed, session) have `store`; `store.name` set to the 1.x `KSTREAM-AGGREGATE-STATE-STORE-<n>` / `KSTREAM-REDUCE-STATE-STORE-<n>` name keeps it (task 5.1, `TopologyGeneratorStableStoreNamesTest.storePinnedToOneDotXName`). A window or session store needs no more than `name` and `type`: without `retention` it gets the retention that Kafka Streams gave the 1.x store (window size + grace, 2 × time difference + grace for sliding windows, inactivity gap + grace for sessions), and a window store without `windowSize` gets the window size of the windows, as generated stores do (task 5.3, user decision, `DeclaredWindowStoreDefaultsTest`). Before, such a store had retention 0, which Kafka Streams rejects at the start, and a window store without `windowSize` failed on its first record.
- `tables:` have `store`, but `TableDefinitionParser` names it after the topic and ignores `store.name`, in 1.x too. So 1.x never generated a name for them, and there is nothing to pin (`tableWithStoreIsNamedAfterItsTopic`).
- Stream-stream join window stores have `thisStore` / `otherStore`. The shared store of a left or outer join is named after `thisStore`: when a store supplier is given, Kafka Streams names it `<thisStore>-left-shared-join-store` / `<thisStore>-outer-shared-join-store` (`OuterStreamJoinStoreFactory.buildOuterJoinWindowStoreName`), and only falls back to a `KSTREAM-OUTERSHARED-...` name without one. KSML 1.x always passed the `thisStore` supplier (1.3.2 `BaseOperation.streamJoinedOf`), so the shared store already had this name in 1.x and keeps it when `thisStore` keeps its name. Nothing resets (task 5.1).
- The foreign-key join subscription store: in 1.x it was named after the short operation name (`myapp_step1-subscription-store`, or `myapp_step1_001-...`). Setting `name: step1` (or `step1_001`) on the step gives the operation, and so the subscription store and the subscription and response topics, their 1.x names again, because `name:` gives the operation exactly that name (task 5.0, `TopologyGeneratorStableStoreNamesTest.foreignKeyJoinNamedAsInOneDotX`). The `_001` of 1.x counted every operation with a store at that step in the whole topology, so users copy the names from their 1.x topics instead of working them out. The join's result store (`KTABLE-FK-JOIN-OUTPUT-STATE-STORE-<n>` in 1.x, without `store`) then takes the operation name too (`myapp_step1`), so it doesn't keep its 1.x name; the join's `store` field sets it, also to the 1.x name (task 5.1).
- `toTable` has `store`, which can be set to the 1.x `KSTREAM-TOTABLE-STATE-STORE-<n>` name (task 5.1). `suppress` has no store field, but its buffer is named after the operation: setting `name:` to the 1.x long name without namespace (`pipelines_<pipeline>_via_step<n>_suppress`) gives it the 1.x name again (Migration Plan).
- Other operations with a store whose processor name is used for internal topics (the stream-table join repartition topic): the same `name:` approach, so the migration guide covers them with one rule. Checked for the stream-table join in task 5.0: `name: step2` gives `myapp_step2-repartition` again (`streamTableJoinNamedAsInOneDotX`).

### D4. Log generated names; no strict mode

KSML logs every generated store and internal topic name at startup (INFO), with the pipeline and step, so users can see them and pin them. This is the answer to B's ⚠️ case: a user who inserts a same-type step sees the names move in the log.

The log has one line per operation, right after the topology summary, from its own logger (`io.axual.ksml.generator.GeneratedNames`), so the tests can check it without logging the whole summary:

```
Generated store and topic names. To keep them when you change the definition, set the name: after the arrow on the step (changelog topic: myapp-<store>-changelog):
  pipeline "count_clicks", step2 (count): store myapp_count_clicks_count -> name: count_clicks_count
  pipeline "enrich", step2 (join): stores myapp_enrich_join, myapp_enrich_join-subscription-store; topics myapp-myapp_enrich_join-subscription-registration-topic, myapp-myapp_enrich_join-subscription-response-topic -> name: enrich_join
```

Changelog topics are not in the topology description, so the header explains their names instead of listing them. Operations with `name:` and stores with a name are not listed. Each line ends with the `name:` that keeps the names: the operation name without the namespace, because KSML adds the namespace to a `name:`. A different `name:` gives new, empty stores without an error, so the log names the exact value (review of AXPD-12452).

An operation with a number in its generated name (`_2`, `_3`) stops the topology with an error, after the INFO log (review 07 of AXPD-12452, user decision). These names follow the order of operations of the same type: adding an unnamed `count` before another one would give the new step the store and data of the old one, without an error. A WARN (review 05) was easy to miss, and 2.0 already breaks names, so the error costs least now. The error lists the numbered operations and the earlier ones of the same type, with the `name:` that keeps their current names. An operation whose stores have a name and that has no internal topic is not in the log, so it doesn't fail either: its state can't move, and this keeps 1.x definitions working that pin store names with `store` only. The check is on the built topology (`GeneratedNames.checkOrderDependent`), not in `TopologyResources.getStoreOperationName`, because only the built topology shows which operations have generated stores or topics.

```
These steps of the same type in a pipeline have no name:, so their stores and topics are named by their order. Adding or removing one of them would move the data of the others without an error, so set name: on them. The name: after the arrow keeps the current names. If you added or removed such a step since the last start, the names moved: give the other steps the name: they had at the last start instead (see the startup log of that start), and a new step a new name:
  pipeline "count_clicks", step2 (count): store myapp_count_clicks_count -> name: count_clicks_count
  pipeline "count_clicks", step5 (count): store myapp_count_clicks_count_2 -> name: count_clicks_count_2
```

Names in a branch follow the position of the branch (see "Operations in a branch"), so a branch inserted before another one would move the state of the later branches without an error. The same check stops the topology for an unnamed operation in a branch with generated stores or topics, also when it is the only one (review 08 of AXPD-12452, user decision). Failing only for the branches after the first was not chosen: removing the first branch moves the second one into its place. An operation that is numbered and in a branch is listed once, with the others of its type. No example or docs definition has such an operation in a branch, and the 2.0 upgrade renames these stores anyway, so the error costs least now.

`ensure.explicit.internal.resource.naming=true` is set in the KSML tests only, not by default in the runner, so a missed generated name fails our tests but never stops a user's application from starting. Users can enable it in their own Kafka config.

A table without a `store` is not materialized since #795 (parity F16). When a join or `groupBy` needs it, Kafka Streams gives it a store `<topic>-STATE-STORE-<n>`. KSML can not name that store, because `Materialized.as(name)` always materializes the table and brings F16 back. The name is safe under `topology.optimization: all`, because the store is rebuilt from the input topic, and the runner stops under `none`. Kafka Streams can not allow exceptions to `ensure.explicit.internal.resource.naming`, so the tests use `TestStreamsBuilder`, which removes these names, and only these, from the error of Kafka Streams. `internalTopics()` leaves out the changelog of such a store when Kafka Streams reuses the topic.

- *Alternative: a strict mode that requires explicit names for stateful steps* (the KSML counterpart of `ensure.explicit.internal.resource.naming` / Flink's `pipeline.auto-generate-uids=false`). Not now: the docs say "name your stores if you need guarantees", and users who want enforcement can turn on the Kafka Streams setting.

### D5. Generated stores are not checked by the store upgrade

`TopologyGenerator` registers stores in `kafkaStreamsCreatedStores`, `userStateStores` and `upgradeCheckedStores`, and `StoreUpgrade` relies on them. A generated store is new in 2.0, so it has no 1.x local state to check: it is registered as created by Kafka Streams, and left out of `upgradeCheckedStores()`. A store that the user pins to its 1.x name is declared, so it stays in the check as before.

Done in task 6.1 with the `StateStoreDefinition.generatedName` flag, so a declared store without `store.name`, which takes the operation name (task 2.3a), has no 1.x state under its new name: its 1.x state was under the step position (`step2`), which is checked instead (see below). The generated stores were never in `userStateStores` (that list is made before the pipelines build them), so only `upgradeCheckedStores()` changed. The shared store of a join whose `thisStore` has a generated name stays in `sharedJoinStores()`: the check only reports it when there is local state under its name, and such a join failed in 1.x.

A store pinned to its 1.x name is declared, so the check treats it like a declared 1.x store: when it leaves out `logging` and has local state, the check stops, because a declared 1.x store had no changelog. That is wrong for a name that Kafka Streams generated: Kafka Streams gave those stores a changelog, which the procedure restores from. So the check for stores without a 1.x changelog leaves out stores whose name has Kafka Streams' generated form, `KSTREAM-` or `KTABLE-`, then the processor type, then `-STATE-STORE-` and 10 digits (task 6.2, user decision), and the procedure needs only `name` and `type`. A store declared in 1.x without a name (`step2`) had no changelog, so it stays in the check.

A store that is still declared without a name in 2.0 would lose its 1.x local state without an error, and it can't be restored, because it had no changelog. So the store parser keeps the 1.x name (`StateStoreDefinition.ksml1Name`, the step position that it gets before the operation name replaces it), the store stays in `upgradeCheckedStores()`, and `StoreUpgrade` stops on the first start when there is local state under the 1.x name, asking to set `name: step2` or delete the files (review of AXPD-12452, user decision). Generated stores of operations without a store have no 1.x name: their 1.x names came from Kafka Streams, which logged them.

Those stores, and the subscription stores of foreign-key joins, would also lose their 1.x local state without an error when the user doesn't pin their names. The check can't take them from the definition, because their 2.0 names are new. So `StoreUpgrade` also looks at the store directories of every task, and stops on the first start when one has local state, its name is one that KSML 1.x named after the topology, and the topology has no store with that name (`TopologyGenerator.storeNames()`, all stores of the topology, also those that Kafka Streams creates). The error names the store, its tasks and the files, and tells how to keep the data or start empty (review of AXPD-12452, user decision). The names are:

- A name that Kafka Streams generated: `KSTREAM-` or `KTABLE-`, the processor type, `-STATE-STORE-` and 10 digits, the same form as above. KSML 1.x let Kafka Streams name the store of every operation without a store, also of a step with a `name:`. The fix is `store: { name: <1.x name>, type: ... }` on the step.
- The subscription store of a foreign-key join without a `name:`: `<namespace>_step<N>-subscription-store`, with `_001`, `_002`, ... after the step when another pipeline had the same step. KSML 1.x named such an operation after its step, and Kafka Streams named the store after the operation. The store is a RocksDB store with a changelog: without it, an update of the other table misses the records that joined before, without an error. The fix is `name: step<N>` on the join, with the suffix in full.

Where the 1.x names come from: in the code of tag `1.3.2`, `OperationParser.storeField` gives a store declared without a name the step (`stateStoreParser.defaultShortName(node.name())`), without the namespace, and `BaseOperation.tableJoinedOf` always names the `TableJoined` of a foreign-key join after the operation (`withName(name)`), so Kafka Streams names the subscription store `<operation>-subscription-store`. `UnnamedStoreMigrationUpgradeIT.ksml1NamesOfDeclaredAndSubscriptionStores` checks both in the startup log of the KSML 1.3.2 image: `Processor: processor_step2 (stores: [step2])` and `processor_step2_001-subscription-store`, where the `_001` comes from a count at step2 in another pipeline (review 08 of AXPD-12452).

Other names are left alone: a subscription store named after a 1.x `name:` keeps its name in 2.0, and a missing one is a change of the definition, not of the upgrade.

Any folder of such a store counts as local state, also one without `.sst` files: the store is unused, so 2.0 never opened it, and its data can be in the changelog only (review of PR #794, comment 3, option A).

The local check misses an empty state directory, for example a new pod or the `emptyDir` of the Helm chart, where the 1.x state is only in the changelog topics. So on the first start `KafkaStreamsRunner` also lists the topics of the cluster, with the client supplier and admin configuration of Kafka Streams (`ResolvingAdmin` strips the Axual topic prefix), and `StoreUpgrade` stops when a topic `<application.id>-<store>-changelog` belongs to a store of the kinds above (generated name, 1.x subscription store, 1.x name of a store declared without a name) or to the buffer store of a 1.x `suppress` without a `name:` (`<namespace>_pipelines_<pipeline>_via_step<n>_suppress-store`, which KSML 1.x named after the position of the operation), that the topology doesn't have, and that has no local files (those the local check names with their files). The names that KSML 1.x gave after the step only match with a namespace of the topology at the start (`TopologyGenerator.upgradeTopologyNames()`), so app `orders` doesn't take the topics of app `orders-v2` for its own. A topology without stores doesn't stop. `UnnamedStoreMigrationUpgradeIT` checks it against the changelogs of KSML 1.3.2 (review of PR #794, comment 3, option B, user decisions):

- When the listing fails on the first start (a timeout), KSML stops: it can't tell whether state would be lost, and on an `emptyDir` a warning would let the state go exactly where the check is needed. Kafka Streams lists only the topics that the application may describe, so missing rights hide topics instead of failing; Kafka Streams needs to describe its internal topics anyway.
- `ksml.allowUnusedKsml1State: true` starts without that state on purpose, like Flink's `--allowNonRestoredState`. It covers all stores, skips the stop for these changelog topics and the local check of these stores (the warning below still names the topics), and leaves the other first-start checks on. Without it, a user who drops the state on purpose has to delete the topics, which they may not be allowed to do, and on an `emptyDir` the marker is lost on every restart, so the check would stop every start.
- A pattern list of 1.x names misses shapes, and the repartition and foreign-key topics of 1.x hold records that are not read yet. So on every start that doesn't stop, also with the marker, `StoreUpgrade` compares the topics of the application with every internal topic that the topology can create (`InternalTopics.namesOf`: the changelog of every store and every topic with an internal suffix in the topology description), and logs one warning with the topics that no step uses. The warning also covers a pipeline renamed in 2.0, which starts its stores empty. It doesn't stop: repartition and subscription topics stay in Kafka after they are drained, and the topics of another application whose id starts with `<application.id>-` look the same. When the listing fails after the first start, KSML warns and goes on (review of PR #794, comment 3, reviewer note of 2026-12-03).
- Strict mode, which stops when a stateful step has no name (like Flink `pipeline.auto-generate-uids: false`), is a follow-up.

### D6. 1.x compatibility: document, and check local state on the first start

The rename happens once, on the upgrade to 2.0. KSML documents a migration procedure that pins the old names (Migration Plan), and doesn't keep the 1.x state by itself. At runtime it only stops the first start when it finds local 1.x state that would be lost (D5), so the user follows the procedure or deletes the state on purpose:

- No automatic rename of old `KSTREAM-*` changelog topics: Kafka Streams has no store rename. KSML only stops on the first start when it finds one that no step uses (D5), and `allowUnusedKsml1State` starts without it.
- No `legacyStoreNaming` flag: it would keep the bug.

#### Why KSML doesn't keep the state by itself: renaming in plain Kafka Streams

Kafka Streams has no store rename: the name is the identity (the changelog is `<application.id>-<store>-changelog`, the local directory `state.dir/<application.id>/<task>/rocksdb/<store>`). A renamed store is new and empty; the old changelog stays. The official guidance is to name stores and keep the names; for incompatible changes, reset (the Application Reset Tool or a new `application.id`) and reprocess.

Practices seen:

1. Never change the store's string name. Standard, and free.
2. Reprocess from earliest.
3. Copy the old changelog into the new one partition by partition while stopped. An unsupported workaround.
4. A two-deploy migration in the Processor API: read the new store, fall back to the old one.
5. Tables from a source topic just rebuild.

The 1.x procedure is approach 1. A KSML `store.previousName` that copies changelogs (approach 3) was considered and rejected for this change.

#### Isn't renaming stores against Kafka Streams' advice?

No. Kafka Streams' advice is "give stores explicit names and then keep them". Generated names (`KSTREAM-...-0000000003`) are unstable by design, and the Kafka docs and KIP-307/KIP-1111 say not to rely on them. KSML users with unnamed stores are on that discouraged path today; the ticket's bug is the result.

- The change moves unnamed stores from generated to stable names: the state Kafka Streams recommends. It is a one-time change at a major version; afterwards the names stop moving.
- Kafka Streams has the same step: adding explicit names to an existing application with unnamed stores (as KIP-307/1111 encourage) changes the names once, and Kafka's naming guide calls it an incompatible change.
- The rename is avoidable: users who follow the migration guide pin the old `KSTREAM-...` names, so for them no store is renamed. Only users who skip it get a one-time reset (a documented breaking change in 2.0).
- Honest limits: users who skip the guide lose the state of unnamed stores once (only a `legacyStoreNaming` flag would avoid that, rejected because it keeps the bug). B's names are more stable than Kafka Streams' generated ones but are not explicit names: renaming a pipeline or B's ⚠️ case still changes them. So the change greatly reduces accidental renames, and "name your stores if you need guarantees" stays the advice, in line with Kafka Streams.

### D7. Check the length of generated names; don't shorten or hash them

Limits, from the Kafka Streams and Kafka clients 4.4 source:

- `Named.validate`: a name has at most 249 characters, only ASCII letters and digits, `.`, `_` and `-`, and is not empty, `.` or `..`. Kafka Streams checks it when the topology is built.
- `Topic.validate`: a topic name has at most 249 characters. Kafka Streams builds internal topic names as `<application.id>-<name><suffix>` and checks them in `InternalTopicConfig`, when it sets up the internal topics, not when the topology is built.
- The suffixes are Kafka Streams' own, and can't be changed: `-changelog`, `-repartition`, `-left-repartition` and `-right-repartition` for a join between two streams, `-store-changelog` for the buffer of `suppress`, for a foreign-key join `-subscription-registration-topic`, `-subscription-response-topic` and `-subscription-store-changelog`, and for the shared store of a stream-stream `leftJoin` or `outerJoin` `-left-shared-join-store-changelog` and `-outer-shared-join-store-changelog` after the name of `thisStore`. A generated `thisStore` is `<operation>_this`, so after the operation name the longest suffix is `_this-outer-shared-join-store-changelog` (39 characters).
- With the Axual naming patterns (`axual.topic.pattern`, for example `{tenant}-{instance}-{environment}-{topic}`), `KafkaStreamsRunner` gives Kafka Streams resolving clients (`KSMLClientSupplier`). They add the prefix to every topic, also the internal ones, so on the broker a changelog is `<prefix><application.id>-<store>-changelog`. Kafka Streams checks the name without the prefix; the broker rejects the full name when the topic is created.

So the budget for a generated name is `249 − len(prefix) − len(application.id) − 1 − len(longest suffix of the operation)`. Example, a 24-character prefix and a 30-character application id: 155 characters for an `outerJoin` between two streams, and so for any operation, and 162 for a foreign-key join. Typical names (`<namespace>_<pipeline>_<type>[_n]`) have fewer than 60.

Decision:

- `TopologyBuildContext` checks every generated name with `Named.validate`, and `TopologyGenerator` keeps every internal topic of the built topology with the step or store it belongs to (`InternalTopics`): the changelog topic of every store, and the topics Kafka Streams named after an operation or a store (repartition, foreign-key join topics). The topics come from the built topology, so they have Kafka Streams' real suffixes. Generated and named operations are both kept, because a long `name:` or store name can be too long with the prefix as well. A store counts with its changelog topic only when Kafka Streams gives it one: the stores of global tables, of tables when topology optimization reuses their topic, and stores with `logging: false` are left out (the window stores of stream-stream joins stay in, because Kafka Streams always logs them). A table's store is named after its topic and ignores `store.name`, so a shorter name could not fix an error for it, and such an app worked before.
- `KafkaStreamsRunner`, which has the Kafka config, checks before Kafka Streams starts that every internal topic name, resolved with the configured topic pattern (so with the Axual prefix), fits in 249 characters. Without a pattern the name is checked as is, which gives the same error earlier than Kafka Streams. A name that doesn't fit stops the start with an error that names the pipeline, the step (or the store) and the full topic name, and asks for a shorter `name:` on the step or a shorter store name.
- Names are not shortened or hashed.

- *Alternative: shorter suffixes (`-s-r-t`).* Not possible: Kafka Streams adds them, and changing them means rebuilding the foreign-key join on the Processor API.
- *Alternative: hash the namespace and pipeline (`myapp_3f9a2c1e`).* Rejected: it saves 10–20 characters, but the topology log, internal topics, consumer lag dashboards and state directories no longer show the pipeline; the migration guide relies on users finding and pinning names; ACLs, retention and monitoring of internal topics need a reverse mapping. The hash is not more stable either, because it changes with the same inputs as the readable name.
- *Alternative: drop the namespace, because the application id is already in the topic.* Rejected: one runner can load several definitions under the same `application.id`, and the namespace keeps their stores apart.
- *Alternative: shorten only when too long, with a hash suffix (`myapp_very_long_pipeline_na_3f9a2c1e`, as Kubernetes does).* Not now: the cut depends on the prefix and application id, so the same definition gets different names in environments with different prefix lengths, and users have to understand one more rule to pin a name. It can be added later without changing names that fit.
- *Alternative: check only the name without the prefix, at build time.* Rejected: users on Axual Platform would still get a late error from the broker that doesn't point to the step.

Kafka also treats topic names that differ only in `.` and `_` as colliding. The uniqueness check compares generated names with `.` and `_` treated as the same character.

## Risks / Trade-offs

- [Unnamed 1.x stores start empty after the upgrade] → Documented as **BREAKING** in the migration guide and release notes, with the procedure to pin the old names.
- [Repartition and foreign-key join topics get new names, so records still in the old topics are not read] → The migration guide says to stop the 1.x application once it has no lag.
- [Old changelog and repartition topics stay behind] → The migration guide says they can be deleted once the upgrade is done.
- [B's ⚠️ case: a same-type stateful step inserted before an existing one takes over its store] → Generated names are logged at startup, and the state store reference describes the case and advises explicit names.
- [A place where Kafka Streams still generates a name is missed] → The tests run with `ensure.explicit.internal.resource.naming=true`, and a test builds every example and docs definition and asserts that no `KSTREAM-`/`KTABLE-` store or topic remains.
- [A generated name collides with a declared store or another generated name] → The collision stops the topology with an error that asks for a different name (D2 "Collisions fail"), and names are validated with `Named.validate` (D7).
- [A long namespace or pipeline name makes an internal topic name longer than Kafka allows, also because of the Axual topic prefix] → The runner checks the full names before Kafka Streams starts and names the step (D7).
- [Processors of store operations get new names in 2.0, also when the user named their store] → Processor names don't hold state; the topics and stores derived from them are covered by the migration guide.

## Migration Plan

Ships in KSML 2.0. Draft for `docs/migration-to-2.0.0.md` (the guide has the full procedure since task 8.2, also for foreign-key joins, repartition topics and deleting the old topics), "Keep the state of unnamed stores":

> In 1.x, a stateful step without a store name gets a name generated by Kafka Streams, e.g.
> `KSTREAM-AGGREGATE-STATE-STORE-0000000003`. KSML 2.0 gives these stores new, stable names, so they start empty.
> To keep the data, give the store its old name.
>
> 1. **Find the old names** in the startup log of the 1.x app, running the same definition you will upgrade.
>    KSML logs the topology with each processor and its stores:
>    `Processor: myapp_step2 (stores: [KSTREAM-AGGREGATE-STATE-STORE-0000000003])`.
>    The processor name shows the step, not the pipeline: find the pipeline by the `Source:` topic and the other
>    processors of the same sub-topology. A second store operation at the same step gets `_001`, and so on
>    (`myapp_step3_001`). The changelog
>    `<application.id>-KSTREAM-AGGREGATE-STATE-STORE-0000000003-changelog` should exist.
> 2. **Set the old names in the 2.0 definition**, for all unnamed stores at once:
>    ```yaml
>    - type: count
>      store:
>        name: KSTREAM-AGGREGATE-STATE-STORE-0000000003
>        type: keyValue
>    ```
> 3. **Upgrade without other changes**: same `application.id`, no other definition changes in the same deploy. Stop
>    the 1.x app once it has no lag, because repartition topics also get new names. KSML 2.0 restores the store from
>    the existing changelog.
> 4. The pinned names are fixed strings and stay stable from now on.
>
> A store declared with options but without `name` was named after its step in 1.x, for example `step2`
> (`Processor: myapp_step2 (stores: [step2])`). Pin it the same way: `store: { name: step2, ... }`.
>
> The buffer of `suppress` was named after the step position in 1.x, for example
> `myapp_pipelines_windowed_via_step4_suppress-store`. To keep the records it still holds, set `name:` on the step to
> that name without the namespace and `-store`: `name: pipelines_windowed_via_step4_suppress`.

Rollback: none needed at runtime. A user who wants the 1.x names keeps them by pinning them as above.

## Open Questions

- ~~The current names in the repro.~~ Answered by task 1.1 (`topology.describe()` of the repro on this branch, namespace `probe`): in v1, `count_clicks` has processor `probe_step2` with store `KSTREAM-AGGREGATE-STATE-STORE-0000000001`; in v2, with `count_pages` above it, `probe_step2_001` with `KSTREAM-AGGREGATE-STATE-STORE-0000000006`, and `count_pages` took `probe_step2` and `...-0000000001`. A broader definition showed the other generated names: `KSTREAM-AGGREGATE-STATE-STORE-<n>` (windowed `count`), `KSTREAM-REDUCE-STATE-STORE-<n>` with processor `KSTREAM-REDUCE-<n>`, `KSTREAM-TOTABLE-STATE-STORE-<n>`, `KTABLE-FK-JOIN-OUTPUT-STATE-STORE-<n>`, foreign-key join topics `probe_step2_001-subscription-registration-topic` / `-subscription-response-topic`, and the stream-table join repartition topic `probe_step2_002-repartition`. Stable already: `probe_pipelines_windowed_via_step4_suppress-store` and `probe_pipelines_repartitioned_via_step1_repartition-repartition`. See Context.
- ~~How to name operations with a store, whose names Kafka Streams uses for internal topics and stores?~~ Decided: scheme B, see D2 "Store operations are named with scheme B too". Name length: D7.
- ~~Should the names be pinned in the 2.0 definition, not in 1.x?~~ Yes. Answered by task 1.2 from the Kafka Streams 4.4 source: a named store doesn't advance the counter, so pinning one store in 1.x renumbers the later unnamed stores (Context, Kafka Streams background). In 2.0 KSML names every store, so pinning there changes nothing else.
- ~~May a processor and a store have the same name?~~ Yes, they are separate namespaces in Kafka Streams; tables already do this (Context). Changelog (`-changelog`) and repartition (`-repartition`) topics have different suffixes, so a store and an operation with the same base name don't clash on topics either.
- ~~Does a store with only `name` set match the 1.x store?~~ Key-value stores do: the Kafka Streams defaults equal the 2.0 defaults since #767. Window and session stores did not: they had retention 0 and window size 0 (found in task 7.2). Since task 5.3 they get the retention and window size that Kafka Streams gave the 1.x store, see D3.
- ~~The exact processor name format in the 1.x log?~~ Checked in task 7.2 (`UnnamedStoreMigrationUpgradeIT`): KSML 1.3.2 logs `Processor: processor_step2 (stores: [KSTREAM-AGGREGATE-STATE-STORE-0000000001])`, and a second store operation at the same step in another pipeline `processor_step3_001`, as the Migration Plan says.
- ~~Can the shared outer-join store, the foreign-key join subscription store, `toTable` and `suppress` be named in YAML (D3)?~~ Yes, every store 1.x generated can get its 1.x name back (tasks 5.0, 5.1); see D3.
- ~~Precedence when a step sets `name:` and its store has no `store.name`?~~ The store takes the operation name, so the step name, without a suffix (task 2.3).
