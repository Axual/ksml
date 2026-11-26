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

- Operations already have stable processor names. `OperationParser.operationConfig(...)` builds them from the namespace, the parse path (pipeline and step index) and the type, or takes the step's `name:` (`TopologyResources.getUniqueOperationName`).
- `groupBy` already passes the operation name to `Grouped`, so its repartition topic is already stable.
- `BaseOperation.materializedOf(...)` returns `null` when no store is declared, so for example `CountOperation` calls `count(named)` without a `Materialized`, and Kafka Streams generates the store name.
- Tables and global tables under `tables:` / `globalTables:` without a store already get a store named after the topic (`TopologyBuildContext.getStreamWrapper`), so their names don't depend on other pipelines.
- The shared store of a stream-stream left or outer join is named after `thisStore` (`<thisStore>-outer-shared-join-store`, `TopologyGenerator.collectSharedJoinStores`).

### Kafka Streams background

- Kafka Streams does **not** make stable names itself, and doesn't detect or migrate a renamed store. It only offers manual naming: `Materialized.as`, `Grouped.as`, `Repartitioned.as`, `StreamJoined.withStoreName`, `TableJoined.withName` and `Named.as`.
- Since Kafka 4.1 (KIP-1111), `ensure.explicit.internal.resource.naming` makes the application fail at startup when an internal topic or store has a generated name. KSML uses Kafka 4.4.0 (`pom.xml`), so it is available.
- KSML's added value: it knows the pipeline and step names, and can fill in stable names for YAML users automatically.

## Goals / Non-Goals

**Goals:**

- Adding, removing or reordering pipelines doesn't rename the stores or internal topics of other pipelines. The ticket's repro gives `a=4, b=2`.
- Adding a stateless step (`peek`, `filter`, `mapValues`, ...) to a pipeline doesn't rename its stores.
- One helper on `TopologyBuildContext` that every operation uses to get a store when none is declared.
- Users can see every generated name, and pin it with an explicit name.

**Non-Goals:**

- Keeping the state of unnamed 1.x stores automatically. The migration guide describes how to pin the old names (D6).
- Names that survive renaming a pipeline, or inserting a stateful step of the same type before an existing one. Explicit names stay the advice for that (D2).
- A strict mode that requires explicit names for stateful steps (D4).
- Copying or migrating changelog topics between names.
- A startup warning for old `KSTREAM-*` changelog topics (D6).

## Decisions

### D1. Generate a store definition when none is declared

`BaseOperation.materializedOf(...)` and the join, `toTable` and `suppress` paths no longer return `null`. When the definition has no store, they get a store definition from a new helper on `TopologyBuildContext`: the generated name (D2), the operation's key and value types, and no other options. The store is then built like a declared store without options, so it gets the defaults of `store-kafka-streams-defaults` (#767): persistent, logged, timestamped, and cached because a DSL operation materializes it. That matches what Kafka Streams builds without a `Materialized`, so only the name changes.

Every place where Kafka Streams generates a name is covered:

- Stores: `count`, `aggregate` and `reduce` on grouped streams and tables, time windows and session windows; `toTable`; `suppress`; both window stores of a stream-stream join, and its shared outer-join store.
- Internal topics: the subscription and response topics of foreign-key table joins (`TableJoined.withName`), and the repartition topics of joins and `repartition`.
- Tables under `tables:` without a store are named after their topic already (Context); this change only checks that they stay that way.

- *Alternative: pass only a name (`Materialized.as(String)`) and let Kafka Streams pick the store.* Rejected: KSML would then have two ways to build a DSL store, and the store format of #767 (`dsl.store.format`) would follow a different path for generated and declared stores.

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

Decision: **B**, because it survives the common edits: adding logging, filter or map steps, and adding pipelines. Explicit `name:` / `store.name` always wins. Generated names are checked for collisions, as `getUniqueOperationName` does, and run through `Named.validate`.

Internal topics use the same scheme with their own suffix, so a repartition topic of a join is stable under the same edits as its stores.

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
- Address B's weak spot: inserting a same-type stateful step before an existing one silently inherits the other store's data, which is arguably worse than starting from zero. Beam and Flink warn or fail instead. KSML logs every generated name at startup (D4).

- *Alternative: A (position-based).* Rejected: adding a `peek` for debugging would rename every store after it.

### D3. Every store 1.x left unnamed must be nameable in YAML

The migration procedure (D6) pins the old `KSTREAM-...` names, so every place in D1 needs a YAML field for the store name:

- `count`, `aggregate` and `reduce` (grouped, windowed, session) and `tables:` have `store`.
- Stream-stream join window stores have `thisStore` / `otherStore`. The shared outer-join store is derived from `thisStore`'s name, so it no longer matches the 1.x `KSTREAM-OUTERSHARED-...` name. Either find a way to name it, or document that it resets.
- The foreign-key join subscription store, `toTable` and `suppress`: check; where there is no field, add one or document the reset.

### D4. Log generated names; no strict mode

KSML logs every generated store and internal topic name at startup (INFO), with the pipeline and step, so users can see them and pin them. This is the answer to B's ⚠️ case: a user who inserts a same-type step sees the names move in the log.

`ensure.explicit.internal.resource.naming=true` is set in the KSML tests only, not by default in the runner, so a missed generated name fails our tests but never stops a user's application from starting. Users can enable it in their own Kafka config.

- *Alternative: a strict mode that requires explicit names for stateful steps* (the KSML counterpart of `ensure.explicit.internal.resource.naming` / Flink's `pipeline.auto-generate-uids=false`). Not now: the docs say "name your stores if you need guarantees", and users who want enforcement can turn on the Kafka Streams setting.

### D5. Generated stores are not checked by the store upgrade

`TopologyGenerator` registers stores in `kafkaStreamsCreatedStores`, `userStateStores` and `upgradeCheckedStores`, and `StoreUpgrade` relies on them. A generated store is new in 2.0, so it has no 1.x local state to check: it is registered as created by Kafka Streams, and left out of `upgradeCheckedStores()`. A store that the user pins to its 1.x name is declared, so it stays in the check as before.

### D6. 1.x compatibility: document only

The rename happens once, on the upgrade to 2.0. KSML documents a migration procedure that pins the old names (Migration Plan), and does nothing at runtime:

- No startup warning for old `KSTREAM-*` changelog topics: it can't save the state, only report it lost, and it needs topic listing that ACLs may block.
- No `legacyStoreNaming` flag: it would keep the bug.

#### Why "document only": renaming in plain Kafka Streams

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

## Risks / Trade-offs

- [Unnamed 1.x stores start empty after the upgrade] → Documented as **BREAKING** in the migration guide and release notes, with the procedure to pin the old names.
- [Repartition and foreign-key join topics get new names, so records still in the old topics are not read] → The migration guide says to stop the 1.x application once it has no lag.
- [Old changelog and repartition topics stay behind] → The migration guide says they can be deleted once the upgrade is done.
- [B's ⚠️ case: a same-type stateful step inserted before an existing one takes over its store] → Generated names are logged at startup, and the state store reference describes the case and advises explicit names.
- [A place where Kafka Streams still generates a name is missed] → The tests run with `ensure.explicit.internal.resource.naming=true`, and a test builds every example and docs definition and asserts that no `KSTREAM-`/`KTABLE-` store or topic remains.
- [A generated name collides with a declared store or another generated name] → Names are checked for uniqueness, as operation names are, and validated with `Named.validate`.

## Migration Plan

Ships in KSML 2.0. Draft for `docs/migration-to-2.0.0.md`, "Keep the state of unnamed stores":

> In 1.x, a stateful step without a store name gets a name generated by Kafka Streams, e.g.
> `KSTREAM-AGGREGATE-STATE-STORE-0000000003`. KSML 2.0 gives these stores new, stable names, so they start empty.
> To keep the data, give the store its old name.
>
> 1. **Find the old names** in the startup log of the 1.x app, running the same definition you will upgrade.
>    KSML logs the topology with each processor and its stores:
>    `Processor: myapp_pipelines_count_clicks_via_step2_count (stores: [KSTREAM-AGGREGATE-STATE-STORE-0000000003])`.
>    The processor name shows the pipeline and step. The changelog
>    `<application.id>-KSTREAM-AGGREGATE-STATE-STORE-0000000003-changelog` should exist.
> 2. **Set the old names in the 2.0 definition**, for all unnamed stores at once:
>    ```yaml
>    - type: count
>      store:
>        name: KSTREAM-AGGREGATE-STATE-STORE-0000000003
>    ```
> 3. **Upgrade without other changes**: same `application.id`, no other definition changes in the same deploy. Stop
>    the 1.x app once it has no lag, because repartition topics also get new names. KSML 2.0 restores the store from
>    the existing changelog.
> 4. The pinned names are fixed strings and stay stable from now on.

Rollback: none needed at runtime. A user who wants the 1.x names keeps them by pinning them as above.

## Open Questions

- The exact format of the generated names: print `topology.describe()` for the repro definition and compare with the current operation names.
- Should the names be pinned in the 2.0 definition, not in 1.x? Kafka Streams probably advances its name counter only when it generates a name, so pinning one store in 1.x would renumber the later unnamed stores. Confirm in the Kafka Streams code.
- Does a store with only `name` set match the 1.x store? The Kafka Streams defaults equal the 2.0 defaults since #767; check windowed and session stores (retention, window size).
- The exact processor name format in the 1.x log (1.3.2 logs `topology.describe()` in `TopologyGenerator`).
- Can the shared outer-join store, the foreign-key join subscription store, `toTable` and `suppress` be named in YAML (D3)?
- Precedence when a step sets `name:` and its store has no `store.name`: the store takes the step name, possibly with a suffix. Check that processor and store names may be equal in Kafka Streams.
