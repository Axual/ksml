# Spec Delta

## ADDED Requirements

### Requirement: Unnamed stores get stable names
A stateful operation that does not declare a store SHALL get a store whose name KSML builds from the namespace, the pipeline name and the operation type. When a pipeline has more than one such operation of the same type, the second and later ones SHALL get a counter suffix (`_2`, `_3`, ...) that counts only operations of that type within the pipeline. KSML SHALL stop with an error when an operation with this suffix has a store or internal topic with a generated name, because the suffix follows the order of the operations. A declared store without a name SHALL be named in the same way.

#### Scenario: Pipeline added above
- **WHEN** a definition has pipeline `count_clicks` with a `count` without a store, and a pipeline `count_pages` is added before it
- **THEN** the store and changelog topic of `count_clicks` keep their names, and after a restart the counts continue from the stored state

#### Scenario: Pipelines removed or reordered
- **WHEN** another pipeline is removed from the definition, or the pipelines are reordered
- **THEN** the stores of the remaining pipelines keep their names

#### Scenario: Stateless step added in the same pipeline
- **WHEN** a `peek` step is added at the start of a pipeline with a `count` without a store
- **THEN** the store of the `count` keeps its name

#### Scenario: Declared store without a name
- **WHEN** a `count` declares a store with options but without `name`, and a pipeline is added above or a `peek` is added before it
- **THEN** the store keeps its name

#### Scenario: Buffer of suppress
- **WHEN** a step is added before a `suppress` in the same pipeline
- **THEN** the buffer store of the `suppress` and its changelog topic keep their names

#### Scenario: Two operations of the same type
- **WHEN** a pipeline has two `count` operations without a store and without `name:`
- **THEN** the definition doesn't start, and the error names both counts

#### Scenario: Two operations of the same type, the second with a store name
- **WHEN** a pipeline has two `count` operations without `name:`, and the second declares a store with a name
- **THEN** the second operation has the name of the first with the suffix `_2`, and the definition starts

### Requirement: Operations in a branch are named after every branch
An operation with a store in a branch SHALL get every branch it is in, from the outer to the inner branch, after the pipeline in its generated name. The counter suffix SHALL count per pipeline and branches.

#### Scenario: Operations in nested branches
- **WHEN** pipeline `count_clicks` has a `branch` whose first branch has a `branch` with a `count` without a store in each of its two branches
- **THEN** the stores are named `<namespace>_count_clicks_branch1_branch1_count` and `<namespace>_count_clicks_branch1_branch2_count`

#### Scenario: Operation added in an inner branch
- **WHEN** a second `count` is added to the first of two inner branches that each have a `count` without a store
- **THEN** the store of the `count` in the second inner branch keeps its name

### Requirement: Operations in a branch without a name stop the topology
An operation without `name:` in a branch that has a generated store or internal topic SHALL stop the topology with an error that lists it with the `name:` that keeps its current names, because the name follows the position of the branch.

#### Scenario: Count in a branch
- **WHEN** a `branch` has a `count` without `name:` and without a store name in each of two branches
- **THEN** the definition doesn't start, and the error names both counts with `name: <pipeline>_branch1_count` and `name: <pipeline>_branch2_count`

#### Scenario: Count in a branch with the name from the error
- **WHEN** these counts get the `name:` that the error shows
- **THEN** the definition starts, and the stores keep the names `<namespace>_<pipeline>_branch1_count` and `<namespace>_<pipeline>_branch2_count`

#### Scenario: Count in a branch with a store name
- **WHEN** a `count` without `name:` in a branch declares a store with a name, and has no internal topic
- **THEN** the definition starts

### Requirement: Operations with an optional store keep their step name without one
A `filter`, `filterNot` or `mapValues` (also `mapValue` and `transformValue`) that declares no store SHALL be named after its step like other operations without a store, and SHALL NOT count for the names of operations with a store. With a declared store it SHALL be named like an operation with a store. A `groupBy` and `groupByKey` SHALL always be named like an operation with a store, because Kafka Streams names their repartition topic after them.

#### Scenario: Stateless operations
- **WHEN** pipeline `count_clicks` has a `filter`, a `filterNot` and a `mapValues` without a store at steps 1, 2 and 3
- **THEN** their processors are named `<namespace>_pipelines_count_clicks_via_step1_filter`, `..._via_step2_filterNot` and `..._via_step3_transformValue`

#### Scenario: Stateless filter added before a table filter with a store
- **WHEN** a `filter` without a store is added before a `filter` on a table that declares a store without a name
- **THEN** the store of the table `filter` keeps its name

### Requirement: Generated store names are unique
A generated store name SHALL be unique within the topology. A generated name that collides with another store, also when the names differ only in `.` and `_`, SHALL stop the topology with an error instead of getting a suffix.

#### Scenario: Generated name collides with a declared store
- **WHEN** a store declared elsewhere in the definition has the name generated for a `count` without a store, or a name that differs from it only in `.` and `_`
- **THEN** the topology does not start, and the error names both stores and asks for a different name

### Requirement: Explicit names win over generated names
When the user sets a `store.name`, KSML SHALL use it as the store name. Otherwise, when the step sets `name:`, KSML SHALL build the store name from it instead of from the pipeline and operation type. An operation with a store SHALL get exactly the name from its `name:`, prefixed with the namespace. When another step already uses that name, or uses it later, the topology SHALL stop with an error instead of adding a suffix.

#### Scenario: Explicit store name
- **WHEN** a `count` declares a store with `name: click_counts`
- **THEN** the store is named `click_counts`

#### Scenario: Named step without a store
- **WHEN** a `count` step sets `name: clicks_per_user` and declares no store
- **THEN** the store name is built from `clicks_per_user`, and does not change when the pipeline is renamed

#### Scenario: The same name on two steps
- **WHEN** two pipelines each have a `count` with `name: clicks_per_user`, or a `peek` and a `count` both have that name, in either order
- **THEN** the topology does not start, and the error names `<namespace>_clicks_per_user` and asks for a different name

#### Scenario: KSML 1.x name with a suffix
- **WHEN** one `count` sets `name: step2_001` and a later one sets `name: step2`
- **THEN** they are named `<namespace>_step2_001` and `<namespace>_step2`

### Requirement: Internal topics get stable names
The repartition topics of joins and `repartition`, and the subscription and response topics and the subscription store of foreign-key table joins, SHALL get names that KSML builds in the same way as store names. An operation with a store and without `name:` SHALL be named in the same way, because Kafka Streams names these topics and stores after the operation. No store or internal topic of a KSML topology SHALL have a name generated by Kafka Streams.

#### Scenario: Foreign-key join with a pipeline added above
- **WHEN** a pipeline with a foreign-key table join gets another pipeline added before it, which has a store operation at the same step
- **THEN** the subscription and response topics and the subscription store of the join keep their names

#### Scenario: Foreign-key join with a stateless step added before it
- **WHEN** a `peek` step is added before a foreign-key table join in the same pipeline
- **THEN** the subscription and response topics and the subscription store of the join keep their names

#### Scenario: Stream-stream join with stores without a name
- **WHEN** a stream-stream join at step 1 of pipeline `join_clicks` declares `thisStore` and `otherStore` without a name
- **THEN** the stores are named `<namespace>_join_clicks_join_this` and `<namespace>_join_clicks_join_other`, and keep their names when a pipeline is added above or a `peek` is added before the join

#### Scenario: Repartition with a stateless step added before it
- **WHEN** a `peek` step is added before a `repartition` step in the same pipeline
- **THEN** the repartition topic keeps its name

#### Scenario: Explicit naming enforced by Kafka Streams
- **WHEN** a definition is built with `ensure.explicit.internal.resource.naming=true` in the Kafka config
- **THEN** the topology builds and Kafka Streams reports no generated store or topic name, except the store `<topic>-STATE-STORE-<n>` of a table without a store and its changelog

### Requirement: Generated names are logged at startup
At startup KSML SHALL log at INFO every store and internal topic whose name it generated, with the pipeline, the step, the operation type and the `name:` that keeps the names, so that users can see the names and pin them.

#### Scenario: Count without a store
- **WHEN** a `count` at step 2 of pipeline `count_clicks` declares no store
- **THEN** the startup log names the pipeline, the step, the operation type and the store `myapp_count_clicks_count`, and `name: count_clicks_count` to keep it

#### Scenario: Logged name set on the step
- **WHEN** the `count` sets the `name:` that the startup log showed for it
- **THEN** its store keeps the name `myapp_count_clicks_count`, and the startup log no longer lists it

#### Scenario: Everything named
- **WHEN** every stateful step sets `name:` or declares a store with a name
- **THEN** the startup log lists no generated names

#### Scenario: Two counts without a name in one pipeline
- **WHEN** pipeline `count_clicks` has a `count` at step 2 and another at step 5, both without `name:` and without a store name
- **THEN** KSML stops with an error that names both counts with their stores `myapp_count_clicks_count` and `myapp_count_clicks_count_2` and the `name:` that keeps each one, and says that adding or removing a `count` would move their state

#### Scenario: Name from the error set on the step
- **WHEN** the `count` at step 5 sets the `name:` that the error showed for it
- **THEN** the definition starts, and its store keeps the name `myapp_count_clicks_count_2`

### Requirement: Too long internal topic names stop the start
Before Kafka Streams starts, the runner SHALL check that every internal topic name, with the application id, the Kafka Streams suffix and the prefix of the configured Axual topic pattern, has at most 249 characters. When a name is longer, the runner SHALL stop with an error that names the pipeline, the step and the full topic name. KSML SHALL NOT shorten or hash generated names.

#### Scenario: Name too long with the Axual topic prefix
- **WHEN** `axual.topic.pattern` adds a prefix, and a foreign-key join's subscription registration topic with that prefix is longer than 249 characters
- **THEN** the runner stops before Kafka Streams starts, with an error that names the pipeline, the step and the full topic name

#### Scenario: Names that fit
- **WHEN** every internal topic name with the prefix has at most 249 characters
- **THEN** the runner starts, and the names are not shortened

### Requirement: Generated stores use the Kafka Streams defaults
A store that KSML generates for an operation without a declared store SHALL be built from its name and the serdes of the operation's key and value types only, so that Kafka Streams chooses its type (`dsl.store.suppliers.class`), format (`dsl.store.format`), retention, caching and logging, as for a store without a name. A `toTable` and a foreign-key join without a declared store SHALL get a generated store only when the next step reads their table, because a store changes the output of a filter on the table. When Kafka Streams still builds their store, because a later step reads the table, the topology SHALL fail with an error that names the step.

#### Scenario: Count without a store
- **WHEN** a `count` operation declares no store
- **THEN** its store is persistent, timestamped, cached and logs to a changelog topic

#### Scenario: Count without a store, with in-memory DSL stores
- **WHEN** a `count` operation declares no store, and `dsl.store.suppliers.class` is the in-memory supplier of Kafka Streams
- **THEN** its store is an in-memory store, as Kafka Streams builds it, and the upgrade check makes no state directory for it

#### Scenario: toTable without a store
- **WHEN** a `toTable` operation declares no store, and the next step does not read its table
- **THEN** it has no store, and a `filter` after it sends a tombstone for each record that does not match, as in Kafka Streams

#### Scenario: toTable without a store, read by the next step
- **WHEN** a `toTable` operation declares no store, and the next step is a foreign-key join
- **THEN** its store is persistent, timestamped, cached and logs to a changelog topic, with a name after the operation

#### Scenario: toTable without a store, read by a later step
- **WHEN** a `toTable` operation declares no store, and a join in another pipeline reads its table through `as:`
- **THEN** the topology fails with an error that names the pipeline and the step, and asks for a `store`

### Requirement: KSML 1.x store names can be kept
A store that KSML 1.x left unnamed SHALL be nameable in the definition, so the user can set its 1.x name and keep its state.

#### Scenario: Store pinned to its 1.x name
- **WHEN** a KSML 1.x application counted into an unnamed store `KSTREAM-AGGREGATE-STATE-STORE-0000000003`, and this version starts with the same application id and a definition that sets `store.name` to that name
- **THEN** the store is restored from the existing changelog topic and the counts continue

#### Scenario: Pinned store with 1.x local state on the first start
- **WHEN** this version starts for the first time, a `count` sets `store: { name: KSTREAM-AGGREGATE-STATE-STORE-0000000003, type: keyValue }` without `logging`, and the state directory has local state of that store
- **THEN** the start goes on, because Kafka Streams gave the store a changelog in KSML 1.x, and the store keeps its local state

### Requirement: Declared window and session stores default to their windows
A window or session store declared on a windowed `count`, `reduce` or `aggregate` (also cogrouped) without `retention` SHALL get the retention that Kafka Streams gives a store it builds for those windows. A window store without `windowSize` SHALL get the window size of the windows.

#### Scenario: Windowed store pinned with a name and a type only
- **WHEN** a `count` in tumbling windows of 1 minute with a grace of 10 seconds declares `store: { name: KSTREAM-AGGREGATE-STATE-STORE-0000000005, type: window }`
- **THEN** the store gets a retention of 70 seconds and a window size of 1 minute, and the topology starts

#### Scenario: Session store pinned with a name and a type only
- **WHEN** a `count` in session windows with an inactivity gap of 1 minute and a grace of 10 seconds declares `store: { name: KSTREAM-AGGREGATE-STATE-STORE-0000000009, type: session }`
- **THEN** the store gets a retention of 70 seconds, and the topology starts

### Requirement: Generated stores are left out of the upgrade check
The check of KSML 1.x local state on the first start SHALL leave out stores that KSML adds for operations without a declared store, because their names are new, so KSML 1.x left no state under them.

#### Scenario: Generated store on the first start
- **WHEN** this version starts for the first time on a state directory and a `count` has no declared store
- **THEN** the upgrade check does not check the generated store

### Requirement: Stores declared without a name are checked under their KSML 1.x name
The check of KSML 1.x local state on the first start SHALL check a store that an operation declares without a name under the name KSML 1.x gave it, the step (for example `step2`), because KSML 2.0 names it after the pipeline and such a store had no changelog in KSML 1.x unless it set `logging: true`. When there is local state under the 1.x name, KSML SHALL stop before Kafka Streams starts, and change nothing.

#### Scenario: Local state under the 1.x name
- **WHEN** this version starts for the first time, a `count` at step 2 declares a store without a name, and the state directory has local state of a store `step2`
- **THEN** KSML stops, and the error asks to set `name: step2` on the store to keep the data, or to delete the files that it names to start the store empty

#### Scenario: No local state under the 1.x name
- **WHEN** this version starts for the first time, and a `count` declares a store without a name that has no files under its 1.x name and no changelog topic `<application.id>-step2-changelog`
- **THEN** the start goes on

#### Scenario: RocksDB files without data under the 1.x name
- **WHEN** this version starts for the first time, a `count` at step 2 declares a store without a name, and the state directory has RocksDB files of a store `step2` without `.sst` files
- **THEN** KSML stops as for local state, because the data of the store can be in its changelog topic only

### Requirement: KSML 1.x stores that no step uses stop the first start
The check of KSML 1.x local state on the first start SHALL stop before Kafka Streams starts, and change nothing, when a task has local state of a store that the topology doesn't have, and whose name KSML 1.x built from the topology: a name that Kafka Streams generated, or the subscription store of a foreign-key join without a `name:`. KSML 2.0 renames these stores, so they would start empty without an error.

#### Scenario: Store that Kafka Streams named in 1.x
- **WHEN** this version starts for the first time, a `count` has no store, and the state directory has local state of a store `KSTREAM-AGGREGATE-STATE-STORE-0000000003` that the topology doesn't have
- **THEN** KSML stops, and the error names the store, its tasks and the files, and asks to set `store: { name: KSTREAM-AGGREGATE-STATE-STORE-0000000003, type: ... }` on the step to keep the data, or to delete the files to start the store empty

#### Scenario: Subscription store of a foreign-key join without a name in 1.x
- **WHEN** this version starts for the first time, a foreign-key join at step 2 has no `name:`, and the state directory has local state of a store `myapp_step2-subscription-store` (or `myapp_step2_001-subscription-store`, when another pipeline had the same step in 1.x) that the topology doesn't have
- **THEN** KSML stops, and the error asks to set `name: step2` (or `name: step2_001`) on the join to keep the data, or to delete the files that it names to start the store empty

#### Scenario: 1.x store still in the topology
- **WHEN** this version starts for the first time, the state directory has local state of `KSTREAM-AGGREGATE-STATE-STORE-0000000003` and of `myapp_step2-subscription-store`, and the definition pins the first with `store.name` and sets `name: step2` on the foreign-key join
- **THEN** the start goes on, and the stores keep their local state

#### Scenario: Files without data
- **WHEN** this version starts for the first time, a `count` has no store, and the state directory has a folder of a store `KSTREAM-AGGREGATE-STATE-STORE-0000000003` that the topology doesn't have, without `.sst` files
- **THEN** KSML stops as for local state, because the data of the store can be in its changelog topic only

### Requirement: Changelog topics of KSML 1.x stores that no step uses stop the first start
On the first start of a topology with stores, KSML SHALL list the topics of the cluster, and SHALL stop before Kafka Streams starts when it finds a topic `<application.id>-<store>-changelog` of a store with a KSML 1.x name (as in the requirements above, or the buffer store `<namespace>_pipelines_<pipeline>_via_step<n>_suppress-store` of a `suppress` without a `name:`) that the topology doesn't have. These topics hold the 1.x state when the state directory is empty. The names that KSML 1.x gave after the step SHALL only match with a namespace of the topology at the start. When KSML can't list the topics, it SHALL stop, and the error SHALL name `allowUnusedKsml1State`.

#### Scenario: Empty state directory with a 1.x changelog topic
- **WHEN** this version starts for the first time on an empty state directory, a `count` that had no store in KSML 1.x still has none, and the topic `<application.id>-KSTREAM-AGGREGATE-STATE-STORE-0000000001-changelog` exists
- **THEN** KSML stops, and the error names the store and the topic, and asks to set `store: { name: KSTREAM-AGGREGATE-STATE-STORE-0000000001, type: ... }` on the step to keep the data, or `allowUnusedKsml1State: true` to start the store empty

#### Scenario: Store pinned to the name of the 1.x changelog topic
- **WHEN** this version starts for the first time on an empty state directory, and the `count` sets `store: { name: KSTREAM-AGGREGATE-STATE-STORE-0000000001, type: keyValue }`
- **THEN** the start goes on, and Kafka Streams restores the store from the changelog topic

#### Scenario: Buffer store of a 1.x suppress
- **WHEN** this version starts for the first time on an empty state directory, a `suppress` at step 4 of pipeline `windowed` has no `name:`, and the topic `<application.id>-myapp_pipelines_windowed_via_step4_suppress-store-changelog` exists
- **THEN** KSML stops, and the error asks to set `name: pipelines_windowed_via_step4_suppress` on the suppress step to keep the data, or `allowUnusedKsml1State: true` to start it empty

#### Scenario: 1.x names of another application
- **WHEN** this version of application `orders` starts for the first time, and the topic `orders-v2-myapp_step2-subscription-store-changelog` of application `orders-v2` exists
- **THEN** the start goes on, because `v2-myapp_step2-subscription-store` doesn't start with a namespace of the topology, and KSML warns about the topic as below

#### Scenario: Topics can't be listed
- **WHEN** this version starts for the first time, the topology has stores, and listing the topics fails, for example after a timeout
- **THEN** KSML stops, and the error names `allowUnusedKsml1State`

### Requirement: Internal topics that no step uses give a warning on every start
On every start that the check doesn't stop, also after the first one, KSML SHALL list the topics of the cluster when the topology has stores or internal topics, and SHALL log one warning that names every topic that starts with `<application.id>-`, ends with `-changelog`, `-repartition`, `-subscription-registration-topic` or `-subscription-response-topic`, and that the topology doesn't create. When KSML can't list the topics after the first start, it SHALL log a warning and go on.

#### Scenario: 1.x repartition and subscription topics
- **WHEN** this version starts, and the topics `<application.id>-myapp_step2-repartition` and `<application.id>-myapp_step4-subscription-registration-topic` of KSML 1.x exist
- **THEN** the start goes on, and KSML warns that no step uses them

#### Scenario: Renamed pipeline
- **WHEN** this version starts after the first start, and the pipeline of a `reduce` without a store was renamed from `reduced` to `reduced2`
- **THEN** the start goes on, and KSML warns that no step uses `<application.id>-myapp_reduced_reduce-changelog`

#### Scenario: Topics can't be listed after the first start
- **WHEN** this version starts after the first start, and listing the topics fails
- **THEN** KSML logs a warning and the start goes on

### Requirement: allowUnusedKsml1State starts without the unused KSML 1.x state
When `ksml.allowUnusedKsml1State` is `true`, the check on the first start SHALL leave out the state of stores that KSML 1.x named and the topology doesn't use, local and in changelog topics, and SHALL only warn about these changelog topics, as about other internal topics that no step uses. The other checks on the first start SHALL still run. KSML SHALL NOT delete the old changelog topics.

#### Scenario: Start without the unused 1.x state
- **WHEN** this version starts for the first time with `allowUnusedKsml1State: true`, and the state directory has local state of `KSTREAM-AGGREGATE-STATE-STORE-0000000003`, which the topology doesn't have
- **THEN** the start goes on, KSML warns about the changelog topic of the old store if it exists, and the store of the step starts empty

#### Scenario: Other checks still run
- **WHEN** this version starts for the first time with `allowUnusedKsml1State: true`, and a persistent store that leaves out `logging` has local state
- **THEN** KSML stops, as without the setting
