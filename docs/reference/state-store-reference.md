# State Store Reference

State stores enable stateful stream processing in KSML by maintaining data across multiple messages. This reference covers state store configuration, usage patterns, and best practices.

For hands-on tutorials, please check out:

- [State Stores Intermediate Tutorial](../tutorials/intermediate/state-stores.md)
- [Custom State Stores Advanced Tutorial](../tutorials/advanced/custom-state-stores.md) 

## What are State Stores?

State stores allow KSML applications to:

- Maintain state between messages for aggregations, counts, and joins
- Track historical information for context-aware processing  
- Build complex business logic that depends on previous events

!!! note "Source tables and a store"

    A `table` is materialized in a KSML state store only when it has a `store` field. Without one, Kafka Streams materializes it only where an operation (such as a join) needs it, and `ksml-query` can not read the table. A `globalTable` is always materialized. See [Upgrading to 2.0.0](../migration-to-2.0.0.md#source-tables-are-only-materialized-when-they-have-a-store).

### Tables without a store

Whether there is a store before a [`filter`](operation-reference.md#filter) or
[`filterNot`](operation-reference.md#filternot) on a table changes what it sends. Both send a tombstone, a record with
a `null` value, for a record that they remove:

- Without a store, the step can't look up the previous value of the key. It sends a tombstone for every record that it
  removes, also for keys that were never in the result.
- With a store, the step can look up the previous value. It sends a tombstone only when the previous value was in the
  result, so only for keys that really leave the result.

The store can be on the table that the step reads, or on a table before it. For example, in a pipeline with a source
table, then `mapValues` without a store, then `filter`, a store on the source table is enough.

A `store` on the `filter` or `filterNot` step itself also gives fewer tombstones, but only with caching, which is on by
default for it: the cache does not send a tombstone for a key that is not in the filtered table. With `caching: false`
on that store, it does not change what the step sends.

Both ways give the same table, as in Kafka Streams. In both cases, Python code after `toStream` gets `None` for a
tombstone, so it must accept `None`. Without a store this happens more often, and a `mapValues` or `toStream` on such
a table also sends more records. See [Upgrading to 2.0.0](../migration-to-2.0.0.md#source-tables-are-only-materialized-when-they-have-a-store).

## State Store Types

KSML supports three types of state stores, each optimized for specific use cases:

| Type | Description | Use Cases | Examples                                                                                                          |
|------|-------------|-----------|-------------------------------------------------------------------------------------------------------------------|
| `keyValue` | Simple key-value storage | General lookups, non-windowed aggregations, manual state management | [`keyValue` type state store](../tutorials/intermediate/state-stores.md#1-predefined-store-configuration) |
| `window` | Time-windowed storage with automatic expiry | Time-based aggregations, windowed joins, temporal analytics | [`window` type state store](../tutorials/intermediate/aggregations.md#windowed-aggregation-example)               |
| `session` | Session-based storage with activity gaps | User session tracking, activity-based grouping | [`session` type state store](../tutorials/intermediate/windowing.md#session-window-user-activity-analysis)                                             |

## Configuration Methods

### 1. Pre-defined State Stores

Define once in the `stores` section, reuse across operations:

```yaml
--8<-- "docs-examples/intermediate-tutorial/state-stores/processor-predefined-store.yaml:17:26"
```

```yaml
--8<-- "docs-examples/intermediate-tutorial/state-stores/processor-predefined-store.yaml:17:26"
```

**Full example:**

- [Pre-defined State Stores Tutorial](../tutorials/intermediate/state-stores.md#1-predefined-store-configuration)

### 2. Inline State Stores

Define directly within operations for custom configurations:

```yaml
--8<-- "docs-examples/intermediate-tutorial/state-stores/processor-inline-store.yaml:58:67"
```

**Full example:**

- [Inline State Stores Tutorial](../tutorials/intermediate/state-stores.md#2-inline-store-configuration)

## Configuration Parameters

### Common Parameters (All Store Types)

| Parameter | Type | Required | Default | Description |
|-----------|------|----------|---------|-------------|
| `name` | String | No | Operation name | Unique identifier for the state store, see [Store Names](#store-names) |
| `type` | String | Yes | - | Store type: `keyValue`, `window`, or `session` |
| `keyType` | String | Yes | - | Data type for keys (see [Data Types Reference](data-and-formats-reference.md)) |
| `valueType` | String | Yes | - | Data type for values |
| `persistent` | Boolean | No | `true` | If `true`, uses RocksDB (disk); if `false`, uses in-memory storage |
| `caching` | Boolean | No | See below | If `true`, improves read performance but delays updates |
| `logging` | Boolean | No | `true` | If `true`, creates changelog topic for fault tolerance (in addition to local storage) |
| `timestamped` | Boolean | No | `true` | If `true`, stores timestamp with each entry. Has no effect on session stores: `true` there logs a warning |

These defaults are the same as in Kafka Streams. Set an option to `false` to turn it off. Without `caching`, the
default depends on how the store is used, again as in Kafka Streams:

- When an operation such as `aggregate`, `count`, `reduce` or a table materializes the store, it is cached.
- When Python functions use the store (it is listed in their `stores`), it is not cached.

GlobalTables without a `store` are not affected: their stores stay in memory without a changelog topic. A table
without a `store` has no KSML store, see the note at the top of this page.

### Store Format

With `dsl.store.format: HEADERS` in the `kafka` section of the runner config, KSML builds declared stores in the
headers-aware format of Kafka Streams, which can keep headers with each value:

```yaml
kafka:
  dsl.store.format: HEADERS
```

This applies to key-value and window stores that are persistent and timestamped (both are the default), whether an
operation materializes them or Python functions use them, and to the window stores of stream-stream joins. It does not
apply to in-memory stores (`persistent: false`), key-value and window stores with `timestamped: false`, and versioned
stores: Kafka Streams has no headers-aware format for them. Session stores are not timestamped, so they are
headers-aware when they are persistent. With the default value
`DEFAULT`, no store is headers-aware. Python functions use headers-aware stores with the same methods as before; see
[Headers-Aware Stores](#headers-aware-stores). The [KSML test runner](../getting-started/testing-your-pipeline.md)
always uses `DEFAULT`.

A `count` or `reduce` (also in windows) without a `store`, and a `toTable` or foreign-key join without a `store` whose next step reads its table, get a store that Kafka Streams builds from its name only, as for a store
without a name. So `dsl.store.format` applies to them as in Kafka Streams, and so does `dsl.store.suppliers.class`, which
can make them in-memory stores. A table without a `store` gets no KSML store: Kafka Streams builds its store, with
`dsl.store.format`, only where an operation needs it. A globalTable without a `store` keeps an in-memory store, which is
not headers-aware.

**Changing the format of a running application:** a store keeps its data on disk and in its changelog topic in the
format it was created with. Before you switch `dsl.store.format` on an application that already has state, reset the
application or give it a new `application.id`. Switching back from `HEADERS` to `DEFAULT` is not supported.

### Window Store Specific Parameters

| Parameter | Type | Required | Default | Description |
|-----------|------|----------|---------|-------------|
| `windowSize` | Duration | No (yes for a declared store of a stream-stream join, and when only Python functions use the store) | Window size of the operation, see below | Size of the time window (must match operation's window duration) |
| `retention` | Duration | No (yes for a declared store of a stream-stream join, and when only Python functions use the store) | See below | How long to retain window data (at least windowSize + grace period) |
| `retainDuplicates` | Boolean | No | `false` | Whether to keep duplicate entries in windows |

### KeyValue Store Specific Parameters

| Parameter | Type | Required | Default | Description |
|-----------|------|----------|---------|-------------|
| `versioned` | Boolean | No | `false` | If `true`, maintains version history of values |
| `historyRetention` | Duration | No (Yes if versioned) | - | How long to keep old versions |
| `segmentInterval` | Duration | No | - | Segment size for versioned stores |

**Important:** Versioned stores (`versioned: true`) do not support caching. When an operation materializes a
versioned store, Kafka Streams ignores caching. For a versioned store that Python functions use, do not set
`caching: true`. Like other stores, a versioned store is persistent unless it sets `persistent: false`, in which case
it becomes an in-memory store without versions.

**Note:** Key-value stores have no `retention`: an entry stays until it is deleted or overwritten. For a versioned store, `historyRetention` sets how long old versions are kept.

### Session Store Specific Parameters

| Parameter | Type | Required | Default | Description |
|-----------|------|----------|---------|-------------|
| `retention` | Duration | No | See below | How long to retain session data (at least inactivity gap + grace period) |

**Defaults on windowed operations:** a window or session store that a windowed `count`, `reduce` or `aggregate`
declares without `retention` gets the retention that Kafka Streams gives a store it builds for those windows: window
size + grace for tumbling and hopping windows, 2 × time difference + grace for sliding windows, inactivity gap + grace
for session windows. A window store without `windowSize` gets the window size of the windows (the time difference for
sliding windows). A window store that Python functions use, declared under `stores:`, has no windows to take these
from, so it sets both. The `thisStore` and `otherStore` of a stream-stream join get no defaults either: they set both,
see [For Stream-Stream Joins](#for-stream-stream-joins).

## Store Names

The name of a store is its identity: Kafka Streams keeps the data of a store in a changelog topic
`<application.id>-<store name>-changelog` and in a local directory with the store name. When a new version of a
definition gives a store another name, the store starts empty, and the old changelog topic is no longer read.

### How KSML Names Stores

A store gets its name from the first of these that applies:

1. `store.name` (or the `name` of a store under `stores:`).
2. The step's `name:`, prefixed with the namespace: `name: click_counter` gives `myapp_click_counter`.
3. A generated name: `<namespace>_<pipeline>_<operation type>`.

The namespace is the key of the definition under `definitions:` in the runner config. A pipeline can have only one
operation of each type without a name that gets a store or an internal topic. When it has more, the definition doesn't
start, see [Taking over another store's data](#which-changes-keep-the-state). A `groupByKey` or a join gets a
repartition topic only after a step that changes the key, such as `selectKey` or `map`, so such a step can make a
`groupByKey` or join count. Operations in a branch also get the branch in their name, and in a nested branch every
level: `myapp_<pipeline>_branch1_branch2_count`. A branch is named by its position, so an operation in a branch that
gets a store or an internal topic needs a `name:`, otherwise the definition doesn't start.

For example, in the definition `myapp`:

```yaml
pipelines:
  count_clicks:
    from: user_clicks
    via:
      - type: groupByKey
      - type: count                   # store myapp_count_clicks_count
      - type: toStream
      - type: peek
        forEach:
          code: log.info("{}", key)
      - type: groupByKey
        name: group_after_peek          # no topic now, but a step that changes the key above would give it one
      - type: count
        name: count_after_peek          # store myapp_count_after_peek; without a name: the definition doesn't start
      - type: toStream
    to: click_counts
```

The changelog topic of the first store is `<application.id>-myapp_count_clicks_count-changelog`.

A `toTable` or a foreign-key join without a `store` has a store only when a later step reads its table, as in Kafka
Streams. A store would change what a `filter` on the table sends. When the next step reads the table (a join, `groupBy`
or `suppress`), the store gets a generated name. When another later step reads it, for example a join in another
pipeline through `as:`, the definition doesn't start until the step has a `store`.

Some stores and internal topics are named after their operation, with a suffix of Kafka Streams. Those follow the
same rule, so a `name:` on the step names them too:

| Operation | Stores and internal topics |
|-----------|----------------------------|
| `groupBy`, `groupByKey` | Repartition topic `<operation>-repartition` (when needed), or `<store name>-repartition` when the step declares a `store` with a name |
| `join` / `leftJoin` / `outerJoin` of two streams | Window stores `<operation>_this` and `<operation>_other` when `thisStore` and `otherStore` have no name. Without `thisStore` and `otherStore`, Kafka Streams names the window stores `<operation>-this-join-store` and `<operation>-other-join-store` (an outer join has `-outer-this-join-store`, and a left or outer join has `-outer-other-join-store`). A missing `otherStore` is named after `thisStore`: `<thisStore>-other-join-store` (`<thisStore>-outer-other-join-store` in a left or outer join). Shared store `<thisStore>-outer-shared-join-store` or `<thisStore>-left-shared-join-store`, or `<operation>-...` without `thisStore` |
| `join` / `leftJoin` of a stream with a table | Repartition topic `<operation>-repartition` (when needed) |
| `join` / `leftJoin` of two tables on a foreign key | Result store `<operation>`; subscription store `<operation>-subscription-store`; topics `<operation>-subscription-registration-topic` and `<operation>-subscription-response-topic` |
| `suppress` | Buffer store `<operation>-store` |
| `repartition` | Repartition topic `<operation>-repartition` |

Here `<operation>` is the name of the operation: `myapp_<pipeline>_<type>`, or `myapp_<name>` with a `name:` on the
step. Kafka Streams prefixes every internal topic with the `application.id`, like changelog topics.

GlobalTables, and tables with a `store`, are named after their topic. A table without a `store` gets a store from
Kafka Streams only when an operation such as a join or `groupBy` needs it, named `<topic>-STATE-STORE-<number>`. This
name can change when you add or remove a table. With `topology.optimization: all` (the default of the runner) that is
safe, because Kafka Streams rebuilds the store from the topic. With `topology.optimization: none` KSML does not start,
see [Upgrading to 2.0.0](../migration-to-2.0.0.md#source-tables-are-only-materialized-when-they-have-a-store).

### Which Changes Keep the State

| Change to the definition | Generated name | Explicit name |
|--------------------------|----------------|---------------|
| Add, remove or reorder other pipelines | ✅ kept | ✅ kept |
| Add a stateless step (`peek`, `map`, or `filter` and `mapValues` without a `store`, ...) to the pipeline | ✅ kept, but a step that changes the key (`selectKey`, `map`, ...) gives a later `groupByKey` or join a repartition topic: ❌ doesn't start when it is the second of its type without `name:` | ✅ kept |
| Add a stateful step of another type after this one | ✅ kept | ✅ kept |
| Add a stateful step of the same type before or after this one | ✅ kept when the new step has a `name:`, ❌ doesn't start without it | ✅ kept |
| Remove a stateful step of the same type before this one | ✅ kept | ✅ kept |
| Rename the pipeline | ❌ starts empty | ✅ kept |
| Add or remove a branch before this one in a `branch` step | ❌ doesn't start without `name:` | ✅ kept |
| Rename the definition (its key under `definitions:`) | ❌ starts empty | ✅ kept with `store.name`, ❌ starts empty with `name:` on the step |

**Taking over another store's data:** a generated name doesn't follow the step, it follows the type of the step in
the pipeline. When you add a `count` without `name:` before the first `count` in the example above, the new `count`
would get `myapp_count_clicks_count`, and with it the data of the old one, and the counts would be wrong. So KSML
doesn't start when a pipeline has more than one stateful step of the same type without `name:`, see
[Name Your Stores](#name-your-stores). Branches are named by their position in the same way: when you add a branch
before another one, its steps would take over the data of the branch that had their number before. So KSML doesn't
start when a stateful step in a branch has no `name:`.

**Renaming the definition:** the namespace is part of generated names and of names from `name:` on the step, but not
of `store.name`. The subscription store of a foreign-key join and the buffer of `suppress` are named after the
operation, so they always start empty when the namespace changes.

### Name Your Stores

Generated names keep the state through the common changes, and explicit names through more. Give a stateful step a
`name:`, or its store a `name`, when you need to keep its state:

```yaml
      - type: count
        name: click_counter             # store myapp_click_counter
```

A new name gives a new, empty store. In an application that already runs, use the name from the startup log, see
below.

This is also the advice of Kafka Streams, see
[Naming Operators in a Kafka Streams DSL Application](https://kafka.apache.org/documentation/streams/developer-guide/dsl-topology-naming/).
Names are fixed strings: keep them once the application runs. A `name:` on the step also names the internal topics
of the operation, and `store.name` names only the store. Only `store.name` is used without the namespace, so it is the
only name that stays the same when you rename the definition.

To find the names to keep, look at the startup log. KSML logs every store and internal topic name it generated, with
the pipeline, the step, and the `name:` that keeps them:

```
Generated store and topic names. To keep them when you change the definition, set the name: after the arrow on the step (changelog topic: myapp-<store>-changelog):
  pipeline "count_clicks", step2 (count): store myapp_count_clicks_count -> name: count_clicks_count
```

Set this name on the step as it is. KSML adds the namespace to a `name:`, so the name has no `myapp_`:

```yaml
      - type: count
        name: count_clicks_count        # store myapp_count_clicks_count, as before
```

Steps and stores with a name are not in this log. When a pipeline has more than one step of the same type without a
`name:`, KSML stops with an error that lists these steps, because their names follow their order:

```
These steps of the same type in a pipeline have no name:. Their names follow their order, so adding or removing one would move the data of the others. Set name: on them (the name: after the arrow keeps the current names; if you added or removed one since the last start, use the names from that startup log, and give a new step a new name):
  pipeline "count_clicks", step2 (count): store myapp_count_clicks_count -> name: count_clicks_count
  pipeline "count_clicks", step5 (count): store myapp_count_clicks_count_2 -> name: count_clicks_count_2
```

A step whose stores all have a name and that has no internal topic is not in the error, because its state can't
move.

Set the names in the same deploy as the change of the definition. You can also keep only the store with
`store.name` and the full store name, for example `name: myapp_count_clicks_count`, but then the internal topics of
the step can still change. When you add a stateful step of the same type before a step with a kept name, give the new
step a name too: its generated name would be the one you kept, and the definition doesn't start.

Two stores can't have the same name. When a generated name is equal to the name of another store, also when they
differ only in `.` and `_`, the definition doesn't start. The same holds for the name of an operation with a store:
a `name:` that is already used by another step, or that is equal to a generated operation name, stops the definition
too. KSML doesn't add a suffix like `_001`, because the stores and topics would then depend on the order of the
pipelines.

KSML leaves only two names for Kafka Streams to generate: the store of a table without a `store`
(`<topic>-STATE-STORE-<number>`), which Kafka Streams rebuilds from the topic, and the store of a `toTable` or
foreign-key join without a `store` that Kafka Streams doesn't build. When every table, `toTable` and foreign-key join
has a `store`, you can set `ensure.explicit.internal.resource.naming: true` in the `kafka` section of the runner
config. Kafka Streams then stops when an internal topic or store would get a generated name. KSML doesn't set it by
default.

### Name Length

Kafka allows topic names of at most 249 characters. Kafka Streams names the internal topics of a store or operation
`<application.id>-<name><suffix>`. On Axual Platform, the topic pattern (`axual.topic.pattern`) adds a prefix to every
topic, also to internal topics: with `{tenant}-{instance}-{environment}-{topic}`, a changelog topic is
`<tenant>-<instance>-<environment>-<application.id>-<store name>-changelog`.

The longest suffix has 39 characters. So a name always fits when it has at most
`249 - length of the prefix - length of the application.id - 40` characters. For example, with the prefix
`mytenant-myinstance-dev-` (24 characters) and an `application.id` of 30 characters, that is 155 characters.
Generated names, such as `myapp_count_clicks_count`, usually have fewer than 60.

The exact limit depends on the suffixes of the operation:
`249 - length of the prefix - length of the application.id - 1 - length of the suffix`. These are the suffixes after
the name of the store or operation:

| Suffix | Characters | Topic |
|--------|-----------:|-------|
| `-changelog` | 10 | Changelog topic of a store |
| `-repartition` | 12 | Repartition topic |
| `-left-repartition` | 17 | Repartition topic of a join between two streams |
| `-right-repartition` | 18 | Repartition topic of a join between two streams |
| `-store-changelog` | 16 | Buffer of `suppress` |
| `_this-changelog` | 15 | Generated `thisStore` of a join between two streams |
| `_other-changelog` | 16 | Generated `otherStore` of a join between two streams |
| `_this-left-shared-join-store-changelog` | 38 | Shared store of a `leftJoin` between two streams, with a generated `thisStore` |
| `_this-outer-shared-join-store-changelog` | 39 | Shared store of an `outerJoin` between two streams, with a generated `thisStore` |
| `-left-shared-join-store-changelog` | 33 | Shared store of a `leftJoin` between two streams, after the name of `thisStore` |
| `-outer-shared-join-store-changelog` | 34 | Shared store of an `outerJoin` between two streams, after the name of `thisStore` |
| `-subscription-registration-topic` | 32 | Foreign-key join |
| `-subscription-store-changelog` | 29 | Foreign-key join |
| `-subscription-response-topic` | 28 | Foreign-key join |

For example, a foreign-key join with the prefix and `application.id` above can have a name of 162 characters.

KSML checks every internal topic name, with the prefix, at startup. Stores without a changelog topic are not checked:
the stores of global tables, of tables without a `store`, of tables when `topology.optimization` reuses their topic
(the default of the runner), and stores with `logging: false`. A name that is too long stops KSML with an error
that names the pipeline and the step (or the store) and the full topic name. To fix it, set a shorter `name:` on the
step: it replaces the pipeline and the operation type in the name. For a store, a shorter `name` in `store` also
works, and it is used without the namespace. Changing a name starts the store empty, see
[Which Changes Keep the State](#which-changes-keep-the-state).

For stores of KSML 1.x without a name, see
[Upgrading to 2.0.0](../migration-to-2.0.0.md#stores-and-internal-topics-without-a-name-get-new-names).

## Usage in Operations

### With Aggregations

State stores are automatically used by aggregation operations. The `store` of `count`, `reduce` and `aggregate` is
optional: without it, Kafka Streams builds the store, named after the operation (see
[How KSML Names Stores](#how-ksml-names-stores)). Add a `store` to set its name, type, caching or logging:

```yaml
pipelines:
  calculate_statistics:
    from: payment_stream
    via:
      - type: groupByKey
      - type: aggregate
        store:
          type: keyValue
          caching: false
```

**Full example:**

- [Aggregations with State Stores](../tutorials/intermediate/aggregations.md#complex-aggregate-json-format)

### With Manual State Access

Access state stores directly in functions for custom caching, enrichment, and state management:

```yaml
stores:
  user_profile_cache:
    name: user_profile_cache
    type: keyValue
    keyType: string
    valueType: json
    persistent: true
    logging: true
```


```yaml
functions:
  enrich_and_cache:
    type: valueTransformer
    code: |
      # Get cached data for this user
      cached_data = user_profile_cache.get(key)
```

**Full example**

??? info "State Store with Manual State Access (click to expand)"

    ```yaml
    {% include "../../ksml/src/test/resources/docs-examples/intermediate-tutorial/state-stores/producer-user-events.yaml" %}
    ```

??? info "State Store with Manual State Access (click to expand)"

    ```yaml
    {% include "../../ksml/src/test/resources/docs-examples/intermediate-tutorial/state-stores/processor-manual-store.yaml" %}
    ```

This example demonstrates:

- **Store declaration**: List store names in the function's `stores` parameter
- **State retrieval**: Use `store_name.get(key)` to read cached data
- **State storage**: Use `store_name.put(key, value)` to update cache
- **Null handling**: Check if `cached_data is not None` for first-time detection

**Key functions:**

- `store.get(key)` - Retrieve value from state store (returns None if not found)
- `store.put(key, value)` - Store key-value pair in state store

See [Key-Value Store Methods](#key-value-store-methods) for all methods.

### With Session Operations

Session stores track user activity with inactivity gaps and automatic timeout:
```yaml
pipelines:
  user_session_analysis:
    from: user_clicks
    via:
      - type: groupByKey
      - type: windowBySession
        inactivityGap: 2m  # Close session after 2 minutes of inactivity
        grace: 30s
      - type: count
        store:
          name: user_sessions
          type: session
          retention: 1h
          caching: false
```

**Full example:**

- [Session store type example](../tutorials/intermediate/windowing.md#session-window-user-activity-analysis)

**Session store patterns:**

- **Activity tracking**: Monitor user engagement and session duration
- **Timeout detection**: Identify inactive sessions for cleanup
- **State aggregation**: Accumulate metrics within session boundaries

### With Windowed Operations

Window stores require specific configuration that varies by operation type:

#### For Aggregations (Count, Aggregate, etc.)

```yaml
pipelines:
  count_clicks_5min:
    from: user_clicks
    via:
      - type: groupByKey
      - type: windowByTime
        windowType: tumbling
        duration: 5m
        grace: 30s
      - type: count
        store:
          name: click_counts_5min
          type: window
          windowSize: 5m          # Must match window duration
          retention: 35m          # windowSize + grace + buffer
          caching: false
```

#### For Stream-Stream Joins

`thisStore` and `otherStore` are optional. Without them, Kafka Streams builds the two window stores with the size and
the retention of the join window, named after the operation (see [How KSML Names Stores](#how-ksml-names-stores)):

```yaml
pipelines:
  join_streams:
    from: stream1
    via:
      - type: join
        stream: stream2
        timeDifference: 15m
        grace: 5m
```

Declare the stores to set their options, such as `persistent`, or to turn off the changelog of the shared store (see below):

```yaml
pipelines:
  join_streams:
    from: stream1
    via:
      - type: join
        stream: stream2
        timeDifference: 15m
        grace: 5m
        thisStore:
          type: window
          windowSize: 30m         # Must be 2 × timeDifference
          retention: 35m          # 2 × timeDifference + grace
          retainDuplicates: true
        otherStore:
          type: window
          windowSize: 30m
          retention: 35m
          retainDuplicates: true
```

**Changelog topics of stream-stream joins:** A stream-stream join has two window stores, `thisStore` and
`otherStore`. A `leftJoin` or `outerJoin` also has a shared store for records that have not found a match yet.
Kafka Streams always gives the two window stores a changelog topic, also with `logging: false`. The `logging` setting
of the two window stores decides whether the shared store gets a changelog topic:

- Both `logging: false`: the shared store has no changelog topic.
- Otherwise (the default): the shared store has a changelog topic.

KSML logs a warning for a window store with `logging: false` when the setting has no effect: on a `join`, which has
no shared store, or when the other window store of a `leftJoin` or `outerJoin` doesn't set it too.

Kafka Streams names the shared store `<thisStore>-outer-shared-join-store` or `<thisStore>-left-shared-join-store`,
and keeps it in RocksDB when `thisStore` is persistent. KSML 1.x gave it a changelog topic only when `thisStore` set
`logging: true`, so the first start after the upgrade checks its local state, see
[Upgrading to 2.0.0](../migration-to-2.0.0.md#declared-stores-use-the-kafka-streams-defaults).

### Retention Guidelines

**For Window Aggregations:**
```
retention = windowSize + gracePeriod + processingBuffer
```

**For Stream-Stream Joins:**
```
windowSize = 2 × timeDifference
retention = 2 × timeDifference + gracePeriod
```

**Full examples:**

- [Windowed Aggregations](../tutorials/intermediate/windowing.md#tumbling-window-click-counting)
- [Stream-Stream Joins](../tutorials/intermediate/joins.md#stream-stream-join)

## Python Store Methods

Python functions can call these methods on the stores listed in their `stores`.

### Keys and Values

Keys and values are converted to the `keyType` and `valueType` of the store. This matters for numbers: Python has one
`int` type, while a store with `valueType: long` needs a long and a store with `valueType: int` an int. So
`store.put(key, count + 1)` works on both. The keys of all methods are converted too, so `store.get(5)` finds the value
that `store.put(5, ...)` wrote.

A value is only converted to a type of the same kind:

| Store type                     | Accepted Python values                               |
|--------------------------------|------------------------------------------------------|
| `byte`, `short`, `int`, `long` | `int`, within the range of the type                  |
| `float`, `double`              | `int` or `float`                                     |
| `string`                       | `str`                                                |
| `boolean`                      | `bool`                                               |
| `bytes`                        | `bytes`, a `bytearray`, or a list or tuple of ints from 0 to 255 |

Reads return the value of a `bytes` store as Python `bytes`.

This is stricter than the conversion of a function result to its `resultType`, on purpose: a function with
`resultType: long` may return `5.0`, but `store.put(key, 5.0)` on a `long` store raises `TypeError`, so a value of the
wrong kind is never stored by accident.

Other values raise a Python error that you can catch with `except Exception`, and nothing is written:

- `TypeError` - a value of another kind, for example a `float` on a `long` store (also a whole number like `2.0`), a
  `str` on a `long` store, or an `int` on a `string` store. Convert the value first, for example with `int(...)` or
  `str(...)`. A `bool` on a number store is also a `TypeError`, although in Python `True` is an `int` too
- `ValueError` - an `int` out of range, for example `2 ** 40` on an `int` store, `10 ** 400` on a `double` store, or
  `300` in a list for a `bytes` store

The message names the store and the types, not the value, for example
`TypeError: Store counts: value must be long, got float`.

`None` is not converted, so `store.put(key, None)` still deletes the key. A `None` key in a method that takes one key,
such as `get`, `put`, `putIfAbsent`, `putAll`, `delete` or `fetch`, raises `ValueError`, because Kafka does not accept
it. `None` as a bound of a range, for example in `range`, means no bound. For session keys, see
[Session Store Methods](#session-store-methods). Stores with other types (`json`, `avro:...`
and other schema types, unions, enums, or no `keyType` / `valueType`) get keys and values as they are. Stores in the
`assert` blocks of the [KSML test runner](../getting-started/testing-your-pipeline.md) convert the same way.

### Key-Value Store Methods

- `store.get(key)` - The value of the key, or `None`
- `store.put(key, value)` - Store the value. A value `None` deletes the key
- `store.delete(key)` - Remove a key, and return its old value
- `store.putIfAbsent(key, value)` - Store the value only if the key has none, and return the existing value
- `store.putAll(entries)` - Store many entries in one call. `entries` is a list or an iterator of `(key, value)` pairs or dicts with `key` and `value`, so `store.putAll(other_store.all())` copies a store. All entries are kept in memory first, so use this for small stores only. A value `None` deletes the key
- `store.range(keyFrom, keyTo)` and `store.reverseRange(keyFrom, keyTo)` - Entries from `keyFrom` to `keyTo`, both included, in key order or in reverse. `None` means no bound
- `store.all()` and `store.reverseAll()` - All entries, in key order or in reverse
- `store.prefixScan(prefix)` - Entries whose key starts with `prefix`. The prefix is compared with the stored keys as UTF-8 bytes, so it only works for stores with `keyType: string`; on a store with another declared key type it raises `TypeError`. An empty prefix returns all entries
- `store.approximateNumEntries()` - Estimated number of entries

Keys are ordered by their serialized bytes, not by their value. For string keys this is UTF-8 byte order: `"B"` comes before `"a"`, and `"a"` before `"ab"` before `"b"`. For number keys this is not numeric order: negative numbers come after positive numbers, so `range(-10, 10)` on a `long` key store returns nothing.

Besides the [conversion of keys and values](#keys-and-values), `putAll` and `prefixScan` check the form of their
arguments and raise a Python error that you can catch with `except Exception`:

- `TypeError` - the argument has the wrong kind: `putAll` gets something that is not a list or an iterator, or an entry that is not a pair or a dict; `prefixScan` gets a prefix that is not a string, or runs on a store whose `keyType` is not `string`
- `ValueError` - the argument has the right kind, but wrong content: a pair that does not have 2 elements, or a dict without `key` or `value`

The message names the position of the bad entry, for example `putAll entry 1 must be a (key, value) pair ...`. A `putAll` call with a bad entry writes nothing.

### Window Store Methods

Times are in milliseconds. `timeFrom` and `timeTo` select windows by their start time, both included.

- `store.put(key, value, windowStartTimestamp)` - Store the value in the window that starts at `windowStartTimestamp`
- `store.fetch(key, time)` - The value of the window that starts at `time`, or `None`
- `store.fetch(key, timeFrom, timeTo)` and `store.backwardFetch(key, timeFrom, timeTo)` - The windows of one key,
  oldest first or newest first. The key of each entry is the window start time
- `store.fetch(keyFrom, keyTo, timeFrom, timeTo)` and `store.backwardFetch(keyFrom, keyTo, timeFrom, timeTo)` - The
  windows of a range of keys
- `store.fetchAll(timeFrom, timeTo)` and `store.backwardFetchAll(timeFrom, timeTo)` - The windows of all keys
- `store.all()` and `store.backwardAll()` - All windows in the store

### Session Store Methods

A session is identified by a dict with `key`, `start` and `end` (times in milliseconds, as `int`). A session with one
record has `start` equal to `end`. The session keys that `fetch` and `findSessions` return can be passed back to `put`
and `remove`; their `startTime` and `endTime` fields are ignored. For a session key that is not valid, `put` and
`remove` raise a Python error and write nothing:

- `TypeError` - the session key is not a dict, or `start` or `end` is not an `int`
- `ValueError` - `key`, `start` or `end` is missing, `key` is `None`, a time is out of the range of a long, `start` is
  negative, or `start` is after `end`

- `store.put(sessionKey, value)` - Store the value of a session
- `store.remove(sessionKey)` - Remove a session
- `store.fetchSession(key, sessionStartTime, sessionEndTime)` - The value of one session, or `None`
- `store.fetch(key)` and `store.backwardFetch(key)` - All sessions of one key, oldest first or newest first
- `store.fetch(keyFrom, keyTo)` and `store.backwardFetch(keyFrom, keyTo)` - All sessions of a range of keys
- `store.findSessions(key, earliestSessionEndTime, latestSessionStartTime)` and
  `store.backwardFindSessions(key, earliestSessionEndTime, latestSessionStartTime)` - The sessions of one key that end
  at or after `earliestSessionEndTime` and start at or before `latestSessionStartTime`
- `store.findSessions(keyFrom, keyTo, earliestSessionEndTime, latestSessionStartTime)` and
  `store.backwardFindSessions(keyFrom, keyTo, earliestSessionEndTime, latestSessionStartTime)` - The same for a range
  of keys

### Order of Window and Session Entries

For window and session stores, when the entries have more than one key (`all()`, `fetchAll()`, key ranges and their
`backward` versions), the order depends on the store. An in-memory store sorts them by time first, then by key. A
RocksDB store keeps its data in time segments: it sorts the entries by segment first, then by key, then by time. The
time is the window start for window stores and the session end for session stores.

### Timestamped Key-Value Stores

A key-value store keeps a timestamp with each value, unless it sets `timestamped: false` or is versioned. The store of a
`count`, `aggregate`, `reduce` or table (not a versioned table) is timestamped in Python even with `timestamped: false`.
In Python it has the same methods as a plain key-value store, and they return the same results, so the same code works
on both kinds of store:

- `store.get(key)`, `store.delete(key)` and `store.putIfAbsent(key, value)` return only the value
- `store.all()`, `store.range(...)`, `store.reverseRange(...)`, `store.reverseAll()` and `store.prefixScan(prefix)`
  give entries with `key` and `value`
- `store.put(key, value)`, `store.putIfAbsent(key, value)` and `store.putAll(entries)` store the values with the
  timestamp of the record that is being processed. In `put` and `putAll`, a value `None` deletes the key

To work with the timestamps, use these methods. They only exist on timestamped stores:

- `store.getWithTimestamp(key)` - A dict with `value` and `timestamp`, or `None` if the key is not found
- `store.put(key, value, timestamp)` and `store.putIfAbsent(key, value, timestamp)` - Store the value with the given
  timestamp in milliseconds
- `store.allWithTimestamp()`, `store.rangeWithTimestamp(keyFrom, keyTo)`,
  `store.reverseRangeWithTimestamp(keyFrom, keyTo)`, `store.reverseAllWithTimestamp()` and
  `store.prefixScanWithTimestamp(prefix)` - Entries with `key`, `value` and `timestamp`

The store of a `count`, `aggregate`, `reduce` or table keeps timestamps unless it is persistent and sets
`timestamped: false`. In that case, the `*WithTimestamp` methods can return `-1` as the timestamp: always without
caching, and with `caching: true` once the entry has left the cache (for example after a restart). Do not pass this
timestamp to `put`.

In `putAll`, a dict entry can have a `timestamp` field. That entry is stored with this timestamp, so
`store.putAll(other_store.allWithTimestamp())` copies a store with its timestamps. A `(key, value, timestamp)` tuple
is not accepted. A plain key-value store ignores the `timestamp` field.

A negative timestamp raises a `ValueError` and writes nothing, because Kafka cannot write it to a changelog topic.
To copy a store that returns `-1` as the timestamp, use `store.putAll(other_store.all())`: the entries then get the
timestamp of the current record.

```python
last = store.getWithTimestamp(key)
if last is not None and last["timestamp"] > timestamp_limit:
  log.info("recent value: {}", last["value"])
store.put(key, value)  # stored with the timestamp of the current record
```

### Timestamped Window Stores

A windowed aggregation, such as `count` or `aggregate`, keeps its results in a timestamped window store, and so does a
window store under `stores`, unless it sets `timestamped: false`. When a Python function lists such a store in its
`stores`, it gets the same methods as a [plain window store](#window-store-methods), with the same results:

- `store.fetch(key, time)` returns only the value
- `store.fetch(...)`, `store.backwardFetch(...)`, `store.fetchAll(...)`, `store.backwardFetchAll(...)`, `store.all()`
  and `store.backwardAll()` give entries with `key` and `value`
- `store.put(key, value, windowStartTimestamp)` stores the value with the timestamp of the record that is being processed

To work with the timestamps, use these methods:

- `store.fetchWithTimestamp(key, time)` - A dict with `value` and `timestamp`, or `None` if there is no value
- `store.put(key, value, windowStartTimestamp, timestamp)` - Store the value with the given timestamp
- `fetchWithTimestamp`, `backwardFetchWithTimestamp`, `fetchAllWithTimestamp`, `backwardFetchAllWithTimestamp`,
  `allWithTimestamp` and `backwardAllWithTimestamp` - The same arguments as the methods without `WithTimestamp`, and
  entries with `key`, `value` and `timestamp`

The store of a windowed aggregation keeps timestamps unless it is persistent and sets `timestamped: false`. In that
case, the `*WithTimestamp` methods can return `-1` as the timestamp: always without caching, and with `caching: true`
once the entry has left the cache (for example after a restart). Do not pass this timestamp to `put`.
A negative timestamp in `put` raises a `ValueError`, as on a timestamped key-value store.

### Headers-Aware Stores

With [`dsl.store.format: HEADERS`](#store-format), the stores that [Store Format](#store-format) lists can keep
headers with each value. Python
uses them with the same methods, and gets the same results, as without headers:

- A key-value store has the methods of a [timestamped key-value store](#timestamped-key-value-stores).
- A window store has the methods of a [timestamped window store](#timestamped-window-stores), including the
  `*WithTimestamp` methods.
- A session store has the methods of a [session store](#session-store-methods).

Reads never return headers. A write from Python stores the value with no headers, as Kafka Streams' own aggregations
do, so the headers of the record that is being processed don't go to the store and its changelog topic. A delete is
the exception: Kafka Streams sends the headers of the record that is being processed with the tombstone in the
changelog topic, also for its own stores.

### Versioned Key-Value Stores

A key-value store with `versioned: true` keeps the old values of a key for the `historyRetention` time. Unlike on the
other stores, `get` returns a dict, not the value:

- `store.get(key)` - The newest value, as a dict with `value` and `timestamp`, or `None`
- `store.get(key, as_of_timestamp)` - The value that was valid at `as_of_timestamp`, as a dict with `value`,
  `timestamp` and, if a newer value replaced it, `validTo`. `None` if there was no value
- `store.put(key, value, timestamp)` - Store the value from `timestamp` on. Returns the time until which the value is
  valid, `-1` if it is the newest value, or `-9223372036854775808` if it was not written
- `store.delete(key, timestamp)` - Delete the key from `timestamp` on, and return the value that was valid at that
  time as a dict, or `None`

`put` and `delete` do nothing when `timestamp` is older than the newest time the store has seen minus the
`historyRetention`.

### Reading Many Entries with Iterators

Store methods that return many entries return an iterator. Each entry is a dict with `key` and `value`.
The `key` depends on the method:

| Method | `key` of each entry |
|---|---|
| Key-value store: `all()`, `reverseAll()`, `range()`, `reverseRange()`, `prefixScan()` | the key |
| Window store: `fetch(key, timeFrom, timeTo)`, `backwardFetch(key, timeFrom, timeTo)` | the window start time |
| Window store: `all()`, `fetchAll()`, `fetch(keyFrom, keyTo, timeFrom, timeTo)` and their `backward` variants | a dict with `key`, `start`, `end`, `startTime` and `endTime` |
| Session store: `fetch()`, `findSessions()` and their `backward` variants | a dict with `key`, `start`, `end`, `startTime` and `endTime` |

`fetch(key, time)` on a window store returns one value, not an iterator.

Use the iterator like any Python iterator:

```python
for entry in store.all():
  log.info("key={}, value={}", entry["key"], entry["value"])

entries = list(store.all())
```

A store iterator holds resources (for RocksDB stores, native memory) until it is closed. KSML closes it when all
entries are read, and when the KSML function (the function in your definition) returns. So a loop can end early with
`break`, `return` or an exception:

```python
found = None
for entry in store.all():
  if entry["value"] == value:
    found = entry["key"]
    break
```

Do not keep an iterator in a global variable for a later call: it is closed by then, and using it raises an error.
A helper function that the KSML function calls, for example a `def` in `globalCode` or in a module, does not close
its iterators when it returns. They stay open until the KSML function returns. So in a helper that runs a loop, or
to close an iterator before the KSML function returns, use a `with` block. It closes the iterator at the end of the
block, also after `break`, `return` or an exception:

```python
def find_key(store, value):
  with store.all() as entries:
    for entry in entries:
      if entry["value"] == value:
        return entry["key"]
  return None
```

Iterators also have the methods `hasNext()`, `next()` (returns `None` after the last entry), `peekNextKey()`
(returns the next key without moving forward, or `None`) and `close()`.

## Storage Architecture

### Local Storage vs Changelog Topics

It's important to understand that `persistent` and `logging` control different aspects of state storage:

1. **`persistent: true`** → Uses RocksDB for local storage (survives process restarts)
2. **`persistent: false`** → Uses in-memory storage (lost on process restart)
3. **`logging: true`** → ADDITIONALLY replicates state to a Kafka changelog topic
4. **`logging: false`** → No changelog topic (only local storage)

**Key Point**: When `logging: true`, state is stored **BOTH** locally (RocksDB or memory) **AND** in the changelog topic. The changelog is for fault tolerance and recovery, not primary storage.

### Common Configuration Patterns

| Configuration | Description | Use Case |
|--------------|-------------|----------|
| `persistent: true, logging: false` | RocksDB only (local durability, no fault tolerance) | Development, non-critical state |
| `persistent: true, logging: true` | RocksDB + changelog (local durability + fault tolerance). The default | **Production (Recommended)** ✅ |
| `persistent: false, logging: true` | In-memory + changelog (fast access, fault tolerant) | High-performance with recovery |
| `persistent: false, logging: false` | In-memory only (fastest, data lost on restart) | Temporary caches, testing |

### Changelog Topics

When `logging: true` is configured:

- **Topic Name**: `<application.id>-<store-name>-changelog`
- **Compaction**: Topics are log-compacted to keep only the latest value per key
- **Recovery**: On restart/rebalance, missing local state is rebuilt from the changelog
- **Performance**: Normal reads use local storage (fast), changelog is only for recovery
- **Requirements**: Required for exactly-once semantics

## Performance Considerations

### Caching Impact

| Setting | Behavior | Use When |
|---------|----------|----------|
| `caching: true` | Batches updates, reduces downstream load | High-throughput with acceptable latency |
| `caching: false` | Immediate emission of all updates | Real-time requirements, debugging |

With caching, an operation emits the latest result for a key when Kafka Streams commits (`commit.interval.ms`) or when
the cache is full (`statestore.cache.max.bytes`), instead of emitting every update. Stores that operations materialize
are cached by default; see [Common Parameters](#common-parameters-all-store-types).

### Persistence Trade-offs

| Setting | Pros | Cons | Use When |
|---------|------|------|----------|
| `persistent: true` | Survives restarts, enables recovery | Slower, uses disk space | Production, critical state |
| `persistent: false` | Fast, memory-only | Lost on restart | Temporary state, caching |

### Logging Impact

| Setting | Pros | Cons | Use When |
|---------|------|------|----------|
| `logging: true` | Fault tolerance, fast recovery, exactly-once support | Additional Kafka topics, network/storage overhead | Production, fault tolerance needed |
| `logging: false` | Lower overhead, simpler setup | No recovery on failure | Development, non-critical state |

**Important**: Changelog logging supplements local storage - it does NOT replace it. State is always stored locally (RocksDB or memory) for fast access, with the changelog used only for recovery purposes.