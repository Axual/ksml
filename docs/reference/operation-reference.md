# Operation Reference

This document provides a comprehensive reference for all operations available in KSML. Each operation is described with its parameters, behavior, and examples.

## Introduction

Operations are the building blocks of stream processing in KSML. They define how data is transformed, filtered, aggregated, and otherwise processed as it flows through your application. Operations form the middle part of pipelines, taking input from the previous operation and producing output for the next operation.

Understanding the different types of operations and when to use them is crucial for building effective stream processing applications.

## Operations Overview

KSML supports 37 operations for stream processing. Each operation serves a specific purpose in transforming, filtering, aggregating, or routing data:

| Operation | Purpose | Common Use Cases |
|-----------|---------|------------------|
| **Stateless Transformation Operations** | | |
| [flatMap](#flatmap) | Transform one record into multiple records | Split batch messages, expand arrays |
| [flatMapValues](#flatmapvalues) | Transform one value into multiple values (preserves key) | Split a list in the value into records |
| [map](#map) | Transform both key and value | Change message format, enrich data |
| [mapKey](#mapkey) | Transform only the key | Change partitioning key |
| [mapValues](#mapvalues) | Transform only the value (preserves key) | Modify payload without affecting partitioning |
| [selectKey](#selectkey) | Select a new key from the value | Extract key from message content |
| [transformKey](#transformkey) | Transform key using custom function | Complex key transformations |
| [transformMetadata](#transformmetadata) | Change the headers or timestamp of a record | Add tracing headers, correct timestamps |
| [transformValue](#transformvalue) | Transform value using custom function | Complex value transformations |
| | | |
| **Filtering Operations** | | |
| [filter](#filter) | Keep records that match a condition | Remove unwanted messages |
| [filterNot](#filternot) | Remove records that match a condition | Exclude specific messages |
| | | |
| **Format Conversion Operations** | | |
| [convertKey](#convertkey) | Convert key format (e.g., JSON to Avro) | Change serialization format |
| [convertKeyValue](#convertkeyvalue) | Convert key and value format in one step | Change serialization format of both |
| [convertValue](#convertvalue) | Convert value format (e.g., JSON to Avro) | Change serialization format |
| | | |
| **Grouping & Partitioning Operations** | | |
| [groupBy](#groupby) | Group by a new key | Prepare for aggregation with new key |
| [groupByKey](#groupbykey) | Group by existing key | Prepare for aggregation |
| [repartition](#repartition) | Redistribute records across partitions | Custom partitioning logic |
| | | |
| **Stateful Aggregation Operations** | | |
| [aggregate](#aggregate) | Build custom aggregations | Complex calculations, custom state |
| [cogroup](#cogroup) | Combine several grouped streams into one aggregation | Totals from orders, refunds and bonuses |
| [count](#count) | Count records per key | Track occurrences |
| [reduce](#reduce) | Combine records with same key | Accumulate values |
| [suppress](#suppress) | Hold back table updates | Send one final result per window |
| | | |
| **Join Operations** | | |
| [join](#join) | Inner join two streams | Correlate related events |
| [leftJoin](#leftjoin) | Left outer join two streams | Include all left records |
| [merge](#merge) | Combine multiple streams into one | Stream unification |
| [outerJoin](#outerjoin) | Full outer join two streams | Include all records from both sides |
| | | |
| **Stream and Table Conversion Operations** | | |
| [toStream](#tostream) | Turn a table into a stream | Send table updates to a topic |
| [toTable](#totable) | Turn a stream into a table | Keep the latest value per key |
| | | |
| **Windowing Operations** | | |
| [windowBySession](#windowbysession) | Group into session windows | User session analysis |
| [windowByTime](#windowbytime) | Group into tumbling, hopping or sliding time windows | Time-based aggregations |
| | | |
| **Output Operations** | | |
| [forEach](#foreach) | Process without producing output | Side effects, external calls |
| [print](#print) | Print to the console or a file | Debugging, monitoring |
| [to](#to) | Send to a specific topic | Write results to Kafka |
| [toTopicNameExtractor](#totopicnameextractor) | Send to dynamically determined topic | Route to different topics |
| | | |
| **Control Flow Operations** | | |
| [branch](#branch) | Split stream into multiple branches | Conditional routing |
| [peek](#peek) | Observe records without modification | Logging, debugging |
| [punctuate](#punctuate) | Run a function on a schedule | Emit or clean up state periodically |

### Aliases

Some operations have a second name. Both names do the same.

| Alias | Same as |
|-------|---------|
| `mapValue` | [`mapValues`](#mapvalues) |
| `transformKeyValue` | [`map`](#map) |
| `transformKeyValueToKeyValueList` | [`flatMap`](#flatmap) |
| `transformKeyValueToValueList` | [`flatMapValues`](#flatmapvalues) |

`mapKey`, `selectKey` and `transformKey` are one operation with three names, and so are `mapValues` and `transformValue`.
They have their own sections below, because they are often used in different ways.

### Common parameters

Every operation in the `via` list of a pipeline has these parameters. The tables of the operations below do not
repeat them. `to`, `toTopicNameExtractor`, `forEach`, `print`, `branch` and `as` end a pipeline and are not in `via`,
so they have no `type`. The sections below list all their parameters, and `as` is in the
[Pipeline Reference](pipeline-reference.md#pipeline-properties).

| Parameter | Type   | Required | Description |
|-----------|--------|----------|-------------|
| `type`    | String | Yes      | The operation, for example `filter` |
| `name`    | String | No       | The name of the step. It also names the stores and internal topics of the step, see [Store Names](state-store-reference.md#store-names) |

## Choosing the Right Operation

When designing your KSML application, consider these factors:

- **State Requirements**: Stateful operations (aggregations, joins) require state stores and more resources
- **Partitioning**: Operations like `groupBy` may trigger data redistribution
- **Performance**: Some operations are more computationally expensive than others
- **Error Handling**: Handle errors in your Python code, see [Error Handling](../tutorials/intermediate/error-handling.md)

## Stateless Transformation Operations

Stateless transformation operations modify records (key, value, or both) without maintaining state between records. These operations are the most common building blocks for data processing pipelines.

### `map`

Transforms both the key and value of each record.

#### Parameters

| Parameter | Type   | Required | Description                                  |
|-----------|--------|----------|----------------------------------------------|
| `mapper`  | Object | Yes      | Specifies how to transform the key and value |

The `mapper` can be defined using:

- `expression`: A simple expression returning a tuple (key, value)
- `code`: A Python code block returning a tuple (key, value)

`transformKeyValue` is another name for `map`.

#### Example

```yaml
--8<-- "docs-examples/beginner-tutorial/filtering-transforming/processor-filtering-transforming-multiple-transform.yaml:67:68"
```

**Full example for `map`**:

- [Tutorial: Filtering and Transforming](../tutorials/beginner/filtering-transforming.md#applying-multiple-transformations)

### `mapValues`

Transforms the value of each record without changing the key. `mapValue` is another name for `mapValues`.

#### Parameters

| Parameter | Type   | Required | Description                          |
|-----------|--------|----------|--------------------------------------|
| `mapper`  | Object | Yes      | Specifies how to transform the value |
| `store`   | Object | No       | Only on a table: the key-value store that keeps the transformed table. Ignored on a stream |

The `mapper` can be defined using:

- `expression`: A simple expression
- `code`: A Python code block

#### Example

```yaml
--8<-- "docs-examples/intermediate-tutorial/branching/processor-order-processing.yaml:94:95"
```

**Full example for `mapValues`**:

- [Tutorial: Branching](../tutorials/intermediate/branching.md#example-2-multi-condition-data-processing-pipeline)

### `mapKey`

Transforms the key of each record without modifying the value.

#### Parameters

| Parameter | Type   | Required | Description                        |
|-----------|--------|----------|-----------------------------------|
| `mapper`  | Object | Yes      | Specifies how to transform the key |

The `mapper` can be defined using:

- `expression`: A simple expression returning the new key
- `code`: A Python code block returning the new key

#### Example

```yaml
--8<-- "docs-examples/reference/functions/keytransformer-processor.yaml:29:30"
```

**Full example for `mapKey`**:

- [Function Reference: keyTransformer](function-reference.md#keytransformer) - Shows mapKey used with keyTransformer function

### `flatMap`

Transforms each record into zero or more records, useful for splitting batch messages into individual records.
`transformKeyValueToKeyValueList` is another name for `flatMap`.

#### Parameters

| Parameter | Type   | Required | Description                                                  |
|-----------|--------|----------|--------------------------------------------------------------|
| `mapper`  | Object | Yes      | Specifies how to transform each record into multiple records |

The `mapper` must specify:

- `resultType`: Format `"[(keyType,valueType)]"` indicating list of tuples
- `code`: Python code returning a list of tuples `[(key, value), ...]`

#### Example

```yaml
--8<-- "docs-examples/reference/operations/flatmap-processor.yaml:11:21"
```

This example splits order batches containing multiple items into individual item records:

??? info "Producer - `flatMap` example (click to expand)"

    ```yaml
    {% include "../../ksml/src/test/resources/docs-examples/reference/operations/flatmap-producer.yaml" %}
    ```

??? info "Processor - `flatMap` example (click to expand)"

    ```yaml
    {% include "../../ksml/src/test/resources/docs-examples/reference/operations/flatmap-processor.yaml" %}
    ```

**What this example does:** 

- The producer generates order batches containing multiple items.
- The processor uses `flatMap` to split each order batch into individual item records - transforming 1 input record into 3 output records (one per item).
- Each output record has a unique key combining order ID and item ID, with calculated total prices per item.

### `flatMapValues`

Transforms the value of each record into zero or more values. Every new record keeps the key of the original record.
Because the key does not change, a later `groupByKey` or join needs no repartition topic, which `flatMap` can cause.
`transformKeyValueToValueList` is another name for `flatMapValues`.

#### Parameters

| Parameter | Type   | Required | Description                                            |
|-----------|--------|----------|--------------------------------------------------------|
| `mapper`  | Object | Yes      | Specifies how to transform each value into a list of values |

The `mapper` must specify:

- `resultType`: Format `"list(valueType)"`, for example `list(json)`
- `expression` or `code`: Python code returning a list of values

#### Example

```yaml
--8<-- "docs-examples/reference/operations/flatmapvalues-processor.yaml:11:14"
```

??? info "Producer - `flatMapValues` example (click to expand)"

    ```yaml
    {% include "../../ksml/src/test/resources/docs-examples/reference/operations/flatmapvalues-producer.yaml" %}
    ```

??? info "Processor - `flatMapValues` example (click to expand)"

    ```yaml
    {% include "../../ksml/src/test/resources/docs-examples/reference/operations/flatmapvalues-processor.yaml" %}
    ```

**What this example does:**

- The producer generates shopping carts with two products, keyed by customer.
- The processor uses `flatMapValues` to turn each cart into one record per product.
- Every product record keeps the customer as its key, so the records stay in the partition of the customer.

### `selectKey`

Changes the key of each record without modifying the value. This operation extracts a new key from the existing key and/or value, enabling data repartitioning and preparation for joins based on different key attributes.

#### Parameters

| Parameter | Type   | Required | Description                                    |
|-----------|--------|----------|------------------------------------------------|
| `mapper`  | Object | Yes      | Specifies how to derive the new key from the key/value |

The `mapper` can be defined using:

- `expression`: A simple expression returning the new key (can use both `key` and `value`)
- `code`: A Python code block returning the new key (can use both `key` and `value`)

#### Example

```yaml
--8<-- "docs-examples/reference/operations/selectkey-processor.yaml:16:19"
```

This example demonstrates changing the key from session_id to user_id for better data organization:

??? info "Producer - `selectKey` example (click to expand)"

    ```yaml
    {% include "../../ksml/src/test/resources/docs-examples/reference/operations/selectkey-producer.yaml" %}
    ```

??? info "Processor - `selectKey` example (click to expand)"

    ```yaml
    {% include "../../ksml/src/test/resources/docs-examples/reference/operations/selectkey-processor.yaml" %}
    ```

**What this example does:**

- The producer generates user events (login, purchase, view, logout, search) with different session IDs as keys
- The processor uses `selectKey` to change the key from `session_id` to `user_id`, enabling better data partitioning for user-centric analytics
- This rekeying allows subsequent operations to group and aggregate data by user rather than by session

### `transformKey`

Transforms the key using a custom transformer function.

#### Parameters

| Parameter | Type   | Required | Description                        |
|-----------|--------|----------|-----------------------------------|
| `mapper`  | String | Yes      | Name of the key transformer function |

#### Example

```yaml
--8<-- "docs-examples/intermediate-tutorial/joins/processor-stream-table-join.yaml:58:59"
```

**Full example for `transformKey`**:

- [Tutorial: Joins](../tutorials/intermediate/joins.md#use-case-order-enrichment)

### `transformValue`

Transforms the value using a custom transformer function.

#### Parameters

| Parameter | Type   | Required | Description                          |
|-----------|--------|----------|--------------------------------------|
| `mapper`  | String | Yes      | Name of the value transformer function |
| `store`   | Object | No       | Only on a table: the key-value store that keeps the transformed table. Ignored on a stream |

#### Example

```yaml
--8<-- "docs-examples/beginner-tutorial/filtering-transforming/processor-filtering-transforming-multiple-transform.yaml:71:72"
```

**Full example for `transformValue`**:

- [Tutorial: Filtering and Transforming](../tutorials/beginner/filtering-transforming.md#applying-multiple-transformations)

### `transformMetadata`

Changes the metadata of each record: its Kafka headers and its timestamp. The key and the value stay the same.

#### Parameters

| Parameter | Type   | Required | Description                                  |
|-----------|--------|----------|----------------------------------------------|
| `mapper`  | Object | Yes      | A [`metadataTransformer`](function-reference.md#metadatatransformer) function that returns the new metadata |

The function gets `key`, `value` and `metadata`. The `metadata` is a dict with `timestamp` and `headers`, a list of
dicts with a `key` and a `value`. The function returns the changed `metadata`.

#### Example

```yaml
--8<-- "docs-examples/reference/functions/metadatatransformer-processor.yaml:38:39"
```

**Full example for `transformMetadata`**:

- [Function Reference: metadataTransformer](function-reference.md#metadatatransformer) - Adds processing headers to API events

## Filtering Operations

Filtering operations selectively pass or remove records based on conditions, allowing you to control which data continues through your processing pipeline.

### `filter`

Keeps only records that satisfy a condition.

#### Parameters

| Parameter | Type   | Required | Description             |
|-----------|--------|----------|-------------------------|
| `if`      | Object | Yes      | Specifies the condition |
| `store`   | Object | No       | Only on a table: the key-value store that keeps the filtered table. Ignored on a stream |

The `if` can be defined using:

- `expression`: A simple boolean expression
- `code`: A Python code block returning a boolean

On a table, `filter` sends a tombstone for a record that does not match. A store before the step, or on the
step itself, gives fewer tombstones, see [Tables without a store](state-store-reference.md#tables-without-a-store).

#### Example

```yaml
--8<-- "docs-examples/beginner-tutorial/filtering-transforming/processor-filtering-transforming-custom-filter.yaml:31:32"
```

**Full example for `filter`**:

- [Tutorial: Filtering and Transforming](../tutorials/beginner/filtering-transforming.md#complex-filtering-techniques)

### `filterNot`

Excludes records that satisfy a condition (opposite of filter). Records are kept when the condition returns false.

#### Parameters

| Parameter | Type   | Required | Description             |
|-----------|--------|----------|-------------------------|
| `if`      | Object | Yes      | Specifies the condition |
| `store`   | Object | No       | Only on a table: the key-value store that keeps the filtered table. Ignored on a stream |

The `if` parameter must reference a predicate function that returns a boolean.

On a table, `filterNot` sends a tombstone for a record that matches the condition. A store before the step, or on
the step itself, gives fewer tombstones, see [Tables without a store](state-store-reference.md#tables-without-a-store).

#### Example

```yaml
--8<-- "docs-examples/reference/operations/filternot-processor.yaml:25:26"
```

This example filters out products with "inactive" status, keeping all other products:

??? info "Producer - `filterNot` example (click to expand)"

    ```yaml
    {% include "../../ksml/src/test/resources/docs-examples/reference/operations/filternot-producer.yaml" %}
    ```

??? info "Processor - `filterNot` example (click to expand)"

    ```yaml
    {% include "../../ksml/src/test/resources/docs-examples/reference/operations/filternot-processor.yaml" %}
    ```

**What this example does:**

- The producer generates products with different statuses: active, inactive, pending, discontinued
- The processor uses `filterNot` with a predicate function to exclude products with "inactive" status
- Products with other statuses (active, pending, discontinued) are kept and passed through to the output topic

## Format Conversion Operations

Format conversion operations change the serialization format of keys or values without altering the actual data content.

### `convertKey`

Converts the key to a different data format.

#### Parameters

| Parameter | Type   | Required | Description              |
|-----------|--------|----------|--------------------------|
| `into`    | String | Yes      | Target format for the key |

#### Example

```yaml
--8<-- "docs-examples/intermediate-tutorial/windowing/processor-tumbling-count-working.yaml:29:30"
```

**Full example for `convertKey`**:

- [Tutorial: Windowing](../tutorials/intermediate/windowing.md#tumbling-window-click-counting)

### `convertKeyValue`

Converts the key and the value to different data formats in one step.

#### Parameters

| Parameter | Type   | Required | Description                                                         |
|-----------|--------|----------|---------------------------------------------------------------------|
| `into`    | String | Yes      | Target formats for the key and the value, as a tuple `(keyType, valueType)` |

Like `convertKey`, `convertKeyValue` counts as a key change: a later `groupByKey` or join gets a repartition topic.
When only the value needs a new format, use `convertValue`.

#### Example

```yaml
--8<-- "docs-examples/reference/operations/convertkeyvalue-processor.yaml:11:12"
```

??? info "Producer - `convertKeyValue` example (click to expand)"

    ```yaml
    {% include "../../ksml/src/test/resources/docs-examples/reference/operations/convertkeyvalue-producer.yaml" %}
    ```

??? info "Processor - `convertKeyValue` example (click to expand)"

    ```yaml
    {% include "../../ksml/src/test/resources/docs-examples/reference/operations/convertkeyvalue-processor.yaml" %}
    ```

**What this example does:**

- The producer generates sensor readings with a JSON key (building and sensor) and a JSON value.
- The processor uses `convertKeyValue` to turn both into strings, for an application that reads plain text.

### `convertValue`

Converts the value to a different data format.

#### Parameters

| Parameter | Type   | Required | Description                |
|-----------|--------|----------|----------------------------|
| `into`    | String | Yes      | Target format for the value |

#### Example

```yaml
--8<-- "docs-examples/beginner-tutorial/different-data-formats/processor-converting.yaml:28:29"
```

**Full example for `convertValue`**:

- [Tutorial: Data Formats](../tutorials/beginner/data-formats.md#working-with-avro-data)

## Grouping & Partitioning Operations

Grouping and partitioning operations organize data by keys and control how records are distributed across partitions, preparing data for aggregation or improving processing parallelism.

### Repartition topics after a key change

A `groupByKey` or a join after a key change needs a repartition topic, so that all records with the same new key are in the same partition. With `topology.optimization: all`, the default of the KSML runner, Kafka Streams handles this as follows:

- All `groupByKey` and join steps after one key change share a single repartition topic, so each record is written once.
- The repartition topic comes directly after the key change. Steps between the key change and the `groupByKey` or join, such as `filter`, `peek` or a step with a store, run after the repartition topic, on records partitioned by the new key. The next point is an exception.
- When a `convertValue`, or a `transformValue` or `flatMapValues` without stores, is between the key change and the `groupByKey` or join, Kafka Streams does not move the repartition topic: it stays directly before the `groupByKey` or join, all steps before it stay before it, and it is not shared.
- A `transformValue` or `flatMapValues` with stores runs after the repartition topic. When it changes the value type, the application stops with a `ClassCastException` on the topic, as in Kafka Streams. Add a [`repartition`](#repartition) step before it.

Turning on `topology.optimization: all` for an existing application changes its topology in this way. Kafka Streams requires a stop and an application reset for that change ([Optimizing Kafka Streams topologies](https://docs.confluent.io/platform/current/streams/developer-guide/optimizing-streams.html)), because records can be left in the repartition topics that are no longer read, and the state of moved steps is in other partitions.

The key operations are `selectKey`, `transformKey`, `mapKey`, `map`, `flatMap` and their long names. With `topology.optimization: all`, a key operation whose function uses stores gets a pass-through step named `<step>-key` after it, so that Kafka Streams sees the key change. A `punctuate` step is not a key operation, see [`punctuate`](#punctuate).

### `groupBy`

Groups records by a new key derived from the record. On a stream, KSML first removes the schema id headers that the record got from the input record, see [Upgrading to 2.0.0](../migration-to-2.0.0.md#schema-id-headers-of-the-input-are-not-written).

#### Parameters

| Parameter | Type   | Required | Description                         |
|-----------|--------|----------|-------------------------------------|
| `mapper`  | Object | Yes      | Specifies how to select the new key |
| `store`   | Object | No       | Only the `name` of the store is used: it names the repartition topic. No store is created |

The `mapper` can be defined using:

- `expression`: A simple expression returning the grouping key
- `code`: A Python code block returning the grouping key

A `mapper` that returns `None` gives a `null` key, so the next `count`, `reduce` or `aggregate` skips the record, like
in Kafka Streams.

#### Example

```yaml
--8<-- "docs-examples/intermediate-tutorial/state-stores/processor-inline-store.yaml:48:57"
```

**Full example for `groupBy`**:

- [Tutorial: State Stores](../tutorials/intermediate/state-stores.md#2-inline-store-configuration)

### `groupByKey`

Groups records by their existing key for subsequent aggregation operations. KSML first removes the schema id headers that the record got from the input record, see [Upgrading to 2.0.0](../migration-to-2.0.0.md#schema-id-headers-of-the-input-are-not-written).

#### Parameters

| Parameter | Type   | Required | Description |
|-----------|--------|----------|-------------|
| `store`   | Object | No       | Only the `name` of the store is used: it names the repartition topic, when one is needed. No store is created |

This operation is typically followed by an aggregation operation.

A record with a `null` key is skipped by the next `count`, `reduce` or `aggregate`, like in Kafka Streams.

#### Example

```yaml
--8<-- "docs-examples/intermediate-tutorial/aggregations/processor-simple.yaml:22:22"
```

**Full example for `groupByKey`**:

- [Tutorial: Aggregations](../tutorials/intermediate/aggregations.md#count-example)

### `repartition`

Redistributes records across partitions, optionally using custom partitioning logic. This operation allows you to control data distribution for performance optimization or to meet specific processing requirements. KSML first removes the schema id headers that the record got from the input record, see [Upgrading to 2.0.0](../migration-to-2.0.0.md#schema-id-headers-of-the-input-are-not-written).

Records with a `null` key are dropped without a log line, as in Kafka Streams.

#### Parameters

| Parameter | Type   | Required | Description                       |
|-----------|--------|----------|-----------------------------------|
| `numberOfPartitions` | Integer | No | Number of partitions for redistribution |
| `partitioner` | String | No    | Function name for custom partitioning logic |

#### Example

> **Note:**
> 
> To test this repartition example, ensure your topics have sufficient partitions. The example requires **minimum 4 partitions** since it redistributes to 4 partitions (0-3). Update your docker-compose.yml:
> 
> ```bash
> kafka-topics.sh --create --if-not-exists --bootstrap-server broker:9093 --partitions 4 --replication-factor 1 --topic user_activities
> kafka-topics.sh --create --if-not-exists --bootstrap-server broker:9093 --partitions 4 --replication-factor 1 --topic repartitioned_activities
> ```

```yaml
--8<-- "docs-examples/reference/operations/repartition-example-processor.yaml:76:78"
```

??? info "Producer - `repartition` example (click to expand)"

    ```yaml
    {% include "../../ksml-integration-tests/src/test/resources/docs-examples/reference/operations/repartition-example-producer.yaml" %}
    ```

??? info "Processor - `repartition` example (click to expand)"

    ```yaml
    {% include "../../ksml-integration-tests/src/test/resources/docs-examples/reference/operations/repartition-example-processor.yaml" %}
    ```

The repartition operation demonstrates data redistribution by changing keys from regions to user IDs, then using custom partitioning logic to distribute activities based on user patterns. This ensures related user activities are processed together while optimizing partition utilization.

**What the example does:**

Demonstrates intelligent data redistribution for user-centric processing:

* Changes partitioning strategy from region-based to user-based keys
* Applies custom partitioning logic based on user ID patterns
* Routes even user numbers (002, 004, 006, ...) to partitions 0-1 (alternating: 002→1, 004→0, 006→1)
* Routes odd user numbers (001, 003, 005, ...) to partitions 2-3 (alternating: 001→2, 003→3, 005→2)
* Producer generates activities initially keyed by region for realistic repartitioning scenario

**Key Features:**

* Dynamic key transformation from region to user_id
* Custom partition calculation based on user patterns
* Guaranteed co-location of activities for the same user
* Processing metadata tracking for observability
* Explicit partition count handling (4 partitions total)
* Partitioner applied both in repartition operation and output topic for consistency
* Fallback to partition 0 for edge cases (missing user_id)

**Expected Results:**

When running this example, you'll see log messages like:

- `"Generated activity: activity_0001 for user user_001 in region south - type: purchase"` - Producer creating activities
- `"Changing key from region 'south' to user_id 'user_001'"` - Key transformation
- `"Repartitioned activity user_001: Repartitioned by user: user_001 -> user-based partitioning applied"` - Successful repartitioning

Partition assignments follow the custom logic:

- **Odd users**: user_001 → partition 2, user_003 → partition 3, user_005 → partition 2
- **Even users**: user_002 → partition 1, user_004 → partition 0, user_006 → partition 1
- Activities for the same user are guaranteed to go to the same partition (ensuring order)


## Stateful Aggregation Operations

Stateful aggregation operations maintain state between records to perform calculations like counting, summing, or building custom aggregates based on record keys.

### `aggregate`

Aggregates records by key using a custom aggregation function.

#### Parameters

| Parameter     | Type   | Required                     | Description                                                                                                                             |
|---------------|--------|------------------------------|-----------------------------------------------------------------------------------------------------------------------------------------|
| `initializer` | Object | Yes                          | Specifies the initial value for the aggregation                                                                                         |
| `aggregator`  | Object | Yes, except after `cogroup` or `groupBy` on a table | Specifies how to combine the current record with the aggregate. Not used after `cogroup`, because each `cogroup` has its own aggregator |
| `adder`       | Object | Only after `groupBy` on a table | Specifies how to add the new value of a record to the aggregate                                                                      |
| `subtractor`  | Object | Only after `groupBy` on a table | Specifies how to remove the old value of a record from the aggregate                                                                 |
| `store`       | Object | No                           | The state store that keeps the aggregation result. Without it, Kafka Streams builds the store, named after the operation                |
| `merger`      | Object | Only after `windowBySession` | Specifies how to combine two session results when sessions merge                                                                        |

The `initializer`, `aggregator`, `adder`, `subtractor` and `merger` can be defined using:

- `expression`: A simple expression
- `code`: A Python code block

After `groupBy` on a stream, a record with a `null` key or a `null` value (a tombstone) is skipped, like in Kafka
Streams: the `aggregator` is not called for it. An `aggregator` that returns `None` deletes the key from the store. See
[Tombstones and `None`](function-reference.md#tombstones-and-none).

After `groupBy` on a table, a record can change or be deleted, so the aggregate needs an `adder` and a `subtractor`
instead of an `aggregator`. When a record changes, the `subtractor` removes its old value from the old group, and the
`adder` adds its new value to the new group. When a record is deleted, only the `subtractor` is called. Both get the
key, the value (with the value type that the `groupBy` mapper returns) and the aggregate. A `subtractor` that returns
`None` deletes the key from the store and sends a tombstone. The next `adder` for that key starts again from the
`initializer`. See [Aggregating a table](../tutorials/intermediate/aggregations.md#aggregating-a-table).

#### Example

```yaml
--8<-- "docs-examples/intermediate-tutorial/aggregations/processor-sales-analytics.yaml:87:95"
```

**Full example for `aggregate`**:

- [Tutorial: Aggregations](../tutorials/intermediate/aggregations.md#complex-example-regional-sales-analytics)

### `cogroup`

Combines one or more grouped streams into one aggregation per key. Each stream has its own aggregator, and all aggregators update the same aggregate. A chain of `cogroup` steps ends with `aggregate`, optionally after `windowByTime` or `windowBySession`. That `aggregate` takes the `initializer` and the `store`, plus a `merger` after `windowBySession`. It does not take an `aggregator`.

#### Parameters

| Parameter    | Type   | Required                      | Description                                                                       |
|--------------|--------|-------------------------------|-----------------------------------------------------------------------------------|
| `aggregator` | Object | Yes                           | Specifies how to combine a record of this stream with the aggregate               |
| `stream`     | String | Only on a cogrouped stream    | The `as` name of a grouped stream from an earlier pipeline, to add to the cogroup |

Unlike `merge` and `join`, `stream` is not a name from `streams:`. It is the `as` name of a grouped stream.

A `cogroup` on a grouped stream must not have `stream`. A `cogroup` on a cogrouped stream (after another `cogroup`, or `from` a saved cogroup) must have `stream`.

The streams in a cogroup:

- must have the same key type, and may have different value types
- can each be added only once, with one aggregator
- must be co-partitioned: their topics need the same number of partitions and the same partitioning. Kafka Streams does not always check this. If the partition counts differ, one key can get two separate totals, without any error
- except the first one, must be saved with `as` in a pipeline that is defined before the pipeline that uses them, in the same definition file
- can be added to a saved cogroup by only one later pipeline. Other later pipelines then cannot use that cogroup. Earlier pipelines can, but without the added stream
- that need a repartition (for example after `groupBy`) can be used by another operation only with `topology.optimization: all` (the KSML runner default). Or use a separate `groupBy` for each use

#### Example

```yaml
--8<-- "docs-examples/intermediate-tutorial/aggregations/processor-cogroup.yaml:58:78"
```

**Full example for `cogroup`**:

- [Tutorial: Aggregations](../tutorials/intermediate/aggregations.md#advanced-cogroup-operation)

### `count`

Counts the number of records for each key.

#### Parameters

| Parameter | Type   | Required | Description |
|-----------|--------|----------|-------------|
| `store`   | Object | No       | The store that keeps the counts: a key-value store, or a window or session store after `windowByTime` or `windowBySession`. Without it, Kafka Streams builds the store, named after the operation |

A record with a `null` key or a `null` value (a tombstone) is not counted, like in Kafka Streams.

#### Example

```yaml
--8<-- "docs-examples/intermediate-tutorial/aggregations/processor-count.yaml:17:17"
```

**Full example for `count`**:

- [Tutorial: Aggregations](../tutorials/intermediate/aggregations.md#count-example)

### `reduce`

Combines records with the same key using a reducer function.

#### Parameters

| Parameter    | Type   | Required                        | Description                                           |
|--------------|--------|---------------------------------|-------------------------------------------------------|
| `reducer`    | Object | Yes, except after `groupBy` on a table | Specifies how to combine two values            |
| `adder`      | Object | Only after `groupBy` on a table | Specifies how to add the new value of a record to the result |
| `subtractor` | Object | Only after `groupBy` on a table | Specifies how to remove the old value of a record from the result |
| `store`      | Object | No                              | The store that keeps the result: a key-value store, or a window or session store after `windowByTime` or `windowBySession`. Without it, Kafka Streams builds the store, named after the operation |

The `reducer`, `adder` and `subtractor` can be defined using:

- `expression`: A simple expression
- `code`: A Python code block

After `groupBy` on a table, `reduce` uses an `adder` and a `subtractor` instead of a `reducer`, in the same way as
[`aggregate`](#aggregate). Both get the current result as `value1`. The `adder` gets the new value as `value2`, and the `subtractor` gets the old value.

After `groupBy` on a stream, a record with a `null` key or a `null` value (a tombstone) is skipped, like in Kafka
Streams: the `reducer` is not called for it. A `reducer` that returns `None` deletes the key from the store. See
[Tombstones and `None`](function-reference.md#tombstones-and-none).

#### Example

```yaml
--8<-- "docs-examples/intermediate-tutorial/aggregations/processor-reduce.yaml:62:63"
```

**Full example for `reduce`**:

- [Tutorial: Aggregations](../tutorials/intermediate/aggregations.md#simple-reduce-binary-format)

### `suppress`

Holds back the updates of a table and sends only the latest update per key later. It works on tables, for example
the result of `count`, `aggregate` or `reduce`. Without `suppress`, the result of a key can be sent many times. With `caching: false` on the store, every record
sends an update.

#### Parameters

| Parameter            | Type     | Required                  | Description                                                                 |
|----------------------|----------|---------------------------|-----------------------------------------------------------------------------|
| `until`              | String   | Yes                       | `windowCloses` or `timeLimit`                                               |
| `duration`           | Duration | Only with `timeLimit`     | How long after the first held-back update of a key its latest update is sent |
| `maxRecords`         | String   | No                        | The maximum number of records in the buffer                                 |
| `maxBytes`           | String   | No                        | The maximum number of bytes in the buffer                                   |
| `bufferFullStrategy` | String   | No                        | What to do when the buffer is full: `emitEarlyWhenFull` or `shutdownWhenFull` |

With `until: windowCloses`, the table must be windowed. The result of a window is sent once, when the window and its
`grace` period are over. A window closes when a later record moves the stream time past it, so without new records
the result is not sent.

With `until: timeLimit`, the latest update of a key is sent when `duration` has passed since the first update that
`suppress` held back for that key. A newer update replaces the held-back value, but does not restart the time. So a
key that changes all the time still sends its latest value once per `duration`. Only stream time counts, as with
`windowCloses`: when no new records arrive, the held-back updates are not sent.

Without `maxRecords` and `maxBytes`, the buffer has no limit. Some combinations of the buffer settings work
differently from what their names say:

- With `windowCloses`, a full buffer always stops the application, because an early result would not be final.
  `emitEarlyWhenFull` is ignored.
- With `timeLimit`, a full buffer always sends its oldest records early. `shutdownWhenFull` has no effect yet.
- `emitEarlyWhenFull` needs `maxRecords` or `maxBytes`.

#### Example

```yaml
--8<-- "docs-examples/reference/operations/suppress-processor.yaml:12:20"
```

??? info "Producer - `suppress` example (click to expand)"

    ```yaml
    {% include "../../ksml/src/test/resources/docs-examples/reference/operations/suppress-producer.yaml" %}
    ```

??? info "Processor - `suppress` example (click to expand)"

    ```yaml
    {% include "../../ksml/src/test/resources/docs-examples/reference/operations/suppress-processor.yaml" %}
    ```

**What this example does:**

- The producer generates page clicks, keyed by user.
- The processor counts the clicks per user in windows of one minute, with a grace period of 10 seconds.
- `suppress` holds back the counts until a window closes, so each user gets one final count per window instead of several updates.

## Join Operations

Join operations combine data from multiple streams or tables based on matching keys, enabling you to correlate related events from different data sources.

The stream or table to join with can be defined under `streams` or `tables`, or be the result of an earlier pipeline in the same definition file, saved with `as`. A `globalTable` must always be defined under `globalTables`, because Kafka Streams can not make a GlobalKTable from a pipeline result. See [Joining with the Result of Another Pipeline](../tutorials/intermediate/joins.md#joining-with-the-result-of-another-pipeline).

### Tombstones in joins

A tombstone is a record with a `null` value: a delete. Joins handle tombstones and `None` like Kafka Streams:

| Join                       | Tombstone, empty value or `None`           | Result                                                                                   |
|----------------------------|--------------------------------------------|------------------------------------------------------------------------------------------|
| Two streams                | Tombstone on either stream                 | The record is skipped, also in `leftJoin` and `outerJoin`                                |
| Stream with a table        | Tombstone on the stream                    | The record is skipped                                                                    |
| Stream with a table        | Tombstone on the table                     | Later stream records find no row: `join` skips them, `leftJoin` gets `None` for `value2` |
| Stream with a table        | Empty value on the table (`json` or union) | The row stays, with the value `None`: `join` and `leftJoin` get `None` for `value2`      |
| Stream with a global table | Tombstone on the stream                    | The record is skipped                                                                    |
| Stream with a global table | The `mapper` returns `None`                | Nothing to look up: `join` skips the record, `leftJoin` gets `None` for `value2`         |
| Two tables (`join`)        | Tombstone on one side                      | The joined row is deleted                                                                |
| Two tables (`leftJoin`)    | Tombstone on the left                      | The joined row is deleted                                                                |
| Two tables (`leftJoin`)    | Tombstone on the right                     | `value2` is `None`                                                                       |
| Two tables (`outerJoin`)   | Tombstone on one side                      | The deleted side is `None`. The row is deleted when both sides are gone                  |
| Foreign-key join           | Tombstone on the input table               | The joined row is deleted. The `foreignKeyExtractor` gets the old value                  |
| Foreign-key join           | Tombstone on the joined table              | `join` deletes the joined rows, `leftJoin` gets `None` for `value2`                      |
| Foreign-key join           | The `foreignKeyExtractor` returns `None`   | `join` leaves the row out, `leftJoin` joins it with `None`                               |

A `valueJoiner` that returns `None` gives a tombstone. See [Tombstones and `None`](function-reference.md#tombstones-and-none).

### `join`

Performs an inner join with a stream, table or global table. When the input is a stream and the join is with a stream or table, KSML first removes the schema id headers that the records got from their input records, see [Upgrading to 2.0.0](../migration-to-2.0.0.md#schema-id-headers-of-the-input-are-not-written).

#### Parameters

| Parameter        | Type     | Required | Description                                                           |
|------------------|----------|----------|-----------------------------------------------------------------------|
| `stream`         | String   | No*      | The stream to join with, defined or saved with `as`                   |
| `table`          | String   | No*      | The table to join with, defined or saved with `as`                    |
| `globalTable`    | String   | No*      | The global table to join with, defined under `globalTables`           |
| `mapper`         | Object   | No       | Maps a record to the global table key. Required with `globalTable`    |
| `valueJoiner`    | Object   | Yes      | Function that defines how to combine values from both sides          |
| `timeDifference` | Duration | Only with `stream` | The maximum time between two records that are joined (for stream-stream joins) |
| `grace`          | Duration | No       | How long late records are still joined (for stream-stream joins). For a stream-table join, see below. Ignored when the input is a table |
| `thisStore`      | Object   | No       | Window store for the records of this stream (for stream-stream joins). Without it, Kafka Streams builds the store, named after the operation |
| `otherStore`     | Object   | No       | Window store for the records of the other stream (for stream-stream joins). Without it, Kafka Streams builds the store, named after `thisStore` when that is declared, or else after the operation |
| `foreignKeyExtractor` | Object | No  | Gets the key of `table` from a record (value, optionally key) of the input. Only when the input is a table |
| `partitioner`    | String   | No       | Only with `foreignKeyExtractor`, ignored in other joins: partitions by the key of the input table. Gets no value |
| `otherPartitioner` | String | No       | Only with `foreignKeyExtractor`, ignored in other joins: partitions by the key of the join table. Gets no value |
| `store`          | Object   | No       | Key-value store that keeps the result table. Only when the input is a table and `table` is given (table-table joins) |

*Use exactly one of `stream`, `table` or `globalTable`.

In a stream-table join, `grace` needs a `table` with a versioned store, otherwise KSML does not start. Each stream
record then waits for the `grace` time before it is joined, so results come only after newer records arrive.

#### Example

```yaml
--8<-- "docs-examples/intermediate-tutorial/joins/processor-stream-stream-join-working.yaml:48:64"
```

**Full example for `join`**:

- [Tutorial: Joins](../tutorials/intermediate/joins.md#use-case-user-behavior-analysis)

### `leftJoin`

Performs a left join with a stream, table or global table. When the input is a stream and the join is with a stream or table, KSML first removes the schema id headers that the records got from their input records, see [Upgrading to 2.0.0](../migration-to-2.0.0.md#schema-id-headers-of-the-input-are-not-written).

#### Parameters

| Parameter        | Type     | Required | Description                                                           |
|------------------|----------|----------|-----------------------------------------------------------------------|
| `stream`         | String   | No*      | The stream to join with, defined or saved with `as`                   |
| `table`          | String   | No*      | The table to join with, defined or saved with `as`                    |
| `globalTable`    | String   | No*      | The global table to join with, defined under `globalTables`           |
| `mapper`         | Object   | No       | Maps a record to the global table key. Required with `globalTable`    |
| `valueJoiner`    | Object   | Yes      | Function that defines how to combine values from both sides          |
| `timeDifference` | Duration | Only with `stream` | The maximum time between two records that are joined (for stream-stream joins) |
| `grace`          | Duration | No       | How long late records are still joined (for stream-stream joins). For a stream-table join, see below. Ignored when the input is a table |
| `thisStore`      | Object   | No       | Window store for the records of this stream (for stream-stream joins). Without it, Kafka Streams builds the store, named after the operation |
| `otherStore`     | Object   | No       | Window store for the records of the other stream (for stream-stream joins). Without it, Kafka Streams builds the store, named after `thisStore` when that is declared, or else after the operation |
| `foreignKeyExtractor` | Object | No  | Gets the key of `table` from a record (value, optionally key) of the input. Only when the input is a table |
| `partitioner`    | String   | No       | Only with `foreignKeyExtractor`, ignored in other joins: partitions by the key of the input table. Gets no value |
| `otherPartitioner` | String | No       | Only with `foreignKeyExtractor`, ignored in other joins: partitions by the key of the join table. Gets no value, and can get `None` as key, for example when a record of the input table is deleted |
| `store`          | Object   | No       | Key-value store that keeps the result table. Only when the input is a table and `table` is given (table-table joins) |

*Use exactly one of `stream`, `table` or `globalTable`.

In a stream-table join, `grace` needs a `table` with a versioned store, otherwise KSML does not start. Each stream
record then waits for the `grace` time before it is joined, so results come only after newer records arrive.

#### Example

```yaml
--8<-- "docs-examples/intermediate-tutorial/joins/processor-stream-table-left-join.yaml:59:61"
```

**Full example for `leftJoin`**:

- [Tutorial: Joins](../tutorials/intermediate/joins.md#use-case-activity-enrichment-with-location)

### `merge`

Merges multiple streams with identical key and value types into a single unified stream. The merge operation combines streams without any joining logic - it simply forwards all records from all input streams to the output stream in the order they arrive.

#### Parameters

| Parameter | Type   | Required | Description                                          |
|-----------|--------|----------|------------------------------------------------------|
| `stream`  | String | Yes      | The stream to merge with, defined or saved with `as` |

#### Example

```yaml
--8<-- "docs-examples/reference/operations/merge-example-processor.yaml:24:25"
```

??? info "Producer - `merge` example (click to expand)"

    ```yaml
    {% include "../../ksml/src/test/resources/docs-examples/reference/operations/merge-example-producer.yaml" %}
    ```

??? info "Processor - `merge` example (click to expand)"

    ```yaml
    {% include "../../ksml/src/test/resources/docs-examples/reference/operations/merge-example-processor.yaml" %}
    ```

**What This Example Does:**

The example demonstrates merging two independent streams (`stream_a` and `stream_b`) into a single processing pipeline. Both producers generate messages with a color key and JSON values containing an id, color, and source field. The merge operation combines both streams so that messages from either stream flow through the same downstream processing.

**How the Merge Operation Works:**

- **Stream Union**: The merge operation creates a simple union of multiple streams - all records from all input streams are forwarded to the output
- **No Transformation**: Records pass through unchanged, maintaining their original keys and values
- **Interleaved Processing**: Messages from different streams are processed as they arrive, interleaved based on timing
- **Shared Pipeline**: After merging, both streams share the same downstream operations (in this example, the peek operation logs all messages)

**Important Notes:**

- All streams being merged must have identical key and value types
- Records maintain their original timestamps and ordering per stream
- No complex joining logic - this is a simple stream union operation
- Can merge any number of streams by chaining multiple merge operations

**Expected Results:**

When running this example, you'll see interleaved log messages like:

- `"Generated message from stream A: stream_a_1 - color: green"` - Producer A creating messages every 3 seconds
- `"Generated message from stream B: stream_b_2 - color: blue"` - Producer B creating messages every 2 seconds  
- `"Merged message: stream_a_1 from stream_a - color: green"` - Merged pipeline processing stream A messages
- `"Merged message: stream_b_2 from stream_b - color: blue"` - Same pipeline processing stream B messages

Both streams flow through the unified pipeline after merging, demonstrating how merge combines multiple data sources for shared processing.

### `outerJoin`

Performs an outer join with a stream or table. When the input is a stream, KSML first removes the schema id headers that the records got from their input records, see [Upgrading to 2.0.0](../migration-to-2.0.0.md#schema-id-headers-of-the-input-are-not-written).

#### Parameters

| Parameter        | Type     | Required | Description                                                           |
|------------------|----------|----------|-----------------------------------------------------------------------|
| `stream`         | String   | No*      | The stream to join with, defined or saved with `as`                   |
| `table`          | String   | No*      | The table to join with, defined or saved with `as`                    |
| `valueJoiner`    | Object   | Yes      | Function that defines how to combine values from both sides          |
| `timeDifference` | Duration | Only with `stream` | The maximum time between two records that are joined (for stream-stream joins) |
| `grace`          | Duration | No       | Grace period for late-arriving data (for stream-stream joins)        |
| `thisStore`      | Object   | No       | Window store for the records of this stream (for stream-stream joins). Without it, Kafka Streams builds the store, named after the operation |
| `otherStore`     | Object   | No       | Window store for the records of the other stream (for stream-stream joins). Without it, Kafka Streams builds the store, named after `thisStore` when that is declared, or else after the operation |
| `store`          | Object   | No       | Key-value store that keeps the result table. Only when the input is a table and `table` is given (table-table joins) |

*Use exactly one of `stream` or `table`.

#### Example

```yaml
--8<-- "docs-examples/intermediate-tutorial/joins/processor-stream-stream-outer-join.yaml:74:90"
```

**Full example for `outerJoin`**:

- [Tutorial: Joins](../tutorials/intermediate/joins.md#stream-stream-outer-join)

## Stream and Table Conversion Operations

These operations turn a table into a stream, or a stream into a table. A stream holds every record as a separate
event. A table holds the latest value per key.

### `toStream`

Turns a table into a stream. Every update that the table sends becomes a record in the stream, and a deleted key
becomes a tombstone. With caching, the default for the stores of operations, the table does not send every update. Use it to send the result of an aggregation to a topic, or to use stream operations on it.

#### Parameters

| Parameter | Type   | Required | Description                                              |
|-----------|--------|----------|----------------------------------------------------------|
| `mapper`  | Object | No       | A [`keyTransformer`](function-reference.md#keytransformer) function that computes a new key for every record |

A `mapper` changes the key, so a later `groupByKey` or join gets a repartition topic.

On a windowed table, a `mapper` does not work yet. Use `toStream` without a `mapper`, followed by `mapKey` or
`convertKey`.

#### Example

```yaml
--8<-- "docs-examples/reference/operations/suppress-processor.yaml:20:22"
```

This example turns the windowed counts of the [`suppress`](#suppress) example into a stream, and converts the window
key to JSON, so that it can be written to a topic.

**Full examples for `toStream`**:

- [`suppress`](#suppress) - Final counts per window, sent to a topic
- [Tutorial: Windowing](../tutorials/intermediate/windowing.md#tumbling-window-click-counting)

### `toTable`

Turns a stream into a table that keeps the latest value per key. A tombstone deletes the key from the table. Use it
when the records of a stream are updates, for example price changes, and other steps need the current value.

#### Parameters

| Parameter | Type   | Required | Description                                 |
|-----------|--------|----------|---------------------------------------------|
| `store`   | Object | No       | The key-value store that keeps the table |

Without a `store`, KSML makes one only when the next step reads the table, for example a join, `groupBy` or
`suppress`. When another later step reads it, also in another pipeline through `as:`, add a `store`. Otherwise the
definition does not start. See [Store Names](state-store-reference.md#store-names).

#### Example

```yaml
--8<-- "docs-examples/reference/operations/totable-processor.yaml:23:27"
```

??? info "Producer - `toTable` example (click to expand)"

    ```yaml
    {% include "../../ksml/src/test/resources/docs-examples/reference/operations/totable-producer.yaml" %}
    ```

??? info "Processor - `toTable` example (click to expand)"

    ```yaml
    {% include "../../ksml/src/test/resources/docs-examples/reference/operations/totable-processor.yaml" %}
    ```

**What this example does:**

- The producer generates price updates and order lines, both keyed by product.
- The first pipeline uses `toTable` to keep the latest price of every product, and saves the table with `as:`.
- The second pipeline joins every order line with that table, so each order line gets the current price.

## Windowing Operations

Windowing operations group records into time-based windows, enabling temporal aggregations and time-bounded processing.

### `windowByTime`

Groups records into time windows. The `windowType` decides which other parameters the operation takes.

#### Parameters

| Parameter        | Type     | Required                | Description                                                     |
|------------------|----------|-------------------------|-----------------------------------------------------------------|
| `windowType`     | String   | Yes                     | The type of window: `tumbling`, `hopping` or `sliding`          |
| `duration`       | Duration | Only with `tumbling` and `hopping` | The size of each window                             |
| `advanceBy`      | Duration | Only with `hopping`     | How far each window starts after the previous one. Not more than `duration` |
| `timeDifference` | Duration | Only with `sliding`     | The maximum time between two records in the same window        |
| `grace`          | Duration | No                      | How long after the end of a window late records are still added. Default: 0, so a window accepts late records only until it ends |

- A `tumbling` window takes `duration`. The windows follow each other without overlap, so every record is in exactly one window.
- A `hopping` window takes `duration` and `advanceBy`. `advanceBy` can not be more than `duration`. When it is smaller, the windows overlap and a record can be in more than one window.
- A `sliding` window takes `timeDifference`. The windows follow the records: two records are in the same window when they are at most `timeDifference` apart.

A duration is a number of milliseconds, or a number with a unit, such as `30s`, `5m` or `1h`.

#### Example

Tumbling window:

```yaml
--8<-- "docs-examples/intermediate-tutorial/windowing/processor-tumbling-count-working.yaml:17:20"
```

Hopping window:

```yaml
--8<-- "docs-examples/intermediate-tutorial/windowing/processor-hopping-average-working.yaml:57:61"
```

Sliding window:

```yaml
--8<-- "docs-examples/reference/operations/windowbytime-sliding-processor.yaml:13:16"
```

??? info "Producer - sliding `windowByTime` example (click to expand)"

    ```yaml
    {% include "../../ksml/src/test/resources/docs-examples/reference/operations/windowbytime-sliding-producer.yaml" %}
    ```

??? info "Processor - sliding `windowByTime` example (click to expand)"

    ```yaml
    {% include "../../ksml/src/test/resources/docs-examples/reference/operations/windowbytime-sliding-processor.yaml" %}
    ```

**What the sliding example does:**

- The producer generates failed logins, keyed by user.
- The processor counts the failed logins of a user that are at most 30 seconds apart.
- A high count means many failures in a short time, which can be a sign of a password guessing attack.

**Full examples for `windowByTime`**:

- [Tutorial: Windowing](../tutorials/intermediate/windowing.md#tumbling-window-click-counting) - Tumbling window
- [Tutorial: Windowing](../tutorials/intermediate/windowing.md#hopping-window-moving-averages) - Hopping window

### `windowBySession`

Groups records into session windows, where events with timestamps within `inactivityGap` durations are seen as belonging
to the same session.

#### Parameters

| Parameter       | Type     | Required | Description                                                                                  |
|-----------------|----------|----------|----------------------------------------------------------------------------------------------|
| `inactivityGap` | Duration | Yes      | The maximum duration between events before they are seen as belonging to a different session |
| `grace`         | Duration | No       | Extra time to accept late records, after `inactivityGap` has passed since the end of the session. Default: 0 |

#### Example

```yaml
--8<-- "docs-examples/intermediate-tutorial/windowing/processor-session-activity.yaml:17:19"
```

**Full example for `windowBySession`**:

- [Tutorial: Windowing](../tutorials/intermediate/windowing.md#session-window-user-activity-analysis)

## Output Operations

Output operations represent the end of a processing pipeline, sending records to topics or performing terminal actions like logging.

### `to`

Sends records to a specific Kafka topic. Before the write, KSML removes the schema id headers that the record got from the input record, see [Upgrading to 2.0.0](../migration-to-2.0.0.md#schema-id-headers-of-the-input-are-not-written).

#### Parameters

| Parameter | Type   | Required | Description                       |
|-----------|--------|----------|-----------------------------------|
| `topic`   | String | Yes      | The name of the target topic      |
| `keyType` | String | No       | The data type of the key          |
| `valueType` | String | No     | The data type of the value        |
| `partitioner` | String | No    | Function name for custom partitioning logic |

#### Example

```yaml
--8<-- "docs-examples/beginner-tutorial/filtering-transforming/processor-filtering-transforming-multiple-transform.yaml:77:77"
```

#### Example with Custom Partitioner

```yaml
--8<-- "docs-examples/reference/functions/streampartitioner-example-processor.yaml:85:89"
```

**Full example for `to`**:

- [Tutorial: Filtering and Transforming](../tutorials/beginner/filtering-transforming.md#complex-filtering-techniques)

**Full example for `to` with partitioner**:

- [streamPartitioner Function Reference](function-reference.md#streampartitioner)

### `toTopicNameExtractor`

Sends records to topics determined dynamically based on the record content. This operation enables content-based routing, allowing you to distribute messages to different topics based on their attributes, priorities, or business logic. Before the write, KSML removes the schema id headers that the record got from the input record, see [Upgrading to 2.0.0](../migration-to-2.0.0.md#schema-id-headers-of-the-input-are-not-written).

#### Parameters

| Parameter              | Type   | Required | Description                                           |
|------------------------|--------|----------|-------------------------------------------------------|
| `topicNameExtractor`   | String | Yes      | Name of the function that determines the topic name   |
| `partitioner`          | String | No       | Function name for custom partitioning logic          |

#### Example

```yaml
--8<-- "docs-examples/reference/operations/topicnameextractor-processor.yaml:42:43"
```

This example demonstrates routing system events to different topics based on severity level:

??? info "Producer - `toTopicNameExtractor` example (click to expand)"

    ```yaml
    {% include "../../ksml/src/test/resources/docs-examples/reference/operations/topicnameextractor-producer.yaml" %}
    ```

??? info "Processor - `toTopicNameExtractor` example (click to expand)"

    ```yaml
    {% include "../../ksml/src/test/resources/docs-examples/reference/operations/topicnameextractor-processor.yaml" %}
    ```

**What this example does:**

- The producer generates system events with different severity levels (INFO, WARNING, ERROR, CRITICAL) from various system components
- The processor uses `toTopicNameExtractor` with a custom function to route events to different topics based on severity
- Critical events are logged and sent to `critical_alerts` topic, while other severities go to their respective log topics
- This pattern enables priority-based processing and separate handling of critical system issues

### `forEach`

Processes each record with a side effect, typically used for logging or external actions. This is a terminal operation that does not forward records.

#### Parameters

| Parameter | Type   | Required | Description                                    |
|-----------|--------|----------|------------------------------------------------|
| `forEach` | Object | Yes      | Specifies the action to perform on each record |

The `forEach` can be defined using:

- `code`: A Python code block performing the side effect

#### Example

```yaml
--8<-- "docs-examples/use-cases/event-driven-applications/inventory-event-processors.yaml:273:277"
```

The same Python code can also run as a step inside a pipeline, in a [`peek`](#peek), which passes the records on.

**Full example for `forEach`**:

- [Use case: Event-Driven Applications](../use-cases/event-driven-applications.md#creating-the-ksml-definition) - The `inventory_monitor` pipeline ends with `forEach`

### `print`

Prints each record to stdout or to a file, for debugging purposes. This operation can use a custom mapper function to format the output, providing colored indicators and structured logging.

#### Parameters

| Parameter  | Type   | Required | Description                                                       |
|------------|--------|----------|-------------------------------------------------------------------|
| `mapper`   | Object | No       | A [keyValuePrinter](function-reference.md#keyvalueprinter) function, inline or by name, that formats each record |
| `label`    | String | No       | A label that is printed before each record                        |
| `filename` | String | No       | The file to write the records to. Without it, they go to stdout   |
| `name`     | String | No       | The name of the step                                              |

#### Example

```yaml
--8<-- "docs-examples/reference/operations/print-processor.yaml:20:22"
```

This example demonstrates printing debug messages with color-coded log levels and custom formatting:

??? info "Producer - `print` example (click to expand)"

    ```yaml
    {% include "../../ksml/src/test/resources/docs-examples/reference/operations/print-producer.yaml" %}
    ```

??? info "Processor - `print` example (click to expand)"

    ```yaml
    {% include "../../ksml/src/test/resources/docs-examples/reference/operations/print-processor.yaml" %}
    ```

**What this example does:**

- The producer generates different types of debug messages (INFO, WARNING, ERROR, DEBUG) from various system components
- The processor uses `print` with a custom `keyValuePrinter` function to format each message with color indicators ("red" for ERROR, "yellow" for WARNING, "green" for INFO, "blue" for DEBUG)
- The formatted output includes component name, message text, request ID, and thread information for comprehensive debugging

## Control Flow Operations

Control flow operations manage the flow of data through your processing pipeline, allowing for branching logic and record observation.

### `branch`

Splits a stream into multiple substreams based on conditions.

`branch` is a list. Each item is a pipeline without `from`, with an optional condition. A record goes to the first
branch whose condition matches, and KSML checks the branches from top to bottom. A branch can have at most one sink.

#### Parameters

Each item of the list has these parameters:

| Parameter              | Type   | Required | Description                                                                 |
|------------------------|--------|----------|-----------------------------------------------------------------------------|
| `if`                   | Object | No       | A [predicate](function-reference.md#predicate) function. Without it, the branch takes all records that matched no branch before it |
| `via`                  | Array  | No       | The steps of the branch                                                     |
| `to`                   | Object | No       | Sink, see [`to`](#to)                                                       |
| `toTopicNameExtractor` | Object | No       | Sink, see [`toTopicNameExtractor`](#totopicnameextractor)                   |
| `forEach`              | Object | No       | Sink, see [`forEach`](#foreach)                                             |
| `print`                | Object | No       | Sink, see [`print`](#print)                                                 |
| `branch`               | Array  | No       | Sink, splits the branch again                                               |
| `as`                   | String | No       | Sink, saves the result for a later pipeline                                 |
| `name`                 | String | No       | The name of the branch                                                      |

#### Example

```yaml
--8<-- "docs-examples/intermediate-tutorial/branching/processor-order-processing.yaml:90:"
```

**Full example for `branch`**:

- [Tutorial: Branching](../tutorials/intermediate/branching.md#example-2-multi-condition-data-processing-pipeline)

### `peek`

Performs a side effect on each record without changing it.

#### Parameters

| Parameter | Type   | Required | Description                                    |
|-----------|--------|----------|------------------------------------------------|
| `forEach` | Object | Yes      | Specifies the action to perform on each record |

The `forEach` can be defined using:

- `expression`: A simple expression (rarely used for peek)
- `code`: A Python code block performing the side effect

#### Example

```yaml
--8<-- "docs-examples/intermediate-tutorial/branching/processor-order-processing.yaml:96:100"
```

**Full example for `peek`**:

- [Tutorial: Branching](../tutorials/intermediate/branching.md#example-2-multi-condition-data-processing-pipeline)

### `punctuate`

Runs a [punctuator](function-reference.md#punctuator) function on a schedule, like a Kafka Streams `Punctuator`.
Records that reach the operation pass through unchanged, with the same key, value, timestamp and headers. The
punctuator can send new records down the pipeline with `context.forward`.

#### Parameters

| Parameter         | Type     | Required | Description                                                                                         |
|-------------------|----------|----------|-----------------------------------------------------------------------------------------------------|
| `interval`        | Duration | Yes      | The time between two punctuations, at least 1 millisecond, for example `30s` or `1m`               |
| `punctuationType` | String   | Yes      | `wallClockTime` or `streamTime`, see below                                                          |
| `punctuator`      | Object   | Yes      | A [punctuator](function-reference.md#punctuator) function, inline or by name                        |

`punctuate` needs a stream as input. After a table, use `toStream` first; it can not follow a grouped or windowed
stream.

#### Punctuation types

- `wallClockTime`: the punctuator runs when `interval` has passed in system time, also when no records arrive.
  Calls are at least `interval` apart: Kafka Streams checks the schedule between polls, so a call can be late when
  the application is busy, and calls that were missed are not made up.
- `streamTime`: the punctuator runs when the stream time of the task, the highest record timestamp it has seen, has
  advanced by at least `interval` since the previous call. The first call is made with the first record. Without
  input records, stream time does not advance and the punctuator is not called.

Kafka Streams schedules the punctuator once for each stream task. With an input topic of 3 partitions, it runs in
each of the 3 tasks, each with that task's stores.

Kafka Streams does not know which keys a punctuator forwards. When it forwards records with another key and a
`groupByKey` or join follows, add a [`repartition`](#repartition) step after `punctuate`.

#### Forwarding records

`context.forward(key, value)` sends a record to the next operation, or, when `punctuate` is the last operation, to
the end of the pipeline, such as `to`. Later operations process it like a record from the input.

`context.forward(key, value, to="name")` sends the record directly to the operation with that `name`, skipping the
operations in between. An operation can be a target when it:

- comes after the `punctuate` operation in the same `via` list,
- has a `name`,
- takes a stream as input, and
- does not come after an operation that repartitions (see below).

Operations in other pipelines, inside a `branch`, and the pipeline's `to` can not be a target. A name that is not a
target raises an error that lists the valid names. The key and value must fit the input types of the target.

!!! warning "A forwarded record can not skip a repartition"

    These operations send records through a repartition topic, so that each key goes to the right task:
    `repartition`, `groupBy`, `groupByKey`, `toTable`, and `join`, `leftJoin` or `outerJoin` with a stream or table.
    Operations after them can not be a target of `to`, also when the key and value have the right types. A record
    that skipped the repartition would be processed by the wrong task, and stateful operations would use the wrong
    store.

    The repartitioning operation itself can be a target. To reach an operation after it, forward to the
    repartitioning operation, or to an operation before it, and let the record flow on from there.

Records from the input still pass every operation once.

#### Things to keep in mind

- Because the punctuator can forward any key, Kafka Streams treats the output of `punctuate` as possibly re-keyed,
  as after `map`. A later `groupByKey` or `join` therefore repartitions.
- The extra nodes don't change the names of stores and internal topics after `punctuate`. KSML names them after the
  pipeline, or after the `name` of the step. See [Store Names](state-store-reference.md#store-names).
- The punctuator runs on the stream thread. No records are processed while it runs, and a long run can exceed
  `max.poll.interval.ms`. Keep punctuators short, and iterate over stores with the store iterators instead of
  loading everything at once.
- An error in the punctuator follows `errorHandling.process`, like an error in any other function. With
  `stopOnFail` (the default), KSML stops. With `continueOnFail`, an error in the punctuator code skips the rest of
  that run, and the next run happens as planned. A forwarded record that fails in a later operation is skipped, and
  the punctuator goes on. The error is logged with the operation name and the punctuation timestamp. Records forwarded
  before the error stay forwarded.

#### Example

```yaml
--8<-- "docs-examples/reference/operations/punctuate-processor.yaml:39:57"
```

??? info "Producer - `punctuate` example (click to expand)"

    ```yaml
    {% include "../../ksml/src/test/resources/docs-examples/reference/operations/punctuate-producer.yaml" %}
    ```

??? info "Processor - `punctuate` example (click to expand)"

    ```yaml
    {% include "../../ksml/src/test/resources/docs-examples/reference/operations/punctuate-processor.yaml" %}
    ```

**What this example does:**

- The producer generates orders with an amount, keyed by customer
- The processor adds each amount to the total of the customer in the `totals` store, and does not pass the orders on
- Every minute, the [punctuator](function-reference.md#punctuator) `emit_totals` sends each total to `order_totals`
  and clears the store, also when no new orders arrive

## Combining Operations

Operations can be combined in various ways to create complex processing pipelines.

### Sequential Operations

Operations are executed in sequence, with each operation processing the output of the previous operation.

```yaml
pipelines:
  my_pipeline:
    from: input_stream
    via:
      - type: filter
        if:
          expression: value.get("amount") > 0
      - type: transformValue
        mapper: enrich_transaction
      - type: peek
        forEach:
          code: |
            log.info("Processed transaction: {}", value)
    to: output_stream
```

The functions `enrich_transaction`, `process_type_a` and `process_type_b` in these examples are defined under
`functions`, see the [Function Reference](function-reference.md).

### Branching and Merging

You can create complex topologies by branching streams and merging them back together.

```yaml
pipelines:
  branch_pipeline:
    from: input_stream
    branch:
      - if:
          expression: value.get("type") == "A"
        as: type_a_stream
      - if:
          expression: value.get("type") == "B"
        as: type_b_stream

  process_a_pipeline:
    from: type_a_stream
    via:
      - type: mapValues
        mapper: process_type_a
    to: merged_stream

  process_b_pipeline:
    from: type_b_stream
    via:
      - type: mapValues
        mapper: process_type_b
    to: merged_stream
```

## Best Practices

- **Chain operations thoughtfully**: Consider the performance implications of chaining multiple operations.
- **Use stateless operations when possible**: Stateless operations are generally more efficient than stateful ones.
- **Be careful with window sizes**: Large windows can consume significant memory.
- **Handle errors gracefully**: Handle errors in your Python code, so that one bad record does not stop the pipeline. See [Error Handling](../tutorials/intermediate/error-handling.md).
- **Monitor performance**: Keep an eye on throughput and latency, especially for stateful operations.

## How KSML Operations Relate to Kafka Streams

KSML operations are YAML-based wrappers around Kafka Streams topology operations. Understanding this relationship helps you leverage Kafka Streams documentation and concepts:

### Direct Mappings

#### Stateless Transformation Operations

The Kafka Streams method depends on whether the function of the step uses state stores.

| KSML Operation | Without stores | With stores | Purpose |
|---|---|---|---|
| filter | `KStream.processValues()` / `KTable.filter()` | `KStream.processValues()` / `KTable.filter()` | Filter records based on conditions |
| filterNot | `KStream.processValues()` / `KTable.filterNot()` | `KStream.processValues()` / `KTable.filterNot()` | Filter out matching records |
| flatMap | `KStream.flatMap()` | `KStream.process()` | Transform one record to multiple records |
| flatMapValues | `KStream.flatMapValues()` | `KStream.processValues()` | Transform one value to multiple values |
| map | `KStream.map()` | `KStream.process()` | Transform both key and value |
| mapKey | `KStream.selectKey()` | `KStream.process()` | Transform only the key |
| mapValues | `KStream.mapValues()` / `KTable.transformValues()` | `KStream.processValues()` / `KTable.transformValues()` | Transform only the value |
| selectKey | `KStream.selectKey()` | `KStream.process()` | Select new key from record content |
| transformKey | `KStream.selectKey()` | `KStream.process()` | Transform key using custom function |
| transformMetadata | `KStream.processValues()` | `KStream.processValues()` | Change headers or timestamp |
| transformValue | `KStream.mapValues()` / `KTable.transformValues()` | `KStream.processValues()` / `KTable.transformValues()` | Transform value using custom function |

With `topology.optimization: all`, a key operation with stores also gets a pass-through `KStream.selectKey()` step named `<step>-key`, so that Kafka Streams sees the key change. See [Repartition topics after a key change](#repartition-topics-after-a-key-change).

#### Format Conversion Operations
| KSML Operation | Kafka Streams Method | Purpose |
|---|---|---|
| convertKey | `KStream.selectKey()` | Convert key data format |
| convertKeyValue | `KStream.map()` | Convert key and value data format |
| convertValue | `KStream.mapValues()` | Convert value data format |

#### Grouping & Partitioning Operations
| KSML Operation | Kafka Streams Method | Purpose |
|---|---|---|
| groupBy | `KStream.groupBy()` / `KTable.groupBy()` | Group by new key |
| groupByKey | `KStream.groupByKey()` | Group by existing key |
| repartition | `KStream.repartition()` | Redistribute across partitions |

#### Stateful Aggregation Operations
| KSML Operation | Kafka Streams Method | Purpose |
|---|---|---|
| aggregate | `KGroupedStream.aggregate()` / `KGroupedTable.aggregate()` / `CogroupedKStream.aggregate()` | Custom aggregation logic |
| cogroup | `KGroupedStream.cogroup()` / `CogroupedKStream.cogroup()` | Combine grouped streams into one aggregation |
| count | `KGroupedStream.count()` / `KGroupedTable.count()` | Count records per key |
| reduce | `KGroupedStream.reduce()` / `KGroupedTable.reduce()` | Reduce to single value per key |
| suppress | `KTable.suppress()` | Hold back table updates |

#### Stream and Table Conversion Operations
| KSML Operation | Kafka Streams Method | Purpose |
|---|---|---|
| toStream | `KTable.toStream()` | Turn a table into a stream |
| toTable | `KStream.toTable()` | Turn a stream into a table |

#### Join Operations
| KSML Operation | Kafka Streams Method | Purpose |
|---|---|---|
| join | `KStream.join()` / `KTable.join()` | Inner join streams/tables |
| leftJoin | `KStream.leftJoin()` / `KTable.leftJoin()` | Left outer join streams/tables |
| merge | `KStream.merge()` | Merge multiple streams into one |
| outerJoin | `KStream.outerJoin()` / `KTable.outerJoin()` | Full outer join streams/tables |

#### Windowing Operations
| KSML Operation | Kafka Streams Method | Purpose |
|---|---|---|
| windowBySession | `KGroupedStream.windowedBy(SessionWindows)` | Session-based windowing |
| windowByTime | `KGroupedStream.windowedBy(TimeWindows)` / `KGroupedStream.windowedBy(SlidingWindows)` | Time-based windowing |

#### Output Operations
| KSML Operation | Kafka Streams Method | Purpose |
|---|---|---|
| forEach | `KStream.processValues()` | Side effects without output |
| print | `KStream.print()` | Print to stdout/file |
| to | `KStream.to()` | Send to Kafka topic |
| toTopicNameExtractor | `KStream.to(TopicNameExtractor)` | Dynamic topic routing |

#### Control Flow Operations
| KSML Operation | Kafka Streams Method | Purpose |
|---|---|---|
| branch | `KStream.split()` | Split into multiple branches |
| peek | `KStream.processValues()` | Observe records without changes |
| punctuate | `KStream.process()` with `ProcessorContext.schedule()` | Run a function on a schedule |

### Key Implementation Details

- Most KSML operations use `KStream.process()` or `KStream.processValues()` with custom processor suppliers rather than direct DSL methods. This enables seamless integration with KSML's Python function execution system.
- Operations automatically adapt to work with KStream, KTable, and windowed streams, mapping to the appropriate Kafka Streams method based on context.
- Stateful operations support configurable state stores through KSML's unified state management system.
- Each operation integrates with Python functions through specialized user function wrappers (`UserPredicate`, `UserKeyTransformer`, etc.).
