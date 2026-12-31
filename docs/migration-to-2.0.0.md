# Upgrading to KSML 2.0.0

KSML 2.0.0 is a major release. It upgrades the core libraries that KSML is built on: Jackson (2 to 3), Apicurio Registry (2 to 3), Protobuf (4.x), Wire (7.x) and the Confluent serdes (8.x). It also upgrades Kafka Streams and the Kafka clients from 4.3 to 4.4.0. And it upgrades GraalVM from 25.0.2 to 25.6.5.1, which moves your Python code from Python 3.12 to 3.13.

Most of these upgrades are internal, but a few of them change how you configure KSML. Please read this page before you upgrade a running deployment.

This guide is written as "what changed" followed by "what you need to do".

## Quick checklist

Before you upgrade, check each item below:

* Update every Apicurio registry URL to the `/apis/registry/v3` endpoint.
* Rename the Apicurio basic-auth keys from `apicurio.auth.*` to `apicurio.registry.auth.*`.
* Replace any `apicurio.registry.auto-register.if-exists: RETURN` with a valid v3 value such as `FIND_OR_CREATE_VERSION`.
* Remove `apicurio.registry.as-confluent`, and replace `Legacy4ByteIdHandler` with `Default4ByteIdHandler` if you set `apicurio.registry.id-handler` yourself.
* Remove `apicurio.registry.headers.enabled: true`, an `apicurio.registry.id-handler` other than `Default4ByteIdHandler` and an `apicurio.registry.use-id` other than `contentId` from the Apicurio notations. Let 1.x read the input records first that have the schema id in a Kafka header, a global id, an 8-byte id, or an `apicurio.key.*Id` or `apicurio.value.*Id` header (KSML 1.x copies these headers), because 2.0 can not read them. See [Apicurio schema ids are read from the record value](#apicurio-schema-ids-are-read-from-the-record-value).
* If a consumer of an output topic, a `toTopicNameExtractor` function or the `partitioner` of a `to`, `toTopicNameExtractor` or `repartition` step reads a schema id header such as `__value_schema_id` or `apicurio.value.globalId` of the input record, change it: KSML no longer writes these headers. See [Schema id headers of the input are not written](#schema-id-headers-of-the-input-are-not-written).
* If a stream reads `apicurio_protobuf` with a local `.proto` schema, check that its producers write the 4-byte content id in the record (not in a Kafka header) and the message name, and that each record has the message of the stream. See [Protobuf records are read with the local schema](#protobuf-records-are-read-with-the-local-schema).
* If a pipeline writes Protobuf, check that each value has the type of its field (KSML no longer turns `"5"` into a number), that the data has no fields that the message does not have (or set `extraFields: drop`), and that no pipeline writes one Protobuf message to a topic of another. See [Protobuf records are written with stricter checks](#protobuf-records-are-written-with-stricter-checks).
* If Python code reads or writes a Protobuf `oneof` by its name, use the names of its members instead. See [A oneof shows under the names of its members](#a-oneof-shows-under-the-names-of-its-members).
* If Python code adds `2**64` to a negative Protobuf `uint64` or `fixed64` value, remove that. See [A uint64 value is a positive Python int](#a-uint64-value-is-a-positive-python-int).
* If an application keeps Protobuf data in state stores or internal topics, reset it or give it a new application id, and delete its local state, before the first start on 2.0.0. 2.0.0 can not read this 1.x state, and with a Protobuf key it loses the old state without an error. See [Protobuf internal topics and stores do not use the registry](#protobuf-internal-topics-and-stores-do-not-use-the-registry).
* If KSML writes Protobuf to a topic whose schemas another app registers (auto-register off, no `find-latest: true` and no `artifact.version`), check that the subject of each output topic has a version with the same fields as the `.proto` file of KSML. See [Protobuf topics that KSML does not own get the id of the matching version](#protobuf-topics-that-ksml-does-not-own-get-the-id-of-the-matching-version).
* If Python code loops over all keys of a Protobuf dict or compares whole dicts, skip the keys that start with `@`. If a producer may change the type of a field, choose between `writerSchemaCheck: fail` and `warn`. See [Protobuf records written with another schema are checked](#protobuf-records-written-with-another-schema-are-checked).
* If a stream has a Protobuf type, check that the name after `protobuf:` is the name of a message, best its full name such as `protobuf:shop.Order`, and not the name of a file. See [A Protobuf type names a message, not a file](#a-protobuf-type-names-a-message-not-a-file).
* If a pipeline joins streams or tables with Protobuf keys, check that it still starts. Some joins of keys from a source topic with keys that KSML wrote now stop at startup. See [Joins of Protobuf keys of two writers stop at startup](#joins-of-protobuf-keys-of-two-writers-stop-at-startup).
* With the KSML Helm chart, remove your own volume on `/tmp`. The chart now mounts one. See [The Helm chart mounts an in-memory `/tmp`](#the-helm-chart-mounts-an-in-memory-tmp).
* Fix any typo'd keys in your runner config, because unknown keys now fail at startup again.
* Fix any unknown or misspelled fields in your KSML definitions, because they now fail at startup too.
* If you read an Avro `decimal` field in Python, change the code to expect a string instead of bytes.
* Remove Python code that deletes, reads or sets the `@type` or `@schema` keys of a dict. See [Python dicts no longer have `@type` and `@schema`](#python-dicts-no-longer-have-type-and-schema).
* If Python code reads a `bytes` value as a list of ints, or changes it in place, change it to work with Python `bytes`. See [`bytes` values are Python `bytes`](#bytes-values-are-python-bytes).
* If a Python function returns a dict or a list that holds an object of a Python class, a `set` or a `datetime`, convert that value first. See [Values inside a returned dict or list](#values-inside-a-returned-dict-or-list).
* If a `streamPartitioner`, `valueJoiner` or `foreignKeyExtractor` function uses a global variable called `headers`, `mappedKey` or `key`, rename it.
* If a `foreignKeyExtractor` declares its own parameter called `key`, rename it. KSML now fills it with the record key.
* If Python code calls a `streamPartitioner` function by position, pass `headers` before `numPartitions`, or call it by name.
* Rename any `as` name that is also a name under `streams`, `tables` or `globalTables`.
* Add `toTable` before any `join` or `leftJoin` with `foreignKeyExtractor` that has a stream as input.
* Do not keep a store iterator in a global variable for a later function call.
* If Python code uses the `stores` variable, read each store by its own name, or pass it to helper functions as an argument.
* If Python code reads `get(key)["value"]` or `["timestamp"]` on a store with `timestamped: true`, or on the store of a `count`, `aggregate`, `reduce` or non-versioned table, use `getWithTimestamp(key)` instead. The same applies to the results of `delete` and `putIfAbsent`, and to `fetch(key, time)` on the store of a windowed aggregation (use `fetchWithTimestamp`).
* Check every store you declare under `stores` or in an operation: it is now persistent, timestamped and has a changelog topic unless it sets `persistent`, `timestamped` or `logging` to `false`. Make sure the application can create the changelog topics (or create them yourself) and that `ksml.storageDirectory` is on a volume that has room for RocksDB. On the first start, KSML stops if a persistent store with local state leaves out `logging`, or if the persistent `thisStore` of a `leftJoin` or `outerJoin` between two streams doesn't set `logging: true`, until you set it. See [Declared stores use the Kafka Streams defaults](#declared-stores-use-the-kafka-streams-defaults).
* Stop all KSML 1.x instances of an application before you start 2.0.0, and don't do a rolling upgrade. A 1.x instance does not create the new changelog topics, so a 2.0.0 instance in the same group can't start its tasks. Before you start 2.0.0, wait until the consumer group of the application has no members (`kafka-consumer-groups.sh --describe --group <application.id> --members`). This takes up to `session.timeout.ms` (45 seconds by default), because Kafka Streams doesn't leave the group when it stops. If the application sets `group.instance.id` (static membership, which the KSML Helm chart does), an instance that comes back sooner gets its 1.x assignment again and is stuck. With the KSML Helm chart, scale the StatefulSet to 0 replicas, wait until the group is empty, and then run `helm upgrade`. KSML checks this on the first start: it waits for the group to become empty, for at most `session.timeout.ms` + 5 seconds, and stops when the group still has members. See [KSML checks the upgrade on the first start](#ksml-checks-the-upgrade-on-the-first-start).
* If a store sets `versioned: true` without `persistent: true`, check the Python code that uses it, or set `persistent: false`.
* Find the stores without a name and the foreign-key joins and `suppress` steps in your definitions, and give them their 1.x names, or they start empty: KSML 2.0.0 names them after the pipeline. This includes the stores of steps with a `name:` but without `store`. On the first start, KSML stops when it finds 1.x state of a store that the definition no longer uses, in the local `storageDirectory` or in a changelog topic, also with an empty `storageDirectory`, for example on a new pod. To start without that state on purpose, set `ksml.allowUnusedKsml1State: true`. On every start, KSML warns about the internal topics of the application that no step uses, such as the 1.x repartition topics. On the first start, it also stops when such a repartition or subscription topic still has records that 1.x did not read. See [Stores and internal topics without a name get new names](#stores-and-internal-topics-without-a-name-get-new-names).
* If topics are created by hand or need ACLs in your cluster, create the new internal topics, or allow the application to create them, before the upgrade: the changelog topics of `toTable` steps and foreign-key joins without `store` whose next step reads their table, and the renamed changelog, repartition and subscription topics. See [Other effects of the new names](#other-effects-of-the-new-names). An application with Protobuf state also needs the topic `<application.id>-ksml-descriptors`. See [KSML checks a changed .proto of Protobuf state at startup](#ksml-checks-a-changed-proto-of-protobuf-state-at-startup). Every application also needs the topic `<application.id>-ksml-state`, with 1 partition and `cleanup.policy=compact` (not `compact,delete`), and the rights Create, Read and Write on it. DescribeConfigs on it is advised: without it KSML can't check the policy, and warns. See [The state topic](#the-state-topic).
* If a step writes its internal topics with a schema registry notation and the application can't register schemas (auto-register is off), register the subjects of the new and renamed internal topics before the upgrade: the subject follows the topic name. See [Other effects of the new names](#other-effects-of-the-new-names).
* Add `store: {type: keyValue}` to a `toTable` or foreign-key join whose table a later step reads, other than the next step, for example a join in another pipeline through `as:`, or KSML stops. See [Stores and internal topics without a name get new names](#stores-and-internal-topics-without-a-name-get-new-names).
* Give a `name:` to the stateful steps of a pipeline that has more than one of the same type, such as two `count` steps, and to the stateful steps in a branch, or KSML stops. See [More than one step of the same type without a name](#more-than-one-step-of-the-same-type-without-a-name).
* Check that no two steps have the same `name:` when one of them has a store, also across pipelines. In 1.x the second step got the suffix `_001`, and now KSML stops. See [Two steps with the same name](#two-steps-with-the-same-name).
* If you rely on every update of an `aggregate`, `count`, `reduce` or table being emitted, set `caching: false` on its store.
* If Python code calls `put` or `remove` on a session store, check that each session key is a dict with `key`, `start` and `end`, with `int` times. A session key that is not valid now raises an error instead of being ignored.
* If you set `errorHandling.produce.handler: continueOnFail`, check that you can lose records: KSML now skips a record that it can not serialize, where 1.x stopped. See [Records that KSML can not write](reference/configuration-reference.md#records-that-ksml-can-not-write).
* If you set `errorHandling.process.handler: continueOnFail`, check that you can lose records: KSML now skips a record when a function or an operation in a pipeline fails, where 1.x stopped. See [Errors in functions and operations](reference/configuration-reference.md#errors-in-functions-and-operations).
* If you set `processing.exception.handler` in the `kafka` section, move it to `errorHandling.process`: KSML now sets this Kafka Streams setting itself, and logs a warning that it ignores yours. For example, `LogAndContinueProcessingExceptionHandler` becomes `handler: continueOnFail`.
* Check `reduce` and `aggregate` functions that handle `None`, and functions that return `None`: tombstones are now handled like in Kafka Streams.
* Check consumers of topics that get empty `json` or union keys or values, and `valueJoiner`s that read such a table: an empty key or value is no longer a `null` key or a tombstone.
* Add a `store` to a table (`store: {type: keyValue}`) when any of these holds: you read it through `ksml-query`; or a `filter`, `mapValues` or `toStream` on it feeds Python code that must not get `None` for non-matching records. A table without a `store` is no longer materialized. See [Source tables are only materialized when they have a store](#source-tables-are-only-materialized-when-they-have-a-store).
* If you set `topology.optimization: none`, add a `store` to each table that a join or `groupBy` uses. Without one, KSML does not start. See [Source tables are only materialized when they have a store](#source-tables-are-only-materialized-when-they-have-a-store).
* If an application has a `groupBy`, `groupByKey`, any join, a `repartition`, or a `toTable` after a key change, stop the producers and wait until it has no consumer lag before you stop it, see step 4 of [Keep the state of unnamed stores](#keep-the-state-of-unnamed-stores). Records left in a repartition topic would be lost, or run through moved steps again. KSML checks this lag on the first start, and stops when 1.x left records in a repartition topic that no step reads anymore, or whose steps moved. See [Repartition topics after a key change are shared](#repartition-topics-after-a-key-change-are-shared) and the three sections after it.
* If a pipeline has a step with a store between a key change and a `groupByKey` or join, choose how to handle that store's 1.x state before you upgrade. On the first start, KSML checks the changelog topic and the local files of the stores whose step moved, and stops when they have 1.x state. If the step is a `transformValue` or `flatMapValues` that changes the value type, also add a `repartition` step before it, or the application stops on the first record with a `ClassCastException`. See [Steps with a store after a key change move behind the repartition topic](#steps-with-a-store-after-a-key-change-move-behind-the-repartition-topic) and [Value steps with a store that change the value type need a `repartition` step](#value-steps-with-a-store-that-change-the-value-type-need-a-repartition-step).
* Run your KSML test runner tests again. The test runner now builds with `topology.optimization: all`, the default of the runner, so a test can now fail where it passed in 1.x, for example after a key change. See [Testing your pipeline](getting-started/testing-your-pipeline.md#how-it-works).
* Check your Python code and `modulePath` modules for modules that Python 3.13 removed, such as `cgi`, `telnetlib`, `imghdr` and `pipes`.
* If you set `allowNativeAccess: true`, check that only one definition file imports C extension modules such as `ctypes`, and that this file does not have both pipelines and producers.
* If you build your own code on top of the KSML libraries, update the Jackson package names.
* If you use `KeyValueIteratorProxy` or `WindowStoreIteratorProxy`, use `StoreIteratorProxy` instead, and create store proxies with `ProxyUtil.wrapStateStore`.
* If you extend `OperationProcessor` or `FixedKeyOperationProcessor`, implement `processRecord` instead of `process`.
* If you create a `TimestampedKeyValueStoreProxy` or `TimestampedWindowStoreProxy` yourself, pass a `LongSupplier` that gives the timestamp of the record that is being processed.
* If you use `NativeDataObjectMapperWithSchema` or `new PythonDataObjectMapper(true)`, use `PythonDataObjectMapper` with the constructor without a `boolean`.
* If you create a `TopologyBuildContext` yourself, or call `StoreUtil.getStoreBuilder`, `StoreUtil.materialize` or `StoreUtil.validatedWindowStore`, pass `headersStoreFormat`: `true` when `dsl.store.format` is `HEADERS`, and the same value for the whole topology. A `TopologyBuildContext` also needs `mergesRepartitionTopics`: `true` when `topology.optimization` includes `merge.repartition.topics`, as `all` does. If you call `streamJoinedOf` in a subclass, it is now in `DualStoreOperation`: pass the `TopologyBuildContext` first, and last the join type: `StreamJoinType.INNER` for a `join`, `LEFT` for a `leftJoin`, `OUTER` for an `outerJoin`.
* If you call `StateStoreDefinition.caching()`, handle `null`: it means the definition does not set `caching`.
* If you call `TimestampedWindowStoreProxy.put(key, ValueAndTimestamp, windowStart)`, call `put(key, value, windowStart, timestamp)` instead. A `ValueAndTimestamp` still compiles as the value, but is then stored inside another `ValueAndTimestamp`.

## KSML checks the upgrade on the first start

Some records and state of KSML 1.x would be lost, or end up in the wrong partitions, after the upgrade. So on the first
start, before Kafka Streams starts, KSML checks for them:

* **KSML 1.x still runs.** The consumer group of the application must have no members. KSML checks the group every 2
  seconds, for at most `session.timeout.ms` + 5 seconds (50 seconds by default), so a stopped 1.x instance with
  static membership can leave the group first. It keeps the last 5 seconds of the shared time of the startup checks
  for the checks after it, so after a long wait those checks can run out of time; KSML then stops, and the next start
  goes on. When the group still has members, KSML stops: stop all 1.x
  instances and wait until the group is empty. With the KSML Helm chart, scale the StatefulSet to 0 replicas, wait
  until the group is empty, then run `helm upgrade`. A plain `helm upgrade` replaces the pods one by one, so the first
  2.0.0 pod stops on this check and the rollout hangs; nothing is lost.
* **Stores whose step moved.** A step can now run on the other side of a repartition topic than in 1.x, see
  [Steps with a store after a key change move behind the repartition topic](#steps-with-a-store-after-a-key-change-move-behind-the-repartition-topic).
  The 1.x state of its store is then in the wrong partitions. KSML stops when the changelog topic of such a store has
  a record with a value, or when the store has local files. Delete the changelog topic to start the store empty, or
  reset the application.
* **Records that 1.x did not read.** KSML stops when a repartition or subscription topic that no step reads anymore,
  or a repartition topic whose steps moved, has records after the committed offset of the group. Start 1.x again,
  stop the producers, wait until the lag is 0, stop 1.x, then start 2.0.0. If you renamed a step or pipeline in 2.x,
  the records of a topic that no step reads are lost anyway: delete the topic. When the group has no committed offsets
  at all, because Kafka removes them after 7 days without members, KSML can't measure the lag, and stops when such a
  topic has records: start 1.x once so that it commits again, or reset the application. With exactly-once, transaction
  markers don't count; a transaction of 1.x that is still open stops the start until `transaction.timeout.ms` has
  passed.

KSML shows all problems in one message, and changes nothing before every check passed. When 1.x still runs, it
doesn't read the changelog and repartition topics, because their content still changes: it names the topics to drain
before you stop 1.x instead.

When a step merges another stream (`merge`, or a `punctuate`) between the key change and the `groupByKey` or join,
KSML can't tell whether the steps there moved. It warns, and names the steps, stores and topics to check yourself.

All startup checks together end at most 90 seconds after the JVM started, so that Kubernetes doesn't restart a pod
that is still checking (the `startupProbe` of the Helm chart). When the start before the checks is slow, the checks
still get at least 30 seconds. When KSML can't read a topic to the end in that time, or the read makes no progress for
10 seconds, it stops and names the topic. For a very large topic, raise `ksml.startupChecksTimeoutSeconds` and the
startup probe together (with the Helm chart: `ksmlRunnerConfig.startupChecksTimeoutSeconds` and
`startupProbe.failureThreshold`). Keep the setting about 35 seconds below the time of the probe.

### The state topic

KSML keeps a marker of the upgrade in the topic `<application.id>-ksml-state`, which it creates on the first start of
every application that passes the checks, also one without stores: 1 partition, `cleanup.policy=compact`, and the
replication factor of the internal topics of Kafka Streams. A start that stops on the checks doesn't create it. When the
checks pass, KSML creates the topic if it is missing and writes the record `migration/2.0-repartition` to it. Later
starts find it and skip the checks of 1.x state in Kafka, so a rolling `helm upgrade` of 2.0.0 works as usual. KSML
still checks the local files of a moved store until `<storageDirectory>/<application.id>/.ksml-store-format` exists.
After the marker, KSML no longer checks the lag of the topics that no step reads. When a later 2.x version stops
reading a repartition topic, for example because you removed a `groupBy` or renamed a step, the records left in it are
lost: scale to 0 replicas and wait until its lag is 0 before the upgrade, or check its lag before you delete it.

* The application needs the rights Create, Read and Write on the topic (a prefix ACL on `<application.id>-` covers
  it, as for the other internal topics), and Read on the group `<application.id>`. DescribeConfigs on the topic is
  advised: without it KSML can't check the policy, and warns.
* If you create the topic yourself, use `cleanup.policy=compact`, not `compact,delete`: KSML stops on any other
  policy, because the marker must never expire.
* Don't delete the topic, and don't let the application reset tool delete it. When the topic is lost after a 2.0.0
  run, and the group has committed offsets on a topic that only 2.0.0 names, KSML writes the marker again. Otherwise it
  takes 2.0.0 state for 1.x state, and stops.

### Write the marker by hand

Write the marker by hand only in these cases:

* The application already ran on 2.0.0, did not run 1.x since, and only lost its state topic, and KSML stops on its
  checks. This is not 1.x state: don't delete anything.
* KSML can't read a changelog or repartition topic to the end, and you are sure that 1.x left no state or records in
  it.

When the state topic is missing, create it first, with 1 partition and `cleanup.policy=compact`. Then write the record,
with the full name of the topic in the cluster (with an Axual topic pattern, the name that the message of KSML gives):

```bash
kafka-topics.sh --bootstrap-server <servers> --command-config client.properties --create \
  --topic <application.id>-ksml-state --partitions 1 --config cleanup.policy=compact
kafka-console-producer.sh --bootstrap-server <servers> --producer.config client.properties \
  --topic <application.id>-ksml-state \
  --producer-property acks=all --property parse.key=true --property key.separator='|'
migration/2.0-repartition|{"version": 1, "ksml": "2.0.0", "time": "2026-12-18T10:00:00Z"}
```

`client.properties` has the security settings of your cluster, such as `security.protocol` and the SASL or TLS
settings, and the user needs the rights Create and Write on the topic.

The marker doesn't cover the topics that no step reads: delete those if you don't need their records.

### Skip the checks

Instead of writing the marker by hand, you can set `ksml.skipMigrationChecks: true` in the runner config (with the Helm
chart: `ksmlRunnerConfig.skipMigrationChecks`) for one start. KSML then skips the checks that 1.x stopped, of the stores
whose step moved and of the records that 1.x did not read, writes the marker to `<application.id>-ksml-state` (it
creates the topic when it is missing), and starts. Later starts find the marker, so remove the setting after that start.
The other startup checks, such as the check of 1.x state that no step uses (`allowUnusedKsml1State`) and the Protobuf
checks, still run.

Use it only when you are sure that 1.x stopped and left no state or records that 2.0.0 would lose, for example after
you drained the lag and deleted the changelog topics of the moved stores by hand. KSML doesn't check this, so wrong use
loses or double-counts data without an error.

### No rollback to 1.x

Don't go back to 1.x after a 2.0.0 instance processed records, also when it failed before `RUNNING`. KSML 1.x can't
read the state that 2.0.0 wrote, and doesn't check for it. To go back and upgrade again later, reset the application
and delete its local state.

## Apicurio Registry 3

KSML 2.0.0 upgrades to the Apicurio Registry 3 client. Point `apicurio.registry.url` at the `/apis/registry/v3` endpoint of an Apicurio 3.x server. The client can still fall back to the v2 API when the URL contains `/apis/registry/v2`, or when you set `apicurio.registry.url.version` to `2`, but KSML 2.0.0 is only tested against Apicurio 3.x and we do not support that path. If you cannot upgrade your registry yet, stay on KSML 1.x.

### Registry URL must use the v3 endpoint

Use the v3 endpoint. The v2 endpoint is not tested or supported by KSML 2.0.0.

Update the `apicurio.registry.url` in your schema registry config:

```yaml
# Before (KSML 1.x)
apicurio.registry.url: http://schema-registry:8081

# After (KSML 2.0.0)
apicurio.registry.url: http://schema-registry:8081/apis/registry/v3
```

If you use the Confluent-compatible endpoint of Apicurio, that path stays `/apis/ccompat/v7`.

### Basic-auth config keys were renamed

Apicurio v3 renamed the basic-auth keys. KSML no longer maps these keys itself, it passes them straight to Apicurio.

Update the keys:

```yaml
# Before (KSML 1.x)
apicurio.auth.username: my-user
apicurio.auth.password: my-secret

# After (KSML 2.0.0)
apicurio.registry.auth.username: my-user
apicurio.registry.auth.password: my-secret
```

To protect you from a silent failure, KSML now stops at startup with a clear error if it still finds the old `apicurio.auth.username` or `apicurio.auth.password` keys. This is on purpose: if the old keys were simply ignored, KSML would connect without a login and you would only find out later with a `401` error.

### The `auto-register.if-exists` values changed

Apicurio v3 changed the accepted values for `apicurio.registry.auto-register.if-exists`. The old `RETURN` value is gone. The valid values are now `FAIL`, `CREATE_VERSION` and `FIND_OR_CREATE_VERSION`. Apicurio validates this value at startup even when auto-register is off, so a stale value fails the serde immediately.

```yaml
# Before (KSML 1.x)
apicurio.registry.auto-register.if-exists: RETURN

# After (KSML 2.0.0)
apicurio.registry.auto-register.if-exists: FIND_OR_CREATE_VERSION
```

### The id-handler settings changed

Apicurio v3 dropped the `apicurio.registry.as-confluent` key, and removed the `Legacy4ByteIdHandler` class. The payload id format is now set by `apicurio.registry.id-handler` and `apicurio.registry.use-id` alone.

KSML sets both for you, so most users have nothing to do. But KSML never overwrites a value you set yourself, so a leftover v2 setting would quietly change your wire format or fail when the serde tries to load a class that is gone. KSML therefore stops at startup if it still finds either of them.

```yaml
# Before (KSML 1.x)
apicurio.registry.as-confluent: true
apicurio.registry.id-handler: io.apicurio.registry.serde.Legacy4ByteIdHandler

# After (KSML 2.0.0): drop as-confluent, and use the new handler if you set one at all
apicurio.registry.id-handler: io.apicurio.registry.serde.Default4ByteIdHandler
```

### The Apicurio on-wire format is unchanged

Good news: nothing to do here. The Apicurio notations (`apicurio_avro`, `apicurio_jsonschema`, `apicurio_protobuf`) keep the same on-wire format as KSML 1.x.

KSML still sets the Apicurio serde options explicitly (now using the Apicurio v3 config keys) so the format is pinned by KSML rather than left to Apicurio's defaults: the schema id is a 4-byte content id in the message payload, headers are off. We verified this on KSML 2.0.0 for all three notations: the message value starts with a `0x00` magic byte, then a 4-byte schema id, then the payload, and no schema id is written into Kafka headers. So existing topics keep working and you do not need to reprocess them.

### Apicurio schema ids are read from the record value

Breaking change. KSML 2.0 reads and writes the Apicurio schema id only in the record value, as a 4-byte content id. This is the format that Axual's own services, such as the Rest Proxy and Topic Browse, can read. KSML stops at startup when an Apicurio notation (`apicurio_avro`, `apicurio_jsonschema`, `apicurio_protobuf`) sets one of these in its `config`:

* `apicurio.registry.headers.enabled: true`, which puts the schema id in a Kafka header.
* An `apicurio.registry.id-handler` other than `io.apicurio.registry.serde.Default4ByteIdHandler`, such as the 8-byte handler.
* An `apicurio.registry.use-id` other than `contentId`, such as `globalId`.

KSML 1.x wrote and read these formats for Avro and JSON Schema, but the other Axual services read only a 4-byte content id in the value. Remove the setting. KSML 2.0 can not read records that were already written in one of these formats: they fail and follow `errorHandling.consume`, which stops the app by default. Let the readers finish those records with 1.x first, or set `errorHandling.consume` to go on for them.

A record without the magic byte `0x00`, for example of an Apicurio 2 producer with its defaults or of an Apicurio 3 producer with headers on, fails and follows `errorHandling.consume`. The error names the producer settings to change: `apicurio.registry.headers.enabled=false`, `apicurio.registry.use-id=contentId` and `io.apicurio.registry.serde.Default4ByteIdHandler` for `apicurio.registry.id-handler`. The Confluent header `__value_schema_id` keeps working with the Confluent notations.

A record with an `apicurio.key.*Id` or `apicurio.value.*Id` header fails too, also when its value starts with the magic byte, because KSML can not tell which id is right. KSML 2.0 does not copy these headers to its output (see [Schema id headers of the input are not written](#schema-id-headers-of-the-input-are-not-written)), but KSML 1.x and other Kafka Streams apps do. Records like this that are already in a topic follow `errorHandling.consume`.

### Resolving pre-registered schemas (issue #290)

KSML keeps defaulting `apicurio.registry.find-latest` to `true` for `apicurio_avro` (Avro only), so that with auto-register disabled and a pre-registered schema, the serializer resolves the artifact by its coordinates instead of by its content. This is the same default that was introduced in KSML 1.3.0, and it keeps working on Apicurio v3. You do not need to change anything for this. If you had set `find-latest` yourself, KSML still respects your value.

### TLS and mutual TLS settings

Apicurio v3 has its own TLS settings. KSML stops at startup when it finds an Apicurio v2 `apicurio.registry.request.ssl.*` key, so move the trust store to the v3 keys:

```yaml
apicurio.registry.tls.truststore.location: /path/to/truststore.jks
apicurio.registry.tls.truststore.password: my-secret
apicurio.registry.tls.truststore.type: JKS   # JKS, PKCS12 or PEM
```

For a registry that requires mutual TLS, set the client certificate with the Apicurio v3 key store keys:

```yaml
apicurio.registry.tls.keystore.location: /path/to/keystore.jks
apicurio.registry.tls.keystore.password: my-secret   # also unlocks the private key
apicurio.registry.tls.keystore.type: JKS             # JKS (default), PKCS12 or PEM
# For a PEM certificate and key, instead of the key store:
# apicurio.registry.tls.client-certificate: /path/to/client.crt   # file path or PEM content
# apicurio.registry.tls.client-key: /path/to/client.key           # file path or PEM content
```

KSML creates the registry client when it starts, so incomplete TLS settings stop KSML at startup.

## Schema id headers of the input are not written

Kafka Streams copies the headers of an input record to every record that comes from it. KSML 1.x wrote these headers to the output topic too. When the input record had its schema id in a header (Apicurio with `apicurio.registry.headers.enabled: true`, or Confluent with `HeaderSchemaIdSerializer`), the output record kept the old id. A reader that looks at the header first, such as an Apicurio deserializer with headers enabled or a Confluent deserializer with its defaults, then used the schema of the input record and failed or read wrong data. When the serializer of the output also wrote a schema id header, the record had two.

KSML 2.0.0 removes these headers before it writes a record with `to` or `toTopicNameExtractor`, and before it writes the records of a stream to a repartition topic or a state store, for every format, also when the output is not written with a schema registry:

* `__key_schema_id` and `__value_schema_id` (Confluent).
* Every header that starts with `apicurio.key.` or `apicurio.value.`, and `apicurio.protobuf.type` and `apicurio.protobuf.type.key` (Apicurio).
* The header names that a notation renames with a setting `apicurio.registry.headers.<key or value>.<id>.name`.

All other headers stay, such as `traceparent`. Headers that a custom `apicurio.registry.headers.handler` writes under other names stay too. When the serializer of the output writes a schema id header, the record has exactly one, with the new id. A producer starts each record without headers, so it never writes old ones.

When the key or the value of the output is written as `bytes`, the schema id headers of that side stay. KSML writes these bytes as they came in, so the id in the header still fits them. For example, with `keyType: string` and `valueType: bytes`, KSML removes `__key_schema_id` and the `apicurio.key.*` headers, and keeps `__value_schema_id` and the `apicurio.value.*` headers.

What you need to do:

* If a consumer of an output topic needs one of these headers, set it with a header name that is not in the list above. A header with one of these names is removed, also when your own code sets it, unless that side of the output is written as `bytes`.
* A `toTopicNameExtractor` function and the `partitioner` of a `to`, `toTopicNameExtractor` or `repartition` step no longer see these headers. If one of them reads a schema id header, read it in an earlier step instead.

The steps that write the records of a stream to a repartition topic or a state store remove the headers too: `groupBy` and `groupByKey` on a stream, `repartition`, `toTable`, the `join`, `leftJoin` and `outerJoin` of two streams (on both streams), and the `join` and `leftJoin` of a stream with a table (on the stream). Without this, when the input record has a `__value_schema_id` header and a step before the repartition changes the value into another `confluent_avro` schema, the step after the repartition reads the value with the schema of the input record and KSML stops. Stores with `dsl.store.format: HEADERS` and their changelog topics would have the same problem.

With `topology.optimization: all` (the runner default), Kafka Streams moves the steps between a key change and the `groupByKey` or join behind the repartition topic, also the step that removes the headers. So KSML removes them before the key change too: before `selectKey`, `transformKey`, `mapKey`, `map`, `flatMap`, `convertKey`, `convertKeyValue` and `toStream` with a `mapper`. The steps after the key change then no longer see these headers. Other headers stay.

Kafka Streams writes some internal topics and stores without a KSML step before them, and these keep the headers: the store and changelog topic of a table that is read from a topic, the repartition topic of `groupBy` on a table, and the stores of a join of two tables. After a `groupBy` on a table or a join of two tables that changes the value into another schema, a reader of these topics and stores can still use the schema of the input record. Producers of the input topic that write the schema id in the payload, the Confluent default, are not affected.

## Protobuf records are read with the local schema

Breaking change. When a stream has a Protobuf type with a local `.proto` schema, for example `valueType: protobuf:sensor_data`, KSML now reads its keys and values itself, with the message of that schema. A read calls the schema registry only once per schema id, to check the schema of the producer (see [Protobuf records written with another schema are checked](#protobuf-records-written-with-another-schema-are-checked)). With `apicurio_protobuf`, KSML reads the Apicurio format: the magic byte `0x00`, the 4-byte content id, the message name (or the message indexes with `wireFormat: confluent`), then the message. These records now fail:

* A record without the magic byte, for example one that has its schema id in a Kafka header (`apicurio.registry.headers.enabled: true`).
* A record with an 8-byte id or a global id. The producer must use `apicurio.registry.headers.enabled=false`, `apicurio.registry.use-id=contentId` and the `Default4ByteIdHandler`, which are the settings that KSML itself uses.
* A record with another message name than the message of the stream, with the default `writerSchemaCheck: fail`. The error names both messages. With `writerSchemaCheck: warn`, KSML reads the record with the message of the stream and logs one warning for each name.

KSML counts each of these records in the Prometheus counter `ksml_protobuf_errors_total` with the labels `topic`, `direction` (`read`) and `reason` (`header`, or `parse` when the message does not parse). What happens next follows `errorHandling.consume`.

The Confluent module reads the Confluent format in the same way, with the schema id in the record or in the Kafka header `__value_schema_id` or `__key_schema_id`. The KSML runner now has the notation type `confluent_protobuf`.

### Protobuf records are written with stricter checks

Breaking change. KSML now also writes these keys and values itself, with the message of the stream. Data that wrote without an error in 1.x can now fail:

* A field that the message does not have fails, also inside a nested message. Before, KSML dropped it without a word. Keys that start with `@` are skipped. Set `extraFields: drop` on the notation to drop such fields with a log line and a count, and a field of a newer version of the same message is written as an unknown field. See [Fields that the message does not have](reference/data-and-formats-reference.md#fields-that-the-message-does-not-have).
* A number that does not fit the field, for example `-1` in a `uint32` field or `3000000000` in an `int32` field, fails. So does a value of the wrong type, such as a string in an `int64` field. KSML no longer changes the type of a value before it writes it: the string `"5"` does not become a number, a number, bool, list or dict does not become a string, and a float fails in an integer field, also `3.0`. Two cases are allowed, because JSON holds these values as text: a `bytes` field takes base64 text, and a `double` or `float` field takes the text `NaN`, `Infinity` and `-Infinity`. So a record converted from Protobuf to JSON and back keeps its values. Text that is not valid base64 fails, and so does other text in a number field.
* Two set members of one `oneof` fail, and so does data with both the name and the JSON name of a field, for example `by_u32` and `byU32`.
* The name of a `oneof` is no longer a field, see [A oneof shows under the names of its members](#a-oneof-shows-under-the-names-of-its-members).
* A message nested deeper than 100 levels fails.
* A number for an enum field must be a value of the enum, unless the enum is open (proto3). A proto3 enum also takes a number that the enum does not list.

The error names the notation entry, the message and the field path, for example `Notation protobuf can not write the value of a record to topic sensors: Protobuf message sensor.Sensor, field 'value': can not write string to a field of type int64`. KSML counts the record in `ksml_protobuf_errors_total` with `direction` `write` and `reason` `value`, `extra-field` for a field that the message does not have, `registry` when the schema registry call of the serializer fails (for example when it can not register the schema), or `schema` when no registered version has the shape of the local message. What happens next follows `errorHandling.produce`.

A field can now also be filled with its JSON name, for example `byU32` for the field `by_u32`. Map entries are written sorted by key, so the bytes of a record no longer depend on the order of the dict.

Breaking change. The result of a Python function with a Protobuf `resultType` is now checked against the message when the function returns. The error names the function, so it is easier to find than an error at the topic. KSML counts it in `ksml_protobuf_errors_total` too, with the `topic` label `none`, because the topic is not known yet.

Breaking change. These definitions now stop KSML at startup:

* A stream of one Protobuf message written to a topic of another Protobuf message, also when both have the same fields, because field numbers and types can differ. Change the value with `convertValue` or a Python function first.
* A `union` of two Protobuf message types, because the bytes of a record do not say which message they hold. Use one message with a `oneof`.
* A nested message, such as `Order.Item`, written to a topic with `apicurio_protobuf`, because the Apicurio format holds only the simple message name. Use a message that is not nested, or set `wireFormat: confluent` on the notation.

### A oneof shows under the names of its members

Breaking change for Python code that reads or writes a `oneof`. In 1.x a `oneof` was one field with the name of the `oneof`. Now each member is its own field, and a member that is not set is not in the record: read it with `value.get("text")`, which gives `None` then. For this message:

```protobuf
message Event {
  oneof payload {
    string text = 1;
    int32 count = 2;
  }
}
```

| | KSML 1.x | KSML 2.0.0 |
|---|---|---|
| Read | `value["payload"]` | `value.get("text")` or `value.get("count")` |
| Write | `{"payload": "hello"}` | `{"text": "hello"}` |

Code that still reads `value["payload"]` fails with a Python `KeyError`. Code that still writes `payload` fails with an error that names the members: `Protobuf message Event has no fields [payload]. 'payload' is a oneof: set one of its members [text, count]`.

### A uint64 value is a positive Python int

A `uint64` or `fixed64` value above `9223372036854775807` reached Python in 1.x as a negative number, such as `-1` for `18446744073709551615`, and Python could not write it. Now Python gets the positive number and can write it. Code that turned the negative number into the real value itself, for example with `value["id"] & 0xFFFFFFFFFFFFFFFF` or `value["id"] + 2**64`, still works with `&`, but must drop the `+ 2**64`. A negative number for such a field now fails the record with the name of the field. Keys and texts made from such a value change too: `str(value["id"])` gives the positive number, so a key built from it differs from 1.x, the record can go to another partition, and state stored under the old key is not found. A value above `9223372036854775807` that Python writes to a `long` (an Avro `long`, a signed Protobuf field or `resultType: long`) now fails the record, where 1.x wrote the negative number. See [Protobuf](reference/data-and-formats-reference.md#protobuf).

### The old Protobuf classes are removed

Breaking change for Java code that extends KSML. KSML now reads each `.proto` file once per notation entry and keeps one descriptor per message, so these classes are removed: `ProtobufSchema`, `ProtobufSchemaParser`, `ProtobufSchemaMapper`, `ProtobufDataObjectMapper`, `ProtobufFileElementSchemaMapper`, `ProtobufFileElementDescriptorMapper`, `DescriptorToFileElementConverter`, `ProtobufConstants`, and the Apicurio and Confluent versions of `ProtobufSchemaParser` and `ProtobufFileElementDescriptorMapper`. The `ProtobufNotation` constructor no longer takes a schema parser. Use `ProtoFileParser` to parse a `.proto` file and `ProtobufDescriptorSchemaMapper` to get the KSML schema of a message.

A Protobuf key or value type must name a message from a `.proto` file in the schema directory, such as `protobuf:SensorData`. A type without a message now fails with an error that says so.

### A Protobuf type names a message, not a file

Breaking change. The name after `protobuf:` is now the name of a message. Before, KSML looked for a `.proto` file with that name. At startup KSML now reads all `.proto` files of the schema directory and its sub-folders, and finds the message by its full name (for example `shop.Order`), or by the end of exactly one full name (for example `Order`). So the message no longer needs the name of its file, and a nested message such as `Order.Item` can be read. These cases now stop KSML at startup:

* A name that is only a file name, such as `protobuf:order_v2` when no message has that name.
* A short name that fits more than one message. The error lists the messages and proposes a longer name.
* Two files that declare the same full name, also when no stream uses it.
* A short name while a file of the schema directory does not parse. Full names keep working, and KSML logs a warning for the file.
* A proto2 group or an `edition` line in a `.proto` file, also when no stream uses the file. Use a descriptor set (`.desc`) made with `protoc --include_imports --descriptor_set_out` instead.

A file added later can make a name ambiguous, also a full name such as `shop.Order` (when the new file declares `com.shop.Order`). Use a full name with a leading dot, such as `protobuf:.shop.Order`, which can never become ambiguous. See [Protobuf](reference/data-and-formats-reference.md#protobuf).

### Protobuf internal topics and stores do not use the registry

Breaking change. KSML now writes Protobuf keys and values in its internal topics (repartition, changelog and the subscription topics of foreign key joins) and in its state stores with its own header, and it does not call the schema registry for them. No subject is registered for an internal topic, so a stateful pipeline also works when auto-registration is off. A value holds the byte `02`, an 8-byte id of the message descriptor and the message. A key holds the byte `02` and the message.

KSML 1.x wrote these records in the registry format, and 2.0.0 can not read them. Before the first start on 2.0.0, reset the application with the Kafka Streams reset tool (`kafka-streams-application-reset.sh`) or give it a new application id, and delete its local state directory.

At startup, KSML reads the first records of each changelog and repartition topic that holds Protobuf keys or values. When such a topic holds Protobuf data that KSML 1.x wrote, KSML stops with an error that names the topic. When KSML can not read a topic, it logs a warning and starts anyway.

The check does not see all old state, so still reset the application yourself:

* A store with `logging: false` has no changelog topic, so KSML does not check it.
* KSML does not check the subscription topics of foreign key joins, the shared store of a `leftJoin` or `outerJoin` between two streams, and the buffer of `suppress`.

If you do not reset the application and the check does not find the old state:

* A store with a Protobuf value stops KSML at the first old record, with an error that names the topic.
* A store with a Protobuf key does not stop KSML. KSML never finds the old entries, so counts and aggregates start again from zero, without an error.

The subjects that 1.x registered for internal topics are no longer used, and you can delete them.

A table whose store uses its own topic as changelog, and a global table, keep the bytes as the producer wrote them, so they still read with the registry.

### Joins of Protobuf keys of two writers stop at startup

Breaking change. The Protobuf key bytes that KSML writes never equal the bytes that another app wrote to a source topic. When a join puts these bytes together, records go to other partitions or a store lookup misses, and most records would not join, without an error. So KSML now stops at startup in these cases:

* A stream that reads Protobuf keys from its topic, joined with a stream whose key was changed by a step such as `transformKey` or `groupBy`. Read the first stream through a `repartition` step too, or use a key that is not Protobuf. A `punctuate` step counts as a key change here, because Kafka Streams repartitions the stream at the next join after it.
* A join of a stream that merges a stream that reads Protobuf keys from its topic with a stream that went through a `repartition` or `groupBy` step, because the merged stream has both kinds of key bytes. Add a `repartition` step after the `merge`, so that KSML writes all keys. A merge with a stream after `transformKey` or another step that changes the key does not need this: Kafka Streams repartitions the whole merged stream at the join, so KSML writes all its keys.
* A join with a table that reads Protobuf keys from its topic. Read the topic as a stream, add a `repartition` step, then make it a table with `toTable` and `logging: true`. When the stream on the other side of the join also reads Protobuf keys from its topic, read it through a `repartition` step too.
* A join with a global table that reads Protobuf keys from its topic. Copy the topic with a KSML pipeline that changes the key to a type that is not Protobuf, for example a string, and read the global table from the new topic.
* A foreign key join of a table made from Protobuf keys of a source topic. Read the stream through a `repartition` step before `toTable`, or use a key that is not Protobuf.
* A Python function that reads the store of such a table or global table, because `get()` can return `None` for a key that is in the table. The way out is the same as for the join.

The error names the join or the function, the table and the way out.

### KSML checks a changed .proto of Protobuf state at startup

KSML now keeps the Protobuf messages of its state stores and internal topics in a new compacted topic
`<application.id>-ksml-descriptors`, and at startup compares them with the local `.proto` files. A change that would
read the stored data wrong, such as a field type `int32` that becomes `sint32`, stops KSML with an error that names the
store and the field. Deploy a `.proto` that reads the data, or reset the application. For a reset of an application
with a `logging: false` store, also delete the topic `<application.id>-ksml-descriptors`.

KSML creates the topic at the first start with Protobuf state. If topics are created by hand or need ACLs in your
cluster, create it with one partition and `cleanup.policy=compact`, or allow the application to create it, before the
upgrade. See
[A changed .proto of stored data](reference/data-and-formats-reference.md#a-changed-proto-of-stored-data).

### Protobuf registry calls end after 10 seconds

A Protobuf write calls the schema registry with the registry settings of the notation, and each call now ends after 10 seconds. Before, a write to a registry that did not answer could wait without an end. If your registry can take longer than 10 seconds to answer, KSML now stops with "did not answer within 10 seconds". With the Confluent Protobuf notation, set `http.read.timeout.ms` in the notation config to a larger value: the time limit is then that value.

Java code that uses the Confluent Protobuf module gets `http.read.timeout.ms` and `http.connect.timeout.ms` of 10000 when it does not set them, and the time limit also covers the retries of the client. With `use.schema.id`, a schema id that the registry does not know follows the error handler. See [Schema registry errors of Protobuf notations](reference/configuration-reference.md#schema-registry-errors-of-protobuf-notations).

### Protobuf topics that KSML does not own get the id of the matching version

Breaking change. This applies when a Protobuf notation may not register schemas and does not pick the version in another way:

* `apicurio_protobuf` with `apicurio.registry.auto-register: false` (the default), without `apicurio.registry.find-latest: true` and without `apicurio.registry.artifact.version`.
* `confluent_protobuf`, with `auto.register.schemas: false`, without `use.latest.version`, `use.schema.id`, `use.schema.guid` and `use.latest.with.metadata`.

KSML now reads the registered versions of the subject of each output topic at startup. It writes the id of the newest version that has the shape of its local message. Before, the serializer looked the schema up by its text, and failed when the owner had registered another text. With `find-latest: true` nothing changes: KSML still writes the id of the newest version.

KSML now stops at startup when no registered version has the shape of the local message, with an error that names the subject and the first difference. Before the upgrade, check that each output topic has a registered version with the same fields as the `.proto` file of KSML. Java code that uses the Confluent Protobuf module: register schemas with `normalize.schemas: true`. See [Protobuf topics that KSML does not own](reference/configuration-reference.md#protobuf-topics-that-ksml-does-not-own).

### Protobuf records written with another schema are checked

Breaking change. Before, KSML read every Protobuf record with the `.proto` of the stream and dropped the fields that the `.proto` did not have. Now:

* KSML checks the schema of each schema id once, before the first record with that id. When it can not read the records exactly with the `.proto` of the stream, for example because a field changed its type, the records of that id fail and follow the error handler. Set `writerSchemaCheck: warn` on the notation to log the difference once and read the records as before. See [The writer schema check](reference/data-and-formats-reference.md#the-writer-schema-check).
* KSML keeps the fields that the `.proto` of the stream does not have, and writes them back when a function changes the dict it got. Python dicts of Protobuf messages now have the key `@descriptor`, and `@unknown` when there are such fields. Code that loops over all keys or compares a whole dict, including test runner asserts such as `assert value == {...}`, must skip the keys that start with `@`. A Protobuf key does not keep its unknown fields, so that two keys with the same fields stay one key. See [Fields that the .proto does not have](reference/data-and-formats-reference.md#fields-that-the-proto-does-not-have).

### The Helm chart mounts an in-memory `/tmp`

The KSML Helm chart now mounts an in-memory `emptyDir` on `/tmp`, limited to `tmp.sizeLimit` (`64Mi`). RocksDB, the JVM and the Apicurio client write temporary files there, about 15 MB in total. The volume counts towards the memory of the container. If you mount your own volume on `/tmp` with `volumes` and `volumeMounts`, remove it, because Kubernetes does not allow two volumes on one path.

This volume alone is not enough for `readOnlyRootFilesystem: true`. The Python runtime of KSML unpacks its files, about 75 MB, to `/home/ksml/.cache` at startup, and KSML stops with `Could not setup a new Python context` when it can not write there. Mount a writable volume of at least `128Mi` on `/home/ksml/.cache` with `volumes` and `volumeMounts`.

## Stricter validation of runner config and definitions

### Runner config

KSML validates your runner config again like it did on the 1.x line: an unknown or misspelled key now makes KSML stop at startup with an error, instead of being silently ignored.

Jackson 3 changed its default so that unknown keys are ignored. KSML re-enables the strict check on purpose, so a typo such as `schemaRegsitry` fails fast instead of quietly disabling a setting.

What you need to do: make sure your `ksml-runner.yaml` has no leftover or misspelled keys before you upgrade.

### KSML definitions

KSML definitions are now checked the same way. On the 1.x line a field that KSML did not know was silently ignored, so a typo quietly changed the behavior: `loging: true` on a store gave no changelog topic, and `grase: 5s` on `windowByTime` gave no grace period. KSML now stops at startup and names the field, where it is, and the fields that are allowed there:

```
KSML parse error: Error in input node processor->stores->count_store: Unknown field "loging", known fields: caching, historyRetention, keyType, logging, name, persistent, segmentInterval, timestamped, type, valueType, versioned
```

For an operation, function or store with a `type`, only the fields of that type are allowed. For example, `duration` on a `filter` step is now an error, because only the window operations have that field. The same goes for a join: only the fields for its `stream`, `table` or `globalTable` are allowed, so `timeDifference` on a join with a `table` is now an error.

An example case is a `type` line on an inline function, such as a function written directly under `if:` or `valueJoiner:`. Only functions under `functions:` have a `type` field; for an inline function, the operation already sets it. On the 1.x line the line was ignored. Now KSML stops with an error like `Unknown field "type", known fields: code, expression, globalCode, name, parameters, resultType`. Remove the line:

```yaml
      - type: join
        table: customer_profiles
        valueJoiner:
          type: valueJoiner    # remove this line
          expression: '{"order": value1, "customer": value2}'
          resultType: json
```

The published language schema (`ksml --schema`) already marked these fields as not allowed, so a definition that validates against the schema is not affected. The schema now also lists the optional top-level fields `name`, `version` and `description`.

What you need to do: start KSML once with each definition, or validate it against the language schema, and fix or remove the fields it reports.

## Duplicate keys in KSML definitions are now an error

KSML now rejects a definition file that uses the same key twice, instead of silently keeping the last value. This catches copy-and-paste mistakes early.

On the 1.x line a repeated key was accepted and the last one quietly won, which could hide a real mistake in a pipeline or function definition.

KSML stops at startup and names the file and the position:

```
Configuration Key   : 'definitionFile'
Configuration Value : '/ksml/processor.yaml'
Could not read the KSML definition: Duplicate field 'topic'
 at [Source: (File); line: 4, column: 12]
```

This also changed for any other unreadable definition file. On the 1.x line a definition KSML could not parse was skipped with one log line, and the runner started without that pipeline. It now stops, because a runner that quietly omits a pipeline looks like an idle topic rather than a broken config.

What you need to do: make sure each KSML definition file has no duplicate keys before you upgrade.

## An `as` name can not be a defined stream or table name

KSML now stops with a parse error when a pipeline saves its result with `as` under a name that is also defined under `streams`, `tables` or `globalTables`:

```
"as: orders" is already defined under "tables". Use another name
```

On the 1.x line this was accepted. A later `from` with that name then silently got the saved result, not the defined stream or table, because `from` looks for a saved result first.

A pipeline without a sink saves its result under the pipeline name. If that name is also defined under `streams`, `tables` or `globalTables`, KSML only logs a warning, so these definitions still start.

What you need to do: rename the `as` name, and every `from` or `cogroup` that uses it. Do not change a `join` or `merge` with that name: it already uses the defined stream or table, and would get the saved result instead.

For a pipeline without a sink, add `as` with another name, and use that name in the later `from` or `cogroup`. Adding `as` leaves the Kafka Streams topology unchanged, so a running application keeps its topics and state.

## A foreign-key join needs a table as input

KSML now stops at startup when a `join` or `leftJoin` with `foreignKeyExtractor` has a stream as input:

```
A join with "foreignKeyExtractor" needs a table as input, but found a stream. Add "toTable" before the join, or remove "foreignKeyExtractor"
```

Kafka Streams only has foreign-key joins between two tables. On the 1.x line, KSML accepted a `foreignKeyExtractor` on a stream, but never called it: the stream was joined with the table by the stream's own key. So the join silently found the wrong records, or none.

What you need to do: add `toTable` before the join, and `toStream` after it if the next steps need a stream:

```yaml
# Before (KSML 1.x)
via:
  - type: join
    table: customers
    foreignKeyExtractor: extract_customer_id
    valueJoiner: join_order_customer

# After (KSML 2.0.0)
via:
  - type: toTable
  - type: join
    table: customers
    foreignKeyExtractor: extract_customer_id
    valueJoiner: join_order_customer
  - type: toStream
```

The result of the join is then a table that is updated when an order or its customer changes. If you meant to join the stream by its own key, remove `foreignKeyExtractor` instead.

After `toStream`, a record can have a `null` value when the customer is deleted or the order gets another customer. Make the next steps accept `None`, or add a `filter` that drops these records.

The new steps add Kafka topics to your application: `toTable` adds a state store with a changelog topic, and the foreign-key join adds a subscription store with a changelog topic and two internal topics for subscription registrations and responses. If topics are created by hand or need ACLs in your cluster, set them up before the upgrade.

## Store iterators are closed when the function returns

KSML now closes a store iterator when all entries are read, or when the KSML function (the function in your definition) that created it returns. An iterator that is kept, for example in a global variable, raises an error when a later call uses it:

```
Store iterator was closed when the function that created it returned
```

On the 1.x line, KSML never closed such an iterator, so a later call could still read from it, and the store kept its resources open.

What you need to do: create a new iterator in each call.

```python
# Before (KSML 1.x): the iterator is kept in a global and read over several calls
if it is None:
  it = store.all()
while it.hasNext():
  ...

# After (KSML 2.0.0)
for entry in store.all():
  ...
```

## The `stores` variable is gone outside the function

On the 1.x line, every function also had a global variable `stores`, a dict with its state stores. Helper functions in `globalCode` could read it too. This was never documented.

In KSML 2.0.0, a function only has the stores it declares in `stores`, each as a variable with the store's name. `stores` is no longer a global, so a helper function in `globalCode` that reads it raises a `NameError`.

What you need to do: pass the store to the helper function as an argument.

```python
# Before (KSML 1.x): globalCode
def get_total(key):
  return stores["totals"].get(key)

# After (KSML 2.0.0): globalCode, called as get_total(totals, key)
def get_total(store, key):
  return store.get(key)
```

## Timestamped stores return the value

In KSML 1.x, Python code that used a timestamped key-value store got a dict with `value` and `timestamp` from `get`, `delete` and `putIfAbsent`. In KSML 2.0.0 these methods return only the value, as on a plain key-value store. A timestamped store now has the same methods as a plain key-value store, so the same Python code works on both.

This affects:

* stores with `timestamped: true`
* the stores of `count`, `aggregate`, `reduce` and tables (not versioned tables), also without `timestamped: true`, because Kafka Streams always makes these stores timestamped

Search your Python code for `["value"]` and `["timestamp"]` on store results. Old code does not always fail: if the stored value has its own `value` field, `store.get(key)["value"]` now reads that field, without an error.

To read the timestamp, use `getWithTimestamp`:

```python
# Before (KSML 1.x)
last = store.get(key)
color = last["value"]["color"]

# After (KSML 2.0.0)
last = store.getWithTimestamp(key)
color = last["value"]["color"]
```

There is no `deleteWithTimestamp`. If you need the old timestamp, call `getWithTimestamp` before `delete`.

The same applies to the store of a windowed aggregation that a Python function uses: `fetch(key, time)` returns only the value, as on a plain window store. Use `fetchWithTimestamp(key, time)` to read the timestamp. See [Timestamped Window Stores](reference/state-store-reference.md#timestamped-window-stores).

`put(key, value)` without a timestamp now works on a timestamped store, and uses the timestamp of the record that is being processed. `put(key, value, timestamp)` still works. See [Timestamped Key-Value Stores](reference/state-store-reference.md#timestamped-key-value-stores).

## Session store keys are checked

In KSML 1.x, session store `put` and `remove` silently ignored a session key that they could not read: a key that was not a dict, missed a field, or had `start` and `end` times in the int range. Nothing was written, and no error was raised. A session with one record (`start` equal to `end`) failed with a Java error that Python could not catch.

In KSML 2.0.0, any `int` time from 0 works and `start` may equal `end`. A session key that is not valid raises `TypeError` or `ValueError`, which `except Exception` catches. See [Session Store Methods](reference/state-store-reference.md#session-store-methods).

What you need to do: if a Python function writes or removes sessions, check that each session key is a dict with `key`, `start` and `end`, with `int` times, `start` not negative and not after `end`. Code that passed other keys wrote nothing before, so fixing it can change what your application stores.

Keys and values of stores are now also converted to the store's `keyType` and `valueType`. Code that worked before keeps working; see [Keys and Values](reference/state-store-reference.md#keys-and-values).

## Declared stores use the Kafka Streams defaults

In KSML 1.x, a store you declared was kept in memory, had no changelog topic, was not timestamped and was not cached, unless you switched these options on. Its state was lost when the application restarted. In KSML 2.0.0, declared stores get the same defaults as in Kafka Streams:

| Option | KSML 1.x default | KSML 2.0.0 default |
|---|---|---|
| `persistent` | `false` | `true` |
| `logging` | `false` | `true` |
| `timestamped` | `false` | `true` |
| `caching` | `false` | `true` when an operation such as `aggregate`, `count`, `reduce` or a table materializes the store, `false` when Python functions use it |

This applies to stores under `stores` and to stores declared inside an operation or on a table. Operations and globalTables without a `store` do not change, but the stores of operations without a `store` get new names, see [Stores and internal topics without a name get new names](#stores-and-internal-topics-without-a-name-get-new-names). For tables without a `store`, see [Source tables are only materialized when they have a store](#source-tables-are-only-materialized-when-they-have-a-store). An option you set explicitly keeps its value.

What changes for a running application:

* Each declared store gets a changelog topic named `<application.id>-<store name>-changelog`. If topics are created by hand or need ACLs in your cluster, create them or let the application create topics before the upgrade. A table with a `store` uses its input topic as changelog when `topology.optimization` is `all`, the runner's default.
* Persistent stores keep their state in RocksDB under `storageDirectory` in the `ksml` section of the runner config (see [Directory Configuration](reference/configuration-reference.md#directory-configuration)). KSML uses it as the Kafka Streams `state.dir` and ignores a `state.dir` in the `kafka` section, with a warning. Put it on a volume with enough room that is kept between restarts, or the stores are restored from their changelog at every start.
* With the KSML Helm chart, set `store.spec` to put `storageDirectory` on a persistent volume. Without it, the stores are in an `emptyDir`, which is empty after every pod restart and limited to `store.emptyDir.sizeLimit` (`1Gi`, before `10Mi`). Kubernetes evicts the pod when the stores use more.
* With caching, an `aggregate`, `count`, `reduce` or table emits the latest result for a key when Kafka Streams commits (`commit.interval.ms`) or when the cache is full (`statestore.cache.max.bytes`), instead of every update. Set `caching: false` on the store if you need every update.
* RocksDB and changelog topics cost time and broker traffic: each write goes to local disk, and each write that isn't cached also to the changelog. Pipelines with many stores or many distinct keys can become noticeably slower, so test the throughput before you upgrade production. A store that doesn't need to survive a restart can set `persistent: false` and `logging: false`, as in 1.x. See [Performance Considerations](reference/state-store-reference.md#performance-considerations).
* A store with `versioned: true` but without `persistent: true` was an in-memory key-value store in 1.x, and is now a versioned store: in Python, `get` returns a dict with `value` and `timestamp`, and `put` and `delete` take a timestamp (see [Versioned Key-Value Stores](reference/state-store-reference.md#versioned-key-value-stores)). A table with this store is a versioned table, which changes stream-table join lookups. Set `persistent: false` and `timestamped: false` to keep the plain in-memory store of 1.x (KSML logs a warning).
* A window store under `stores` is timestamped unless it sets `timestamped: false`, so Python functions get the `*WithTimestamp` methods. See [Timestamped Window Stores](reference/state-store-reference.md#timestamped-window-stores).
* A RocksDB store of a `count`, `aggregate`, `reduce` or table keeps timestamps, so `getWithTimestamp` and `fetchWithTimestamp` return the record timestamp instead of `-1`.
* `timestamped: true` on a session store logs a warning, because session stores are not timestamped.
* The shared store of a `leftJoin` or `outerJoin` between two streams has a changelog topic unless both `thisStore` and `otherStore` set `logging: false`. In 1.x it had one only when `thisStore` set `logging: true`. The two window stores of the join always have a changelog topic, so `logging: false` on them logs a warning when it has no effect. See [Changelog topics of stream-stream joins](reference/state-store-reference.md#for-stream-stream-joins).

On the first start, KSML checks the local state that 1.x left, before Kafka Streams starts:

* A persistent store that leaves out `logging` had no changelog in 1.x, and a new, empty changelog can't restore its state. So KSML stops when such a store has local state, and changes nothing. Set `logging: false` to keep the 1.x behavior, or `logging: true` to start a changelog with only the new updates. With `exactly_once_v2`, `logging: true` makes Kafka Streams delete the old state of all stores in the same task, until the store has written to its new changelog there: run with `processing.guarantee: at_least_once` until then. The error names these tasks and stores. To keep the old state in the changelog, set `logging: true` while still on 1.x, and upgrade once the changelog has the state you need. For the shared store of a stream-stream `leftJoin` or `outerJoin`, set `logging: false` on both join stores, or `logging: true` on `thisStore`. This check skips a store that you pinned to a name that Kafka Streams generated in 1.x, such as `KSTREAM-AGGREGATE-STATE-STORE-0000000003`: Kafka Streams gave it a changelog in 1.x.
* KSML 2.0.0 can't read the 1.x state of a persistent window store for Python with `timestamped: true`. With `logging: true`, KSML deletes this state once, and Kafka Streams restores it from the changelog. Without it, KSML stops: delete the files that the error names, or rename the store. With `exactly_once_v2`, KSML also stops when this delete would take a store with `logging: false` along: start once with `processing.guarantee: at_least_once`.
* The check runs once. It reads `logging` and `timestamped` in your YAML as the 1.x options, so do the first start with the 1.x options. Then KSML writes `.ksml-store-format` in `<storageDirectory>/<application.id>`. If you go back to 1.x and want to upgrade again, reset the application and delete its local state: deleting this file is not enough, because the topic `<application.id>-ksml-state` keeps the marker of the first upgrade, so KSML would take the 1.x state for 2.0 state. See [The state topic](#the-state-topic). With a store that has `logging: false` and Protobuf data, the reset also deletes `<application.id>-ksml-descriptors`.

KSML now also follows the Kafka Streams setting `dsl.store.format`. With `dsl.store.format: HEADERS` in the `kafka`
section of the runner config, declared key-value and window stores that are persistent and timestamped, and persistent
session stores, can keep headers with each value; writes from Python store none. The default (`DEFAULT`) changes nothing, so you only need to act if you set it: switch the format only on a new
application or after a reset, because existing state keeps its old format. See
[Store Format](reference/state-store-reference.md#store-format).

To keep the KSML 1.x behavior for a store, set the options explicitly:

```yaml
stores:
  my_store:
    type: keyValue
    keyType: string
    valueType: json
    persistent: false
    logging: false
    timestamped: false
    caching: false
```

A store that was in memory without a changelog in 1.x started empty after every restart. After the upgrade, it starts empty once more, because there is no earlier state to restore, and from then on it keeps its state.

## Source tables are only materialized when they have a store

On the 1.x line, KSML gave every table its own state store, also when the table had no `store` field. That store was in memory and had no changelog. Kafka Streams does not give a source table a store unless an operation needs one, and the extra store changed KSML's output. From 2.0.0 a table without a `store` field is no longer materialized by KSML. It behaves like `builder.table(topic)` in Kafka Streams.

Two things change. Add a `store` to a table (`store: {type: keyValue}` is enough) to keep the 1.x behaviour for that table.

**1. A `filter`, `mapValues` or `toStream` directly on the table sends more records.** The table now forwards a result for every input record: the value when it passes, a tombstone (a `None` value) when it does not, also for a key that never matched and for a delete. In 1.x the materialized table forwarded a change only when the filtered value changed, so it sent fewer records. A function after `toStream` (`forEach`, `peek`, `mapValues`, ...) now gets `None` for these tombstones. Guard your Python code against `None`, or add a `store`:

```python
# A function after a table filter + toStream now gets None for records that do not pass
if value is None:
    return None
```

**2. When an operation needs the table's data (a join, `groupBy`), Kafka Streams materializes the table with its own defaults.** The join still gives the same result as Kafka Streams, but:

* The store is a persistent RocksDB store, where 1.x used an in-memory store. The application uses more disk under `ksml.storageDirectory`. With the Helm chart, check `store.emptyDir.sizeLimit` or set `store.spec`. A stream-table join is also somewhat slower than with the 1.x in-memory store.
* The store is cached. Results come at `commit.interval.ms` (30 seconds by default), only the last value per key is sent, and the same result can come twice. The 1.x store was not cached and sent every update at once. Add `store: {type: keyValue, caching: false}` to the table to get every update at once.
* With `topology.optimization: all` (the runner default, also in 1.x) Kafka Streams uses the input topic as the changelog, so it creates **no** new changelog topic. The store has a generated name (`<topic>-STATE-STORE-<number>`), which can change when you add or remove a table. That is safe, because the store is rebuilt from the input topic. Keep all keys in the input topic (a compacted topic does that), or the rebuilt table misses rows.
* With `topology.optimization: none` the store gets its own changelog topic, named after the generated store name. When that name changes, the table starts empty and misses rows, without an error. So KSML does not start when a join or `groupBy` uses a table without a `store` under `topology.optimization: none`. The error names the tables. Add a `store` to each of them (`store: {type: keyValue}`). The store is then named after the topic, and its name does not change. Note that a table with a `store` is materialized, so a `filter` on it sends the 1.x output of point 1.

The generated name of such a store does not move the names of other stores: KSML names the stores of operations without a `store` after their pipeline, see [Stores and internal topics without a name get new names](#stores-and-internal-topics-without-a-name-get-new-names).

**`ksml-query`.** A table without a `store` can no longer be read through the REST API. A table with a `store` is read by its **topic** name, because KSML names a table's store after the topic (the `name` in the `store` field is ignored for a table):

```yaml
# Before (KSML 1.x): queryable at /state/keyValue/user_profiles/ with no store field
tables:
  user_profiles:
    topic: user_profiles
    keyType: string
    valueType: json

# After (KSML 2.0.0): add a store; it stays queryable at /state/keyValue/user_profiles/
tables:
  user_profiles:
    topic: user_profiles
    keyType: string
    valueType: json
    store:
      type: keyValue
```

Global tables are not affected: Kafka Streams always materializes a `GlobalKTable`.

## Stores and internal topics without a name get new names

In KSML 1.x, Kafka Streams named a store that you didn't name with a counter over the whole topology, for example
`KSTREAM-AGGREGATE-STATE-STORE-0000000003`. When you added a pipeline above it, the store got another number and
started empty, or took over the data of another pipeline. Operations with a store had names like `myapp_step2`, and
Kafka Streams named some internal topics after them, so those moved too.

KSML 2.0.0 names these stores, internal topics and operations after the namespace, the pipeline and the operation
type, for example `myapp_count_clicks_count`. They keep their names when you add, remove or reorder pipelines, or add
a stateless step. See [Store Names](reference/state-store-reference.md#store-names) for the rules and the changes that
still rename them.

This renames them once, on the upgrade. Without the steps below, these stores start empty in 2.0.0:

| What | KSML 1.x | KSML 2.0.0 |
|---|---|---|
| Store of a `count`, `reduce` or `toTable` without `store`, and the result store of a foreign-key join | `KSTREAM-AGGREGATE-STATE-STORE-0000000003`, `KSTREAM-REDUCE-STATE-STORE-...`, `KSTREAM-TOTABLE-STATE-STORE-...`, `KTABLE-...` | `myapp_<pipeline>_count`, `myapp_<pipeline>_reduce`, ... |
| Store declared in an operation without `name` | `step2` | `myapp_<pipeline>_<type>` |
| Repartition topic of `groupBy`, `groupByKey` and stream-table joins | `<application.id>-myapp_step2-repartition` | `<application.id>-myapp_<pipeline>_groupBy-repartition`, ... |
| Repartition topic of a `toTable` after a key change | `<application.id>-myapp_step2-repartition` | `<application.id>-myapp_<pipeline>_toTable-repartition`, kept with `name:` |
| Repartition topics of joins between two streams | `<application.id>-myapp_step2-left-repartition`, `...-right-repartition` | `<application.id>-myapp_<pipeline>_join-left-repartition`, ... |
| Subscription store and topics of foreign-key joins | `myapp_step2-subscription-store`, `<application.id>-myapp_step2-subscription-registration-topic`, `...-subscription-response-topic` | `myapp_<pipeline>_join-subscription-store`, ... |
| Buffer store of `suppress` | `myapp_pipelines_<pipeline>_via_step4_suppress-store` | `myapp_<pipeline>_suppress-store` |
| Repartition topic of `repartition` with `numberOfPartitions` or `partitioner` | `<application.id>-myapp_pipelines_<pipeline>_via_step1_repartition-repartition` | `<application.id>-myapp_<pipeline>_repartition-repartition` |
| Repartition topic of `repartition` without these options | `<application.id>-KSTREAM-REPARTITION-0000000003-repartition`, also with a `name:` on the step | `<application.id>-myapp_<pipeline>_repartition-repartition` |

A store has a changelog topic `<application.id>-<store name>-changelog`. A second operation with a store at the same
step in another pipeline had `_001` in 1.x (`myapp_step2_001`), and so on. In a branch, 2.0.0 adds the branch:
`myapp_<pipeline>_branch1_count`, and in a nested branch every level: `myapp_<pipeline>_branch1_branch2_count`.

Not renamed: stores with a name, the processor and internal topics of steps with a `name:` (`myapp_<name>`, as in
1.x), and globalTables and tables with a `store` under `tables:` and `globalTables:`. A table without a `store` no
longer has a store of its own, see
[Source tables are only materialized when they have a store](#source-tables-are-only-materialized-when-they-have-a-store). The store of a step with a `name:` but without
`store` is renamed: Kafka Streams named it in 1.x (`KSTREAM-AGGREGATE-STATE-STORE-0000000003`), and 2.0.0 names it
after the step (`myapp_<name>`).

A `toTable` and a foreign-key join without `store` get a store only when a later step reads their table, as in 1.x.
Without a store, a `filter` after them sends a tombstone for each record that does not match, as in Kafka Streams.
When the next step reads the table, for example a join, `groupBy` or `suppress`, KSML names the store after the step,
with a changelog topic. When another later step reads it, for example a join after a `filter`, or a join in another
pipeline through `as:`, KSML stops at startup and names the step, because Kafka Streams would name the store with a
counter. Add `store: {type: keyValue}` to that step, or `store` with the 1.x name to keep its state:

```yaml
- type: toTable
  store:
    type: keyValue
```

### Keep the state of unnamed stores

To keep the data, give the stores and operations their 1.x names in the 2.0.0 definition. Do it for all of them at
once, in the same deploy as the upgrade:

1. **Find the old names** in the startup log of the 1.x application, running the same definition that you upgrade.
   KSML logs the topology with each processor and its stores, for example
   `Processor: myapp_step2 (stores: [KSTREAM-AGGREGATE-STATE-STORE-0000000003])`. The processor name shows the step,
   not the pipeline: find the pipeline by the `Source:` topic and the other processors of the same sub-topology. The
   internal topics are in the `Sink:` and `Source:` lines. Check that the changelog topics, such as
   `<application.id>-KSTREAM-AGGREGATE-STATE-STORE-0000000003-changelog`, exist.
2. **Set the old store names** with `store`. A store needs only `name` and `type` (`keyValue`, or `window` or
   `session` after a `windowByTime` or `windowBySession`):

    ```yaml
    - type: count
      store:
        name: KSTREAM-AGGREGATE-STATE-STORE-0000000003
        type: keyValue
    ```

    Do this also for a step with a `name:`: its `name:` doesn't keep the store. A window or session store without
    `retention` and `windowSize` gets those of its windows, as in 1.x. A store
    declared without `name` in 1.x gets its old name the same way, with its options: `store: { name: step2, ... }`.
3. **Set the old operation names** with `name:` on the step, without the namespace, to keep the stores and topics
   that Kafka Streams names after the operation:
    * A foreign-key join: `name: step2` (or `step2_001`) keeps its subscription store and topics. Write the name with
      its suffix in full: two steps with `name: step2` stop the definition, they don't get `_001`. The subscription
      store is state: without it, an update of the other table doesn't reach the records that joined it before. Set
      the old name of the result store with `store` too, when the 1.x log lists it.
    * `suppress`: the 1.x name of the buffer store without the namespace and `-store`, for example
      `name: pipelines_windowed_via_step4_suppress`.
    * `groupBy`, `groupByKey`, joins and `repartition`: the name keeps their repartition topics, for example
      `name: step1`, or `name: pipelines_repartitioned_via_step1_repartition` for a `repartition` with
      `numberOfPartitions` or `partitioner`. A `repartition` without these options had a topic that Kafka Streams
      named (`KSTREAM-REPARTITION-...`), which a name can't give back. You can also let them get new names:
      repartition topics only hold records on their way, so stop the 1.x application once it has no lag.
4. **Upgrade without other changes**: the same `application.id`, and no other changes to the definition. When the
   application has a `groupBy`, `groupByKey`, any join, a `repartition`, or a `toTable` after a key change, stop the
   producers first, and stop the 1.x application once it has no consumer lag: only these steps have repartition or
   subscription topics, and records left in them would be lost or run through moved steps again. Other applications
   can stop 1.x at any time. KSML checks this lag on the first start, see
   [KSML checks the upgrade on the first start](#ksml-checks-the-upgrade-on-the-first-start). KSML 2.0.0 restores the
   stores from their changelog topics.

The pinned names are fixed strings, so they stay the same from now on. KSML logs the names it still generates at
startup, see [Store Names](reference/state-store-reference.md#name-your-stores).

On the first start, KSML stops and changes nothing when the definition no longer uses state that KSML 1.x left: the
local files, or the changelog topic `<application.id>-<store>-changelog`, of a store that Kafka Streams named
(`KSTREAM-AGGREGATE-STATE-STORE-0000000003`), of a store declared without `name` (`step2`), of the subscription store
of a foreign-key join without `name:` (`myapp_step2-subscription-store`), or of the buffer of a `suppress` without
`name:`. The error names each store, where its state is, and the name to set (steps 2 and 3 above). A store with its
1.x name keeps its state; one that was declared without `name` also goes through the check of
[Declared stores use the Kafka Streams defaults](#declared-stores-use-the-kafka-streams-defaults).

To find the changelog topics, KSML lists the topics that it may describe, on every start. It stops when it can't list
them within the time of the startup checks, because it can't tell whether state or records would be lost;
`allowUnusedKsml1State` doesn't change this. To start without the 1.x state of a store on purpose, delete the local
files, or set `allowUnusedKsml1State: true` in the `ksml` section of the runner config
(`ksmlRunnerConfig.allowUnusedKsml1State` in the Helm chart); the other first-start checks still run.
On an `emptyDir` every start is a first start, so keep this setting until you have deleted the old changelog topics.

On every start, KSML also warns about the internal topics that start with `<application.id>-` and that no step uses,
such as the repartition and foreign-key join topics of 1.x, or the changelog topic of a renamed pipeline. Ignore the
topics of another application whose `application.id` starts with yours. A repartition or subscription topic among
them that still has records after the committed offset of the group stops the first start, see
[KSML checks the upgrade on the first start](#ksml-checks-the-upgrade-on-the-first-start).

### Two steps with the same name

In 1.x, two steps could have the same `name:`, also in different pipelines: the second one got the suffix `_001`.
Which step got the suffix depended on the order of the pipelines. In 2.0.0, the `name:` of a step with a store, such
as `count`, `reduce`, `aggregate`, `groupBy`, `toTable` or a join, must be unique. Otherwise KSML stops with
`Operation name "myapp_counter" is already used`. This also holds when one of the two steps has no store, such as a
`peek`, and when the step sets `store.name`.

Give each step its own name. To keep the 1.x processor name, and with it the `operation_name` metric label, write
the suffix that 1.x gave in full. You find it in the 1.x startup log, for example `Processor: myapp_counter_001`:

```yaml
pipelines:
  clicks:
    via:
      - type: groupByKey
      - type: count
        name: counter
        store:
          name: KSTREAM-AGGREGATE-STATE-STORE-0000000001
          type: keyValue
  views:
    via:
      - type: groupByKey
      - type: count
        name: counter_001
        store:
          name: KSTREAM-AGGREGATE-STATE-STORE-0000000005
          type: keyValue
```

The `name:` doesn't keep the store of a `count`: set its 1.x name with `store`, as in step 2 above. For a
foreign-key join, `suppress` or a repartition, the `name:` does keep stores and topics, so write the 1.x name with
its suffix in full there (step 3 above).

### More than one step of the same type without a name

A pipeline can have only one stateful step of each type without `name:`, and a stateful step in a branch needs a
`name:`, or KSML stops with an error that lists the steps. Their generated names follow their order or the position
of the branch, so adding or removing one would move the data of the others. Set a `name:` on these steps: on the
upgrade, the 1.x names from [Keep the state of unnamed stores](#keep-the-state-of-unnamed-stores), or the names after
the arrow in the error when the steps may start with new names. See
[Name Your Stores](reference/state-store-reference.md#name-your-stores) for the rules.

### Other effects of the new names

* Processors of operations with a store have new names, for example `myapp_count_clicks_count` instead of
  `myapp_step2`. They show in the topology log, and in the `operation_name` label of the `ksml_execution_time`
  metric of their functions (see [Metrics Reference](reference/metrics-reference.md)). Update dashboards and alerts
  that use them. This includes `groupBy` and `groupByKey`, because Kafka Streams names their repartition topic after
  them.
* Processors of `filter`, `filterNot` and `mapValues` (also `mapValue` and `transformValue`) have new names too. In
  1.x they were named like operations with a store (`myapp_step2`). Without a `store` they are now named after their
  step, like other operations: `myapp_pipelines_<pipeline>_via_step2_filter`. A `mapValues` shows as
  `transformValue`, like a `map` shows as `transformKeyValue`. With a `store` they are named like operations with a
  store.
* If topics are created by hand or need ACLs in your cluster, create the new changelog, repartition and subscription
  topics, or allow the application to create them, before the upgrade. KSML checks at startup that every internal
  topic name fits in 249 characters, also with the topic prefix of Axual Platform.
* Internal topics use the notation of their step. With a schema registry notation, such as Avro, the
  subject of an internal topic follows its name (`TopicNameStrategy` in Confluent, `TopicIdStrategy` in Apicurio),
  so the new and renamed internal topics need new subjects. When the application registers schemas itself, this
  happens with the first record. When auto-register is off, register these subjects before the upgrade, or the
  first record fails. Protobuf internal topics need no subject, see
  [Protobuf internal topics and stores do not use the registry](#protobuf-internal-topics-and-stores-do-not-use-the-registry).
* In the `ksml_record_e2e_latency_*` metrics, a step in a `branch` has the pipeline of the branch in the `pipeline`
  label, and the branch in a new `branch` label, as on the `ksml_execution_time` metric. Update dashboards and
  alerts that use the old value: `{pipeline="returns_branch_branch1"}` becomes
  `{pipeline="returns", branch="branch1"}`. A nested branch also has `branch_2`, `branch_3` and so on.

### Delete the old topics

Kafka Streams doesn't delete the internal topics of the old names. Once KSML 2.0.0 runs and you don't go back to
1.x, delete the topics of the names you didn't keep: the old changelog topics
(`<application.id>-KSTREAM-...-changelog`, and `<application.id>-step2-changelog` when the store set `logging: true` in
1.x), repartition topics
(`<application.id>-myapp_step2-repartition`, `<application.id>-myapp_step2-left-repartition`,
`<application.id>-KSTREAM-REPARTITION-...-repartition`) and foreign-key join topics
(`<application.id>-myapp_step2-subscription-...`). Compare the topics that start with the `application.id` with the
topology log of 2.0.0 and its generated names, for example:

```bash
kafka-topics.sh --bootstrap-server <broker> --list | grep '^<application.id>-'
kafka-topics.sh --bootstrap-server <broker> --delete --topic '<application.id>-KSTREAM-AGGREGATE-STATE-STORE-0000000003-changelog'
```

## Tombstones are handled like in Kafka Streams

A tombstone is a record with a key but no value. It means "delete this key". On the 1.x line, KSML did not give a tombstone to Kafka Streams as a `null`, for example on a `json` or `avro` topic, nor a `None` returned by a function. So Kafka Streams did not see a delete:

* `count` counted tombstones.
* `reduce` and `aggregate` called the function with `None`, which often stopped the application with a `TypeError`.
* A join between tables wrote data where it should write a delete.
* A join with a global table failed with a `NullPointerException` when the `mapper` returned `None`.

KSML 2.0.0 handles tombstones like Kafka Streams. This changes the result of some pipelines, without an error:

* `count`, `reduce` and `aggregate` skip a tombstone, so a `reducer` or `aggregator` is not called for it, and code in it that handles `None` does not run for a tombstone any more.
* On a table, `filter` and `filterNot` do not call the `predicate` for a tombstone. The delete is passed on.
* A function that returns `None` gives a tombstone. From a `reducer` or `aggregator`, it deletes the key from the store. As a value, a later `count`, `reduce` or `aggregate` skips it.
* `groupBy`, `groupByKey`, `count`, `reduce` and `aggregate` skip a record with a `null` key, like Kafka Streams. That is a `null` key read from a topic, of any key type, or from a `groupBy` mapper that returns `None`. A table, `toTable` and a `join` with a table skip it too, and a `leftJoin` with a table calls the `valueJoiner` with `None` for `value2`. Before, such a record could stop the application with a `NullPointerException`.
* A join between tables writes a tombstone when the joined row is deleted. Consumers of the output topic get these tombstones.

An empty key or value (zero bytes) is not a `null` key or a tombstone. With `json` (without a schema) or a union type, your functions get it as `None`, also after a step that uses an internal topic. But `groupByKey`, `count`, `reduce` and `aggregate` do not skip it. What KSML does with it:

* Passed on to a topic without a change: it stays empty. On 1.x it was written as a `null` key or a tombstone.
* On a table: the row stays, with the value `None`. On 1.x the row was removed. So a `join` with the table now calls the `valueJoiner` with `None` for `value2`.
* After a `convertValue` to another type, like `string` or `avro`: it is a tombstone.
* Returned by a function, like a `groupBy` mapper: it is `None`, so a `null` key or a tombstone.

[Tombstones and `None`](reference/function-reference.md#tombstones-and-none) and [Tombstones in joins](reference/operation-reference.md#tombstones-in-joins) list the details.

What you need to do:

* If a `reducer` or `aggregator` handles `None` to process deletes, handle the delete before the grouping instead. For example, a `mapValues` that returns `{"deleted": True}` for `None` turns the tombstone into a value that the `aggregator` gets.
* If a function returns `None` and a later step should still see the record, return a value instead.
* If a `groupBy` mapper returns `None` for some records, return a real key instead, or the records are skipped.
* If a pipeline writes a join between tables to a topic, check that the consumers of that topic accept tombstones.
* If a pipeline passes on empty `json` or union keys or values to a topic, check that the consumers accept them. They got `null` keys or tombstones before.
* If a `json` or union table can get empty values, check that functions that read the table, like a `valueJoiner`, accept `None`.
* State built by 1.x is not recomputed: counts that include tombstones and joined rows that were not deleted stay as they are. If they must be correct, reset the application and process the input again.

## Python dicts no longer have `@type` and `@schema`

In KSML 1.x, a dict made from a struct, such as an Avro record, had two extra keys: `@type` (the schema name) and `@schema` (the full schema). Release 1.2.0 deprecated them. Since 1.2.0, KSML ignores both keys when a dict comes back. In 1.1 and older, they could choose the schema of a returned dict.

In KSML 2.0.0, a dict holds only the fields of the struct, except for a dict of a Protobuf message, which has `@descriptor` and sometimes `@unknown` (see [Fields that the .proto does not have](reference/data-and-formats-reference.md#fields-that-the-proto-does-not-have)). This applies to record keys and values, metadata, and store keys and values, such as window store keys. Python code that deletes the keys now raises `KeyError: '@type'`. With the default error handling, KSML stops at the first record that reaches this code.

What you need to do: remove the code that deletes, reads or sets `@type` or `@schema`.

```python
# Before (KSML 1.x)
sensordata = value1
del sensordata["@type"]
del sensordata["@schema"]

# After (KSML 2.0.0)
sensordata = value1
```

If the same code must also run on 1.x, use `value.pop("@type", None)` and `value.pop("@schema", None)`, which do not fail when the key is missing.

A key called `@type` or `@schema` that your code adds to a dict is now an ordinary field, so for example a `json` value gets it on the topic. KSML 1.x removed these keys, but 2.0.0 keeps them and logs nothing, so only a consumer of the topic notices the extra field, for example one with a strict JSON schema. To choose the type of the output, set the `resultType` of the function.

## `bytes` values are Python `bytes`

Breaking change. A `bytes` value now reaches Python as a `bytes` object, for every format: a `bytes` stream, a `bytes` field of Protobuf, Avro or JSON Schema, a header value that is not text, and the value of a `bytes` store. In 1.x it was a list of ints. `hashlib`, `base64` and `.decode()` now work on the value as it comes, and large values are much faster, because KSML builds the value in one step.

Code that treats the value as a list must change:

```python
# Before (KSML 1.x)
if isinstance(value, list):
    value[0] = 1

# After (KSML 2.0.0): bytes can not be changed, so copy them first
if isinstance(value, bytes):
    value = bytearray(value)
    value[0] = 1
```

A function can return `bytes`, a `bytearray` or a list of numbers from 0 to 255 for a `bytes` value. Any other value fails, also a number from -128 to -1, which 1.x took as a signed byte. The same rule holds for `put` on a `bytes` store. `str(value)` and log lines show the value in the `b'...'` form now. `json.dumps` fails on a `bytes` value, also inside a dict, so convert the value first, for example with `base64.b64encode(value).decode()`.

A `bytes` value that a function returns for a `json` topic, also inside a dict, is now written as base64 text, for example `"AH+A/w=="`. In 1.x it was a JSON array of numbers. A function that returns a `bytes` value with `resultType: '[int]'` now fails. In both cases, return `list(value)` to keep the 1.x result.

## Values inside a returned dict or list

Breaking change. KSML now converts each value inside a dict or a list that a Python function returns by its Python type, for every format. A value that is not `None`, a `bool`, a number, a string, `bytes`, a `bytearray`, a dict, a list or a tuple fails the record with an error such as `Can not convert Python value of type Foo`. In 1.x these values gave odd results:

* An object of a Python class became a dict of its attributes and its methods, and each method became an empty dict, for example `{"x": 1, "total": {}}`.
* A `set` became a dict with the names of its methods, not its items.
* A `datetime` stopped the function with a `StackOverflowError`.

Convert such a value before you return it, for example with `vars(obj)` for an object, `sorted(tags)` for a set, and `at.isoformat()` for a `datetime`.

A dict key that is not a string becomes text. A `None` key becomes `"null"`, where 1.x failed with a `NullPointerException`, and the tuple key `(1, 2)` becomes `"[1, 2]"`, where 1.x wrote `"(1, 2)"`. Use string keys if you need other text.

## Avro logical types

KSML now understands Avro logical types (`uuid`, `decimal`, `date`, `time-millis`, `time-micros`,
`timestamp-millis`, `timestamp-micros`, `local-timestamp-millis`, `local-timestamp-micros`). It keeps
the logical type when it reads and writes a record. One of these changes what your Python code sees.

### A decimal is now a string

An Avro `decimal` used to arrive in Python as raw bytes, because KSML treated it as its base `bytes`
type. It is now a string holding the exact number.

```python
# Before (KSML 1.x): amount was bytes, and you had to decode it yourself
amount = value["amount"]          # b'\x30\x39'

# After (KSML 2.0.0): amount is the number as text
amount = value["amount"]          # "123.45"
```

What you need to do: if a Python function reads a `decimal` field, treat it as a string. Use
`float(value["amount"])` or Python's `decimal.Decimal` when you need to calculate with it. When you
write the field, write a string such as `"123.45"`.

### Values are checked against their logical type

KSML checks that a value fits its logical type, for example that a `uuid` is a real UUID and that a
`time-millis` is between `0` and `86399999`.

Writing an invalid value fails, which points at the mistake in your own pipeline. Reading an invalid
value only writes a warning to the log and passes the value on. That is on purpose: a bad record in a
topic comes from another system, and the default consume error handler is `stopOnFail`, so failing
there would stop your application because of someone else's data.

What you need to do: nothing to upgrade, but watch the log for these warnings after you upgrade.

### Decimal precision may grow, scale may not change

Two versions of a schema whose `decimal` differs only in precision are compatible, as long as the
scale is the same and the precision grows. Narrowing the precision or changing the scale is rejected,
because both can lose digits.

### Limits

* Only a `bytes`-backed decimal is supported. A `fixed`-backed decimal is treated as a plain `fixed`
  and reaches Python as bytes.
* Logical types come from the schema, so they work when the schema is loaded from a `.avsc` file or
  from the schema registry. An inline KSML schema cannot express one.

## Repartition topics after a key change are shared

In this section and the three after it, *key operations* are `selectKey`, `transformKey`, `mapKey`, `map` and `flatMap`, and their long names. `convertKey`, `convertKeyValue` and `toStream` with a `mapper` also change the key, but KSML 1.x already built them so that Kafka Streams saw the key change. All four sections are about `topology.optimization: all`, the default of the runner. With `topology.optimization: none`, nothing changes.

A `groupByKey` or a join after a key change needs a repartition topic, so that all records with the same new key are in the same partition. Kafka Streams gives all steps after one key change a single repartition topic. It only does that for steps that it knows change the key.

KSML 1.x built its key operations so that Kafka Streams did not see the key change. Two aggregations after one `selectKey` got two repartition topics, and each record was written twice. KSML 2.0.0 builds them so that Kafka Streams sees the key change, so these aggregations share one repartition topic, as in Kafka Streams. A key operation whose function uses stores gets a pass-through step named `<step>-key` after it, which shows Kafka Streams the key change.

What changes for a running application:

* Kafka Streams keeps the repartition topic of the first step and stops reading the others. Records that are still unread in those topics are lost.
* The sub-topologies and tasks get other numbers, so Kafka Streams rebuilds local state from the changelog topics after the upgrade. This takes time for large stores. The changelog topics keep their names.
* KSML warns on every start about the repartition topics that no step reads anymore, and on the first start stops when they still have records that 1.x did not read. You can delete them, see [Delete the old topics](#delete-the-old-topics).

What you need to do: wait until the application has no consumer lag before you stop it for the upgrade, for example by stopping the producers first. This also protects the records of the steps that move, see the next sections. KSML checks this lag on the first start.

## Steps with a store after a key change move behind the repartition topic

Kafka Streams puts the repartition topic directly after the step that changes the key. The steps between a key operation and the `groupByKey` or join then run after the repartition topic, as in Kafka Streams. This includes `filter`, `peek` and steps whose function uses a store. The results are the same, but a `filter` now runs after the topic, so the records it drops are still written to it. For a `filter` that drops many records, add a `repartition` step directly after it: the `filter` then runs before that topic, and only the records it keeps are written. Records that are still in the repartition topic at the upgrade already went through these steps in 1.x, and 2.0.0 runs them through these steps again, so wait for no consumer lag as above.

For a step with a store, this also changes which records its store sees. In 1.x the step ran before the repartition topic, on records that were still partitioned by the old key. The state of one new key could then be spread over several partitions. For example, a running total per user was split into parts. In 2.0.0 the step runs after the repartition topic, where all records of a key are in one partition, so its state is correct from now on.

The state that 1.x wrote is still in the old partitions. KSML can not move it, because a store holds results, not the records that made them. Kafka Streams would restore it from the changelog topic into the moved store, in the wrong partitions, without an error. The changelog topic keeps its name, so this would also happen with an empty state directory, for example on a new instance, or with the KSML Helm chart when `store.spec` is not set (the default). So on the first start, KSML checks the changelog topic of each store whose step moved, and its local files, and stops when they have 1.x state. The message names the store, its step and the repartition topic it now runs behind or in front of. Choose what to do with the state in the table below, then start again.

After `convertKey`, `convertKeyValue` and `toStream` with a `mapper`, the steps already ran after the repartition topic in 1.x, and nothing changes for them. In two cases a step with a store after such a key change moves anyway:

* A key operation follows before the `groupByKey` or join. The repartition topic now comes after that key operation. A step with a store between the two key changes, also the key operation itself, now runs before the topic. A step with a store after them runs behind it, on records partitioned by the later key.
* A `transformValue` or `flatMapValues` without stores is between the key change and the `groupByKey` or join. Kafka Streams now sees that it changes the value, so it keeps the repartition topic directly before the `groupByKey` or join, and the steps with a store run before it. See [Value steps after `convertKey` stay before the repartition topic](#value-steps-after-convertkey-stay-before-the-repartition-topic).

A `convertValue` was a value change in 1.x too, so after it nothing changes.

What you need to do: before the upgrade, look for steps with a store between a key change and a `groupByKey` or join, and choose one of these for each of their stores.

| Situation | What to do | Result |
|---|---|---|
| History does not matter, or the store fills itself again (a cache, the last value of a key) | Delete the state of the store: its changelog topic `<application.id>-<store>-changelog`, and its local directory in each task | The store starts empty, in the right partitions |
| The state must be complete, such as a total since the start | Reset the application with the Kafka Streams application reset tool (`kafka-streams-application-reset`), with the input topics from the earliest offset, and start 2.0.0 | The input is processed again, and the state is correct for the first time. The input topics must still have all records, and the output topics get the results again |
| You can not change the state now, or the input topic has one partition, so the 1.x state is already in the right place | Set `topology.optimization: reuse.ktable.source.topics,single.store.self.join` in the `kafka` section of the runner configuration, but first read the notes below | The steps keep their 1.x place, with one repartition topic per step, and the store keeps its 1.x behavior |

Notes on the last row:

* The setting turns off only `merge.repartition.topics`, the optimization that moves steps. Do not use `none`: it also turns off the other optimizations, and then tables need a `store`.
* Do not use the setting when the application also has a step with a store after `convertKey`, `convertKeyValue` or `toStream` with a `mapper`, before a `groupByKey` or join. KSML 1.x ran that step behind the repartition topic, and the setting moves it before the topic, so its store would read its 1.x state from the wrong partitions. KSML does not check this.
* If you switch back to `topology.optimization: all` later, stop the application and reset it first, as Kafka Streams requires when you turn on optimization for an existing application ([Optimizing Kafka Streams topologies](https://docs.confluent.io/platform/current/streams/developer-guide/optimizing-streams.html)). KSML does not check this switch.

## Value steps after `convertKey` stay before the repartition topic

In 1.x, Kafka Streams moved a `transformValue` or `flatMapValues` between `convertKey` and the step that repartitions, such as `groupByKey`, behind the repartition topic, because it does not see that these steps change the value ([KAFKA-19668](https://issues.apache.org/jira/browse/KAFKA-19668)). When the step changed the value type, KSML failed with a `ClassCastException` on the repartition topic.

KSML 2.0.0 builds these steps with the Kafka Streams `mapValues` and `flatMapValues` when the function uses no state stores, so they run before the repartition topic again. A step whose function uses stores still runs behind it, see the next section. But when a `transformValue` or `flatMapValues` without stores is between `convertKey` and the `groupByKey` or join, all steps there run before the repartition topic, also the steps with a store. Their 1.x state is then in the wrong partitions, see [Steps with a store after a key change move behind the repartition topic](#steps-with-a-store-after-a-key-change-move-behind-the-repartition-topic).

What you need to do: if such a pipeline ran on 1.x, because its step kept the value type, wait until the application has no consumer lag before you stop it. Records that are still in the repartition topic were written before the step, and 2.0.0 no longer runs the step after the topic. KSML checks this lag on the first start.

## Value steps with a store that change the value type need a `repartition` step

Kafka Streams moves a `transformValue` or `flatMapValues` whose function uses stores behind the repartition topic of a later `groupByKey` or join, because it does not see that the step changes the value ([KAFKA-19668](https://issues.apache.org/jira/browse/KAFKA-19668)). When the step changes the value type, the repartition topic gets the values from before the step, written with the serde of the new type. The application stops on the first such record, and again after every restart, with an error like this:

```text
StreamsException: ClassCastException while producing data to topic <application.id>-<step>-repartition.
The value serializer ... is not compatible to the actual value type: ...
```

Plain Kafka Streams fails in the same way. After `convertKey` and `convertKeyValue` this also happened in 1.x. After a key operation it is new in 2.0.0: 1.x built key operations so that Kafka Streams did not see the key change, and the step ran before the repartition topic. A step that keeps the value type is moved too, but works.

What you need to do: add a `repartition` step directly before the step. The step then runs behind that topic, on records partitioned by the new key, and the topic gets the values with their own serde:

```yaml
- type: selectKey
  mapper:
    resultType: string
    expression: value["user"]
- type: repartition            # added
  name: by_user
- type: transformValue         # uses a store, json -> string
  mapper:
    resultType: string
    code: last_order.put(key, value)
    expression: str(value["amount"])
    stores:
      - last_order
- type: groupByKey
```

The store moves behind the new topic, so after a key operation its 1.x state is in the old partitions. Handle that state as in the table of [Steps with a store after a key change move behind the repartition topic](#steps-with-a-store-after-a-key-change-move-behind-the-repartition-topic). To keep the 1.x placement of the step instead, set `topology.optimization: reuse.ktable.source.topics,single.store.self.join`, but first read the notes below that table.

## Kafka Streams error handlers

For pipeline authors who write KSML YAML, there is nothing to change here.

KSML did move off the Kafka Streams handler methods that 4.x deprecated. If you implement your own Kafka Streams error handler against the KSML libraries, `handle` became `handleError`, and the enum results were replaced by `Response.resume()`, `Response.fail()` and `Response.retry()`.

## Kafka 4.4

KSML 2.0.0 upgrades Kafka Streams and the Kafka clients from 4.3 (used by KSML 1.3.x) to 4.4.0. For pipeline authors, there is nothing to change.

Three function types get a new parameter:

* A `streamPartitioner` gets the record headers in `headers`. Its parameters are now `topic`, `key`, `value`, `headers` and `numPartitions`, in the order that Kafka Streams uses.
* A `valueJoiner` in a join with a globalTable gets the key that the `mapper` returned in `mappedKey`. This parameter is optional and comes last, so `key`, `value1` and `value2` keep their position.
* A `foreignKeyExtractor` gets the key of the input table record in `key`. This parameter is optional and comes last, so `value` keeps its position.

Existing functions work without changes, with three exceptions:

* If such a function uses a global variable called `headers`, `mappedKey` or `key`, for example from `globalCode`, rename that variable. The new parameter hides it, and `global headers` in the function code fails at startup.
* If a `foreignKeyExtractor` declares its own parameter called `key`, rename it. KSML now fills it with the record key instead of its default.
* If Python code calls a `streamPartitioner` function by position, for example `my_partitioner(topic, key, value, 4)`, pass `headers` before `numPartitions`, or call the function by name. A `generic` function with only `topic`, `key`, `value` and `numPartitions` still works as a partitioner.

## Python 3.13 and C extension modules

KSML 2.0.0 runs on GraalVM 25.6.5.1. Your Python code now runs on Python 3.13 instead of 3.12. Python 3.13 removed some old modules, for example `cgi`, `telnetlib`, `imghdr` and `pipes`. Check your Python code and your `modulePath` modules for them.

With `allowNativeAccess: true`, only one Python context in a KSML process can load C extension modules, such as `ctypes`, `sqlite3` and `termios`. Before, `ctypes` worked in every context. KSML creates one context for the pipelines and one for the producers of each definition file, so even one file with both can hit this limit. See [Python Context Configuration](reference/configuration-reference.md#python-context-configuration).

With the default `allowNativeAccess: false`, nothing changes: C extension modules stay blocked.

## Protobuf and Wire

Protobuf was upgraded to the 4.x line and Wire to the 7.x line. For the changes that affect pipelines, see [Protobuf records are read with the local schema](#protobuf-records-are-read-with-the-local-schema) and the sections after it.

## Jackson 3 (only if you extend KSML in Java)

If you only write KSML definitions and runner config, you can skip this section.

If you have Java code that depends on the KSML data libraries, KSML moved from Jackson 2 to Jackson 3. The main package root changed:

* `com.fasterxml.jackson.core`, `com.fasterxml.jackson.databind` and the dataformat packages moved to `tools.jackson.*`.
* Jackson annotations stay under `com.fasterxml.jackson.annotation`, so your annotated model classes do not need to change.

Update your imports and rebuild against the KSML 2.0.0 libraries.
