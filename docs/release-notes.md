# Release Notes

## Releases

* [Release Notes](#release-notes)
    * [Releases](#releases)
        * [2.0.0 (unreleased)](#200-unreleased)
        * [1.3.0 (2026-06-23)](#130-2026-06-23)
        * [1.2.1 (2026-05-08)](#121-2026-05-08)
        * [1.2.0 (2026-03-25)](#120-2026-03-25)
        * [1.1.0 (2025-09-18)](#110-2025-09-18)
        * [1.0.8 (2025-06-20)](#108-2025-06-20)
        * [1.0.7 (2025-06-09)](#107-2025-06-09)
        * [1.0.6 (2025-03-24)](#106-2025-03-24)
        * [1.0.5 (2025-01-14)](#105-2025-01-14)
        * [1.0.4 (2024-11-22)](#104-2024-11-22)
        * [1.0.3 (2024-10-18)](#103-2024-10-18)
        * [1.0.2 (2024-09-20)](#102-2024-09-20)
        * [1.0.1 (2024-07-17)](#101-2024-07-17)
        * [1.0.0 (2024-06-28)](#100-2024-06-28)
        * [0.8.0 (2024-03-08)](#080-2024-03-08)
        * [0.9.1 (2024-06-21)](#091-2024-06-21)
        * [0.9.0 (2024-06-05)](#090-2024-06-05)
        * [0.2.2 (2024-01-30)](#022-2024-01-30)
        * [0.2.1 (2023-12-20)](#021-2023-12-20)
        * [0.2.0 (2023-12-07)](#020-2023-12-07)
        * [0.1.0 (2023-03-15)](#010-2023-03-15)
        * [0.0.4 (2022-12-02)](#004-2022-12-02)
        * [0.0.3 (2021-07-30)](#003-2021-07-30)
        * [0.0.2 (2021-06-28)](#002-2021-06-28)
        * [0.0.1 (2021-04-30)](#001-2021-04-30)

## 2.0.0 (unreleased)

Major dependency upgrades. This release moves KSML to Jackson 3, Apicurio Registry 3 and the matching Avro, Protobuf, Wire and Confluent versions, and upgrades Kafka from 4.3 to 4.4.0. Some changes below are breaking, so please read the [Upgrading to 2.0.0](migration-to-2.0.0.md) guide before you upgrade.

* Upgraded to Jackson 3 (the `tools.jackson` packages) across all modules.
* Upgraded to Apicurio Registry 3. Breaking change: the basic-auth config keys were renamed. Use `apicurio.registry.auth.username` and `apicurio.registry.auth.password` instead of the old `apicurio.auth.username` and `apicurio.auth.password`. KSML now fails at startup with a clear error if the old keys are still present, so it never silently drops your credentials.
* Breaking change: Apicurio registry URLs must now use the v3 endpoint (`/apis/registry/v3`). The v2 endpoint is no longer supported.
* Breaking change: `apicurio.registry.auto-register.if-exists` no longer accepts `RETURN`. Use one of `FAIL`, `CREATE_VERSION` or `FIND_OR_CREATE_VERSION`.
* The Apicurio notations (`apicurio_avro`, `apicurio_jsonschema`, `apicurio_protobuf`) keep the same on-wire format as 1.x. KSML still pins the serde options explicitly (updated to the Apicurio v3 config keys) rather than depending on the Apicurio v3 defaults, so the schema id stays a 4-byte content id in the payload with no Kafka headers. Verified on 2.0.0 for all three notations. No topic reprocessing is needed, except for Protobuf internal topics and stores, see [Upgrading to 2.0.0](migration-to-2.0.0.md#protobuf-internal-topics-and-stores-do-not-use-the-registry).
* Breaking change: KSML refuses `apicurio.registry.headers.enabled: true`, an 8-byte id handler and a `use-id` other than `contentId` at startup for `apicurio_avro`, `apicurio_jsonschema` and `apicurio_protobuf`. KSML reads and writes the Apicurio schema id only in the record value. Remove the setting. A record without the magic byte, or with an Apicurio id header, fails with an error that names the producer settings to change. See [Upgrading to 2.0.0](migration-to-2.0.0.md#apicurio-schema-ids-are-read-from-the-record-value).
* `apicurio_protobuf` has the setting `wireFormat: confluent`: the records have the message indexes of the Confluent format after the content id, instead of the Apicurio message name. Confluent clients can read them through the Confluent API of Apicurio (without legacy-id mode), and a nested message can be written. See [Configuration reference](reference/configuration-reference.md).
* The KSML runner has the notation type `confluent_protobuf`.
* The Apicurio notations support mutual TLS to the registry with the Apicurio `apicurio.registry.tls.keystore.*` settings, or `apicurio.registry.tls.client-certificate` and `apicurio.registry.tls.client-key` for PEM. See [Upgrading to 2.0.0](migration-to-2.0.0.md#tls-and-mutual-tls-settings). The `apicurio_jsonschema` and `apicurio_protobuf` notations now create their registry client at startup, like `apicurio_avro`, so incomplete key store settings fail at startup.
* Runner config validation is strict again: an unknown or misspelled key in `ksml-runner.yaml` fails at startup instead of being silently ignored (Jackson 3 changed this default, so KSML re-enables the strict check).
* Upgraded Kafka Streams and the Kafka clients from 4.3 to 4.4.0.
* Breaking change: upgraded GraalVM from 25.0.2 to 25.6.5.1 (OpenJDK 25.0.5.1). Python code now runs on Python 3.13 instead of 3.12, and some old Python modules are gone. See [Upgrading to 2.0.0](migration-to-2.0.0.md).
* Breaking change: with `allowNativeAccess: true`, only one Python context in a KSML process can load C extension modules such as `ctypes`. See [Upgrading to 2.0.0](migration-to-2.0.0.md).
* Moved off the deprecated Kafka Streams error-handler, admin, stream partitioner and globalTable join APIs.
* A `streamPartitioner` function now gets the record headers in a new `headers` parameter, before `numPartitions`, in the order that Kafka Streams uses.
* In a join with a globalTable, the `valueJoiner` now gets the key that the `mapper` returned in a new `mappedKey` parameter. `key` is still the key of the stream record.
* Upgraded Protobuf and Wire to their 4.x and 7.x major versions.
* Added first-class support for Avro logical types (`uuid`, `decimal`, `date`, `time-millis`, `time-micros`, `timestamp-millis`, `timestamp-micros`, `local-timestamp-millis`, `local-timestamp-micros`). KSML keeps the logical type on read and write. See [issue #415](https://github.com/Axual/ksml/issues/415) and [issue #583](https://github.com/Axual/ksml/issues/583).
* Breaking change: an Avro `decimal` field is now a string in KSML, for example `"123.45"`, where it used to be raw bytes. Python code that treated the field as bytes must be updated. See [Upgrading to 2.0.0](migration-to-2.0.0.md).
* KSML checks a value against its logical type. Writing an invalid value fails; reading one is logged as a warning and passed through, so a bad record in an upstream topic does not stop your application.
* An Avro `decimal` may grow its precision between schema versions as long as the scale stays the same. Narrowing the precision or changing the scale is rejected.
* JSON Schema now reads the `format: uuid` string format as a `uuid` logical type and keeps it on read and write.
* Fixed `partitioner` and `otherPartitioner` in a foreign-key `join` and `leftJoin` between tables. `otherPartitioner` was ignored when `partitioner` was not set, and setting only `partitioner` failed with "Invoker: function can not be null".
* `cogroup` can now combine more than one grouped stream. A new optional `stream` field on `cogroup` adds a grouped stream that an earlier pipeline saved with `as`, each with its own aggregator. See [issue #728](https://github.com/Axual/ksml/issues/728).
* `join`, `leftJoin`, `outerJoin` and `merge` can now use the result of an earlier pipeline, saved with `as`, as the `stream` or `table` to join or merge with. See [issue #286](https://github.com/Axual/ksml/issues/286).
* Breaking change: an `as` name can no longer be the same as a name under `streams`, `tables` or `globalTables`. KSML now stops with a parse error. Before, a `from` with that name silently got the saved result instead of the defined stream or table. A pipeline without a sink, whose result is saved under the pipeline name, only logs a warning for such a name. See [Upgrading to 2.0.0](migration-to-2.0.0.md).
* Fixed `toTable` without a `store` after a step like `filter`. A later join with that table failed at startup with "Failed to initialize value serdes".
* Fixed a foreign-key `join` and `leftJoin` between tables: a correct `foreignKeyExtractor` was rejected, and tables with different key types failed.
* A `foreignKeyExtractor` can now read the record key, in a new optional `key` parameter after `value`. Use it when the foreign key is in the record key. See [foreignKeyExtractor](reference/function-reference.md#foreignkeyextractor) and [Upgrading to 2.0.0](migration-to-2.0.0.md).
* Breaking change: a `join` or `leftJoin` with `foreignKeyExtractor` now needs a table as input. Before, the extractor was silently ignored. See [Upgrading to 2.0.0](migration-to-2.0.0.md).
* Errors reported by KSML now keep their cause, so stack traces in the logs show "Caused by" sections. A parse error is logged once, not once for each parser level.
* Fixed `aggregate` after `cogroup` and `windowBySession`, which always failed at startup with "Merger is expected to take at least 3 parameters".
* Fixed: when Kafka Streams fails, for example after an error in a Python function, KSML now exits with code 1. Before, it kept running without processing, so Docker or Kubernetes did not restart it.
* Fixed: on SIGTERM, KSML now commits and closes Kafka Streams before it exits, so records are not processed twice after a restart. See [Stopping KSML](reference/configuration-reference.md#stopping-ksml).
* State store iterators now work in `for`, `list()` and `next()`. KSML closes them when all entries are read or when the KSML function returns (a helper function that it calls does not close them). `peekNextKey()` is new. See [State Store Reference](reference/state-store-reference.md#reading-many-entries-with-iterators).
* Breaking change: a store iterator can not be used after the function that created it returned, for example from a global. This now raises an error. See [Upgrading to 2.0.0](migration-to-2.0.0.md).
* Breaking change for Java code that extends KSML: `KeyValueIteratorProxy` and `WindowStoreIteratorProxy` are removed. Use `StoreIteratorProxy`, which wraps every store iterator. See [Upgrading to 2.0.0](migration-to-2.0.0.md).
* Key-value stores have the methods `range`, `reverseRange`, `reverseAll`, `prefixScan` and `putAll` in Python again. They were missing since 1.2.0. `putAll` and `prefixScan` raise `TypeError` or `ValueError` for a bad argument, so `except Exception` catches it.
* Timestamped key-value stores have the full key-value API in Python, plus `*WithTimestamp` methods that also return the timestamp. The store of a windowed aggregation has the full window store API, plus `*WithTimestamp` methods. See [Timestamped Key-Value Stores](reference/state-store-reference.md#timestamped-key-value-stores).
* Breaking change: on a timestamped key-value store (`timestamped: true`, and the stores of `count`, `aggregate`, `reduce` and non-versioned tables), `get`, `delete` and `putIfAbsent` return only the value, as on a plain key-value store, and the new `*WithTimestamp` methods return the timestamp. See [Upgrading to 2.0.0](migration-to-2.0.0.md#timestamped-stores-return-the-value).
* Breaking change: on the store of a windowed aggregation, `fetch(key, time)` returns only the value, as on a plain window store, and the new `*WithTimestamp` methods return the timestamp. See [Upgrading to 2.0.0](migration-to-2.0.0.md#timestamped-stores-return-the-value).
* Breaking change for Java code that extends KSML: subclasses of `OperationProcessor` and `FixedKeyOperationProcessor` implement `processRecord` instead of `process`, the `TimestampedKeyValueStoreProxy` and `TimestampedWindowStoreProxy` constructors take a `LongSupplier` for the record timestamp, and `StateStoreDefinition.caching()` returns a `Boolean`, which is `null` when the definition does not set `caching`. The `TopologyBuildContext` constructor, and `StoreUtil.getStoreBuilder`, `StoreUtil.materialize` and `StoreUtil.validatedWindowStore`, take a `headersStoreFormat` flag, the `TopologyBuildContext` constructor also a `mergesRepartitionTopics` flag, and `streamJoinedOf` moved from `BaseOperation` to `DualStoreOperation` and takes the `TopologyBuildContext` first and the join type (`DualStoreOperation.StreamJoinType`) last. The old signatures are removed, so that one topology can't mix store formats; only the `TopologyGenerator` constructors without the flag stay, for the `DEFAULT` store format. `TimestampedWindowStoreProxy.put(key, ValueAndTimestamp, windowStart)` is removed: a call that still passes a `ValueAndTimestamp` compiles, but stores it inside another `ValueAndTimestamp`. See [Upgrading to 2.0.0](migration-to-2.0.0.md).
* Python store methods convert keys and values to the store's `keyType` and `valueType`, so a Python `int` works on a store declared with `keyType: long` or `valueType: long`. Before, a small int failed on such a store with an error that Python could not catch. A value of another kind, such as a `float` on a `long` store, raises `TypeError`, and an int out of range raises `ValueError`. The same applies to stores in the `assert` blocks of the KSML test runner. See [Keys and Values](reference/state-store-reference.md#keys-and-values).
* Fixed session store `put` and `remove` in Python: a session key with times in the int range was silently ignored, and a session with one record (`start` equal to `end`) could not be written or removed. Breaking change: a session key that is not valid now raises `TypeError` or `ValueError` instead of being ignored. See [Upgrading to 2.0.0](migration-to-2.0.0.md#session-store-keys-are-checked).
* Breaking change: declared state stores get the Kafka Streams defaults: persistent, timestamped and with a changelog topic. Caching is on when an operation materializes the store, and off when Python functions use it. An explicit `false` is kept. Stop all 1.x instances before you start 2.0.0: a rolling upgrade gets stuck, because 1.x does not create the new changelog topics. Then wait until the consumer group has no members: with static membership (`group.instance.id`, which the KSML Helm chart sets), an instance that comes back sooner is stuck too. See [Upgrading to 2.0.0](migration-to-2.0.0.md#declared-stores-use-the-kafka-streams-defaults).
* Window stores under `stores` are timestamped unless they set `timestamped: false`. On the first start, KSML rebuilds the KSML 1.x local state of a store with `timestamped: true` and `logging: true` once from the changelog. See [Upgrading to 2.0.0](migration-to-2.0.0.md#declared-stores-use-the-kafka-streams-defaults).
* Breaking change: on the first start, KSML stops and changes nothing when KSML 1.x left local state that this version would lose, for example a persistent store that leaves out `logging`. The error names each store and what to set. See [Upgrading to 2.0.0](migration-to-2.0.0.md#declared-stores-use-the-kafka-streams-defaults).
* Breaking change: a store with `versioned: true` but without `persistent: true` was an in-memory key-value store, and is now a versioned store. Python `get`, `put` and `delete` on it change, and so do stream-table joins on a table with it. With `persistent: false` it stays an in-memory store that is not versioned, and KSML logs a warning. See [Upgrading to 2.0.0](migration-to-2.0.0.md#declared-stores-use-the-kafka-streams-defaults).
* Fixed: a stateful step without a store name lost its state, or took over the state of another pipeline, when a pipeline was added, removed or reordered. KSML now names stores, internal topics and the processors of operations with a store after the namespace, the pipeline and the operation (`myapp_count_clicks_count`), not with a counter over the whole topology, and logs every name it generated at startup. See [Store Names](reference/state-store-reference.md#store-names).
* Breaking change: because of this, stores and internal topics without a name get new names once, and unnamed stores start empty unless you give them their 1.x names. On the first start, KSML stops when it finds 1.x state that no step uses, and on every start it warns about internal topics that no step uses. Dashboards that use the `operation_name` of an operation with a store need the new name. See [Upgrading to 2.0.0](migration-to-2.0.0.md#stores-and-internal-topics-without-a-name-get-new-names).
* Breaking change: on the first start, KSML checks that KSML 1.x stopped (the consumer group has no members), that the changelog topics and local files of stores whose step moved behind or in front of a repartition topic have no 1.x state, and that the repartition topics at risk have no records that 1.x did not read. It stops and changes nothing when a check fails, and names what to do. KSML lists the topics on every start, and stops when it can't list them, also with `allowUnusedKsml1State: true`. All startup checks together take at most 90 seconds after the JVM started. See [Upgrading to 2.0.0](migration-to-2.0.0.md#ksml-checks-the-upgrade-on-the-first-start).
* New runner setting `ksml.skipMigrationChecks` (default false): skips the checks of the first 2.0 start and writes the marker, for an application that was drained and cleaned up by hand. The Helm chart has it as `ksmlRunnerConfig.skipMigrationChecks`. See [Skip the checks](migration-to-2.0.0.md#skip-the-checks).
* New runner setting `ksml.startupChecksTimeoutSeconds` (default 90): the time from the start of KSML to the end of the startup checks. The checks always get at least 30 seconds. The Helm chart has it as `ksmlRunnerConfig.startupChecksTimeoutSeconds`.
* Every application gets the compacted topic `<application.id>-ksml-state`, which KSML creates on the first start that passes the checks. KSML writes the marker of the upgrade to it, so later starts skip the checks. The application needs the rights Create, Read and Write on it. See [The state topic](migration-to-2.0.0.md#the-state-topic).
* The `store` of `aggregate`, and `thisStore` and `otherStore` of a stream-stream `join`, `leftJoin` and `outerJoin`, are now optional, as in Kafka Streams. Without them, Kafka Streams builds the stores with the size and retention of the windows, named after the operation like the stores of `count` and `reduce`. See [Store Names](reference/state-store-reference.md#store-names).
* Breaking change: KSML stops at startup when a name would depend on the order of steps or pipelines, or is too long: two stateful steps of the same type without `name:` in a pipeline, a stateful step without `name:` in a branch, two steps with the same `name:` when one of them has a store, a `toTable` or foreign-key join without `store` whose table a later step reads (not the next one), or an internal topic name longer than 249 characters. The error names each step and what to set. See [Upgrading to 2.0.0](migration-to-2.0.0.md#stores-and-internal-topics-without-a-name-get-new-names).
* Fixed a versioned store without `segmentInterval`: it now uses the Kafka Streams default.
* `timestamped: true` on a session store logs a warning, because session stores are not timestamped.
* Declared state stores follow the Kafka Streams setting `dsl.store.format`. With `HEADERS`, persistent, timestamped (not versioned) key-value and window stores, and persistent session stores, can keep headers with each value. Python uses them with the same methods and results, and its writes store no headers. See [Store Format](reference/state-store-reference.md#store-format).
* Breaking change: the shared store of a stream-stream `leftJoin` or `outerJoin` now has a changelog topic, as in Kafka Streams, unless both join stores set `logging: false`. `logging: false` on a join store logs a warning when it has no effect: on a `join`, or on only one store of a `leftJoin` or `outerJoin`. See [Upgrading to 2.0.0](migration-to-2.0.0.md#declared-stores-use-the-kafka-streams-defaults).
* Helm chart: the `emptyDir` for the state stores, used when `store.spec` is not set and by a Job, is limited to `store.emptyDir.sizeLimit`, by default `1Gi` instead of `10Mi`. Declared stores are now persistent, and a few RocksDB stores went past `10Mi`, so Kubernetes evicted the pod. See [Upgrading to 2.0.0](migration-to-2.0.0.md#declared-stores-use-the-kafka-streams-defaults).
* The runner logs a warning when the `kafka` section sets `state.dir`. KSML always keeps Kafka Streams state in `ksml.storageDirectory` and ignores `state.dir`, as before.
* Breaking change: a source table without a `store` field is no longer materialized in a KSML state store. Kafka Streams materializes a source table only when a later operation needs the table's data, so KSML now does the same. A `filter`, `mapValues` or `toStream` on such a table now sends the same records as Kafka Streams: a tombstone for every update that does not match, also for a key that never matched (parity finding F16). Guard Python code after `toStream` against `None`. A table with a `store` still materializes in that store. When an operation such as a join needs the table, Kafka Streams materializes it in a persistent RocksDB store (1.x used an in-memory store); with the default `topology.optimization: all` it reuses the input topic as changelog, so no new topic is created. The `ksml-query` REST API can no longer read a table without a `store`; add a `store` and read it by the topic name. With `topology.optimization: none`, KSML does not start when a join or `groupBy` uses a table without a `store`, because the generated store name of such a table can change and lose its state; add a `store` to these tables. See [Upgrading to 2.0.0](migration-to-2.0.0.md#source-tables-are-only-materialized-when-they-have-a-store).
* Breaking change: tombstones are now handled like in Kafka Streams. `count`, `reduce` and `aggregate` skip them, a join between tables writes a delete, and a function that returns `None` gives a tombstone. An empty `json` or union key or value is now written as empty bytes, not as a `null` key or a tombstone. See [Upgrading to 2.0.0](migration-to-2.0.0.md#tombstones-are-handled-like-in-kafka-streams).
* KSML now ships the `ksml` Python module and loads it into every Python context, so `from ksml import KeyValueStore` works without copying `ksml.py` into the `pythonModulePath`. A `ksml.py` in the module path is no longer loaded at runtime; keep a copy only for code completion in your IDE, and write it with the new runner option `--python-module`, so it matches your KSML version. See [Editing Python Code](getting-started/editing-python-code.md#editor-support-with-the-ksml-module).
* `log` and `metrics` are now available in all Python code: in helper functions in `globalCode`, in your own modules (also as `from ksml import log, metrics`), and in code outside functions. `log` logs under the name of the KSML function that is running, so a helper function now logs under the name of the function that calls it, not under its own name. See [Editing Python Code](getting-started/editing-python-code.md#using-ksml-runtime-objects-in-modules).
* Store iterators, such as the result of `store.all()`, now work in a `with` block, which closes the iterator at the end of the block. Before, `with store.all() as entries:` failed, and only `contextlib.closing()` worked. See [State Store Reference](reference/state-store-reference.md).
* New `punctuate` operation and `punctuator` function type. A punctuator runs on a `wallClockTime` or `streamTime` schedule, like a Kafka Streams `Punctuator`, can use state stores, and emits records with `context.forward`, optionally with a timestamp, headers and `to` the name of an operation further down the pipeline. See [`punctuate`](reference/operation-reference.md#punctuate) and [punctuator](reference/function-reference.md#punctuator).
* A Python number that does not fit the expected type, such as `300` for a `byte`, now fails when KSML reads it, with the error `Python value 300 does not fit in expected type byte`. The old error text, such as `Value 300 exceeds BYTE range`, is no longer logged for Python values.
* The test runner now builds the topology with `topology.optimization: all`, the default of the runner. Before, it built without optimization, so a test could pass while the same definition failed or behaved differently in the runner, for example after a key change. See [Testing your pipeline](getting-started/testing-your-pipeline.md#how-it-works).
* The test runner has a new `advanceWallClockTime` field on produce blocks, to test wall-clock punctuations. See [Testing your pipeline](getting-started/testing-your-pipeline.md#produce-blocks).
* Breaking change: an unknown or misspelled field in a KSML definition now stops KSML at startup with an error that names the field. Before, it was silently ignored, so a typo like `loging: true` on a store quietly turned off the changelog topic. See [Upgrading to 2.0.0](migration-to-2.0.0.md#stricter-validation-of-runner-config-and-definitions).
* The language schema now lists the optional top-level fields `name`, `version` and `description` of a definition.
* A parse error in a KSML definition is now logged once, with what is wrong and where, for example `Error in input node processor->pipelines->copy_clicks->to: Unknown target topic "outptu"`. The last log line before KSML stops also gives the reason. Before, the error was logged several times, with the text of each parent node around it. A Python error found while loading a function now names the line in `globalCode`, `code` or `expression`, for example `SyntaxError: '[' was never closed, in line 1 of "expression": value["amount" > 1`, instead of a line number in code that KSML generates. Type errors found while building the topology, and Python errors while running, do not name the place yet.
* The Helm chart has a new `env` value to add environment variables to the KSML container, in both the StatefulSet and the Job.
* Fixed: a `branch` inside a branch, as shown in the [branching tutorial](tutorials/intermediate/branching.md#nested-branching), now works at any depth. Before, KSML failed at startup with a `NullPointerException`.
* Fixed: a record that KSML can not serialize, in a pipeline or in a producer, now follows `errorHandling.produce`. Before, KSML always stopped on it, also with `continueOnFail`. With `retryOnFail`, KSML stops on such a record, because a retry gives the same error. KSML also stops when the schema registry can not be reached, so it does not skip good records. See [Records that KSML can not write](reference/configuration-reference.md#records-that-ksml-can-not-write).
* Fixed: an error in a Python function or an operation in a pipeline, also in a `punctuator`, now follows `errorHandling.process`. Before, KSML always stopped on it, also with `continueOnFail`, and the `ProcessError` logger logged nothing. With `continueOnFail`, KSML still stops when the schema registry or the network fails, or when the `produce` handler chose to stop. See [Errors in functions and operations](reference/configuration-reference.md#errors-in-functions-and-operations).
* Fixed: a `repartition` step without `numberOfPartitions` and without `partitioner` failed at startup with "Please specify a key serde". It now uses the key and value types of the stream. Applications that ran this step with `default.key.serde` and `default.value.serde` get a new repartition topic, named after the operation like the other repartition topics, so stop the 1.x application once it has no lag. See [Upgrading to 2.0.0](migration-to-2.0.0.md).
* Breaking change: Python dicts made from structs, such as Avro records and window store keys, no longer have the `@type` and `@schema` keys that 1.2.0 deprecated. Code that deletes them raises `KeyError`, and a `@type` or `@schema` key that a function returns is now an ordinary field. See [Upgrading to 2.0.0](migration-to-2.0.0.md#python-dicts-no-longer-have-type-and-schema).
* Breaking change for Java code that extends KSML: `NativeDataObjectMapperWithSchema` is removed, and `PythonDataObjectMapper` has the constructors `PythonDataObjectMapper()` and `PythonDataObjectMapper(Context)` instead of the ones with a `boolean`. See [Upgrading to 2.0.0](migration-to-2.0.0.md).
* Fixed: two notation entries of the same type, for example two `apicurio_avro` entries with two schema registries, shared one schema cache, so one entry could get a schema of the other registry. Each notation entry now has its own schema cache.
* Breaking change for Java code that extends KSML: `ProtobufNotation` no longer extends `VendorNotation`, and a `NotationFactories.NotationFactory` of the runner now gets the entry name and the settings of the notation entry.
* Breaking change: a stream with a Protobuf type and a local `.proto` schema is now read by KSML itself, with the message of that schema, and a read calls the schema registry only once per schema id, to check the schema of the producer. With `apicurio_protobuf`, a record without the magic byte and the 4-byte content id in the record (for example with the id in a Kafka header, or an 8-byte id), or, with the default `writerSchemaCheck: fail`, with another message name than the stream's message, now fails. KSML counts these records in the new Prometheus counter `ksml_protobuf_errors_total`. See [Upgrading to 2.0.0](migration-to-2.0.0.md#protobuf-records-are-read-with-the-local-schema).
* Breaking change: KSML now writes Protobuf keys and values itself, with stricter checks. A field that the message does not have, a number that does not fit its field, two set members of a `oneof`, or a message nested deeper than 100 levels now fails, with the notation entry, the message and the field path in the error. A `oneof` now shows in Python as one field for each member, not as one field with the name of the `oneof`. KSML no longer changes the type of a value before it writes it, so a string in a number field, a number in a string field, or a float in an integer field now fails. A field can also be filled with its JSON name, and map entries are written sorted by key. The result of a Python function with a Protobuf `resultType` is checked when the function returns. See [Upgrading to 2.0.0](migration-to-2.0.0.md#protobuf-records-are-written-with-stricter-checks).
* Breaking change: KSML stops at startup when a pipeline writes one Protobuf message to a topic of another Protobuf message, when a `union` holds two Protobuf message types, and when a pipeline writes a nested message to a topic with `apicurio_protobuf`. See [Upgrading to 2.0.0](migration-to-2.0.0.md#protobuf-records-are-written-with-stricter-checks).
* Breaking change for Java code that extends KSML: the old Protobuf classes are removed, among them `ProtobufSchema`, `ProtobufSchemaParser`, `ProtobufDataObjectMapper` and the Apicurio and Confluent `ProtobufFileElementDescriptorMapper`. KSML reads each `.proto` file once per notation entry and keeps one descriptor per message. A Protobuf type without a message now fails with a clear error. See [Upgrading to 2.0.0](migration-to-2.0.0.md#the-old-protobuf-classes-are-removed).
* Breaking change: KSML writes Protobuf keys and values in its internal topics and state stores with its own header, without the schema registry. No subject is registered for an internal topic, and a stateful pipeline also works with auto-registration off. Protobuf state that KSML 1.x left in stores and internal topics can not be read: reset the application with the Kafka Streams reset tool, or use a new application id. KSML stops at startup, and names the topic, when a changelog or repartition topic holds Protobuf data of KSML 1.x. A table that reads its store from its own topic, and a global table, keep the bytes of the producer. See [Upgrading to 2.0.0](migration-to-2.0.0.md#protobuf-internal-topics-and-stores-do-not-use-the-registry).
* Breaking change: KSML stops at startup when a join would join Protobuf keys that another app wrote with Protobuf keys that KSML wrote, because the bytes differ and most records would not join, without an error. This applies to a stream joined with a stream that has a new key, a join of a merge of these two kinds of streams, a join with a table or global table that reads Protobuf keys from its topic, a foreign key join of such keys, and a Python function that reads the store of such a table. The error names the join or function, the table and the way out. See [Upgrading to 2.0.0](migration-to-2.0.0.md#joins-of-protobuf-keys-of-two-writers-stop-at-startup).
* Breaking change: before KSML writes a record to an output topic with `to` or `toTopicNameExtractor`, or the records of a stream to a repartition topic or a state store, it removes the schema id headers that it copied from the input record, for every format: `__key_schema_id`, `__value_schema_id` and all `apicurio.key.*`, `apicurio.value.*` and `apicurio.protobuf.type*` headers, plus the header names that a notation renames with `apicurio.registry.headers.*.name`. Before, a downstream reader that looks at these headers first could read the record with the schema of the input record. Other headers, such as `traceparent`, stay, and so do the headers of a key or value that is written as `bytes`. With `topology.optimization: all`, KSML also removes them before a key change (`selectKey`, `map`, `convertKey` and others), so steps after the key change no longer see them. See [Upgrading to 2.0.0](migration-to-2.0.0.md#schema-id-headers-of-the-input-are-not-written).
* A Protobuf write to a schema registry that does not answer now stops KSML after 10 seconds. Before, KSML could wait without an end and without an error. As before, KSML stops when the registry can not be reached (also HTTP 401, 403 or 5xx, or a TLS error), also with `continueOnFail`. The first line of the error and the `ProduceError` log line now name the registry, the subject or schema id, and the cause. See [Upgrading to 2.0.0](migration-to-2.0.0.md#protobuf-registry-calls-end-after-10-seconds).
* Breaking change: when a Protobuf notation may not register schemas, KSML writes the id of the newest registered version that has the shape of its local message, so it keeps writing the right id after the owner adds a field. KSML stops at startup when no version has that shape, with an error that names the subject and the first difference. In Java code that uses the Confluent Protobuf module, the lookup uses `normalize.schemas: true`. See [Upgrading to 2.0.0](migration-to-2.0.0.md#protobuf-topics-that-ksml-does-not-own-get-the-id-of-the-matching-version).
* Breaking change: the name after `protobuf:` is the name of a message, not of a file. KSML reads all `.proto` files and `.desc` descriptor sets of the schema directory and its sub-folders at startup, and finds a message by its full name, or by the end of exactly one full name. A nested message can now be read. An ambiguous name, a file name, two files with the same full name, a proto2 group or an `edition` line stop KSML at startup. See [Upgrading to 2.0.0](migration-to-2.0.0.md#a-protobuf-type-names-a-message-not-a-file).
* Breaking change: KSML now checks the producer's schema of each Protobuf schema id once, before it reads the first record with that id. With the default `writerSchemaCheck: fail`, the records of a schema id that KSML can not read exactly with the local `.proto` fail, for example after a field changed its type. With `warn`, KSML logs the difference once and reads them. A schema id with new fields is logged once and counted in `ksml_protobuf_newer_schemas_total`. See [Upgrading to 2.0.0](migration-to-2.0.0.md#protobuf-records-written-with-another-schema-are-checked).
* Breaking change: KSML now checks at startup that the local `.proto` files still read the Protobuf data in its state stores and internal topics. It keeps the messages of this data in the new compacted topic `<application.id>-ksml-descriptors`, and stops with an error that names the store and the field when a change would read the data wrong, for example a field type `int32` that becomes `sint32`. A renamed field is logged. If topics are created by hand or need ACLs in your cluster, create this topic, or allow the application to create it. See [Upgrading to 2.0.0](migration-to-2.0.0.md#ksml-checks-a-changed-proto-of-protobuf-state-at-startup) and [A changed .proto of stored data](reference/data-and-formats-reference.md#a-changed-proto-of-stored-data).
* KSML keeps the fields of a Protobuf record that the local `.proto` does not have, and writes them back when the record goes to a topic of the same message. A Python dict of a Protobuf message has the new keys `@descriptor` and, with such fields, `@unknown`. When a Python function returns a new dict without them, KSML logs a warning and counts it in `ksml_protobuf_dropped_fields_total`. See [Fields that the .proto does not have](reference/data-and-formats-reference.md#fields-that-the-proto-does-not-have).
* Breaking change: a `bytes` value now reaches Python as a `bytes` object for every format, not as a list of ints, so `hashlib`, `base64` and `.decode()` work on it. KSML builds the value in one step and reads a returned `bytes` object through its buffer, which is much faster for large values. A function can return `bytes`, a `bytearray` or a list of numbers from 0 to 255 for a `bytes` value; anything else fails, also a negative number. See [Upgrading to 2.0.0](migration-to-2.0.0.md#bytes-values-are-python-bytes).
* Breaking change: each value inside a dict or a list that a Python function returns is now converted by its Python type, for every format. An object of a Python class, a `set` or a `datetime` inside a dict or a list now fails the record, where 1.x wrote a dict of the attributes and methods of the object or of the methods of the set, and failed with a `StackOverflowError` on a `datetime`. A `None` dict key now becomes `"null"`, and a tuple key such as `(1, 2)` becomes `"[1, 2]"`. See [Upgrading to 2.0.0](migration-to-2.0.0.md#values-inside-a-returned-dict-or-list).
* Fixed the write of an Avro record with a `bytes` field that KSML filled, for example from a Python function. It failed with `ClassCastException: class [B cannot be cast to class java.nio.ByteBuffer`.
* The Google well-known types of Protobuf show in Python as plain values: a wrapper such as `Int64Value` as its value, a `Struct` as a dict, a `Value` as one value and a `ListValue` as a list. A `Timestamp` and a `Duration` stay a dict of `seconds` and `nanos`, and can also be written as a text such as `"2026-01-01T00:00:00Z"` or `"1.5s"`. See [Protobuf](reference/data-and-formats-reference.md#protobuf).
* Breaking change: a Protobuf `uint64` or `fixed64` value reaches Python as a positive `int` from 0 to 2^64 - 1, also in a list, a `oneof`, a map value and a `UInt64Value`. Before, a value above 2^63 - 1 was a negative number, and Python could not write it. A negative number for such a field fails the record. JSON gets the same number, and a JSON integer from 2^63 to 2^64 - 1 is now read, where it failed the record before. See [Upgrading to 2.0.0](migration-to-2.0.0.md#a-uint64-value-is-a-positive-python-int).
* The Protobuf notations accept `extraFields: drop`: KSML then writes a record without the fields that the message does not have, logs them, and counts them in `ksml_protobuf_dropped_fields_total`. KSML checks these fields at startup when the stream has a known schema. See [Fields that the message does not have](reference/data-and-formats-reference.md#fields-that-the-message-does-not-have).
* Helm chart: the KSML container gets an in-memory `emptyDir` on `/tmp`, limited to `tmp.sizeLimit` (`64Mi`), for the temporary files of RocksDB, the JVM and the Apicurio client. Breaking change: remove your own volume on `/tmp`. See [Upgrading to 2.0.0](migration-to-2.0.0.md#the-helm-chart-mounts-an-in-memory-tmp).
* The `# HELP` line of the Kafka Streams, consumer, producer and admin client metrics (`kafka_streams_*`, `kafka_consumer_*`, `kafka_producer_*`, `kafka_admin_client_*`) on the Prometheus endpoint now has only Kafka's description. Before, it ended with the JMX bean name, for example `kafka.streams:name=null,type=stream-metrics,attribute=alive-stream-threads`. A metric that Kafka has no description for has no `# HELP` line.
* The Kafka Streams, consumer, producer and admin client metrics on the Prometheus endpoint have a new `application_id` label with the `application.id` of the KSML application, so you no longer have to take it out of the `client_id` label. The producer that runs `producers:` definitions has this label only when you set `client.id` in the Kafka configuration. See [Metrics Reference](reference/metrics-reference.md#other-exposed-metrics).
* The per-node metrics of Kafka Streams (`kafka_streams_stream_processor_node_metrics_*`) on the Prometheus endpoint have new `namespace`, `pipeline` and `branch` labels, so you can group and filter them by pipeline. See [Metrics Reference](reference/metrics-reference.md#pipeline-labels-of-processor-nodes).
* Breaking change: the `ksml_record_e2e_latency_*` metrics get their `namespace` and `pipeline` labels in the same way as the per-node metrics of Kafka Streams. A step in a `branch` now has the pipeline of the branch in the `pipeline` label, and the branch in a new `branch` label, for example `pipeline="returns", branch="branch1"` instead of `pipeline="returns_branch_branch1"`. Update dashboards and alerts that use the old value. See [Upgrading to 2.0.0](migration-to-2.0.0.md#other-effects-of-the-new-names).
* The `ksml_record_e2e_latency_*` metrics are now also exported for topic sources and for steps with `name:`. Kafka Streams reports them only for source nodes and the last node of a pipeline. See [Metrics Reference](reference/metrics-reference.md#record-end-to-end-latency).
* Fixed `aggregate` after `groupBy` on a table when the aggregate type differs from the value type, for example a `long` sum of `json` values. The `subtractor` failed on its first call, because KSML expected its `value` parameter to have the aggregate type. See [Aggregating a table](tutorials/intermediate/aggregations.md#aggregating-a-table).
* Breaking change: with `topology.optimization: all` (the default of the runner), two or more `groupByKey` or join steps after one `selectKey`, `transformKey`, `mapKey`, `map` or `flatMap` now share one repartition topic, as in Kafka Streams, except when a `transformValue`, `flatMapValues` or `convertValue` without stores comes after the key change. Records left in the old repartition topics are lost, so wait until there is no consumer lag before you stop the application. See [Upgrading to 2.0.0](migration-to-2.0.0.md#repartition-topics-after-a-key-change-are-shared).
* Breaking change: with `topology.optimization: all`, steps between one of these key operations and a `groupByKey` or join, such as `filter`, `peek` or a step with a store, now run after the repartition topic, as in Kafka Streams. A `filter` there no longer reduces what is written to the topic, and the 1.x state of such a store is in the wrong partitions, which KSML does not check. A step with a store after `convertKey` can move too. See [Upgrading to 2.0.0](migration-to-2.0.0.md#steps-with-a-store-after-a-key-change-move-behind-the-repartition-topic).
* Fixed: with `topology.optimization: all`, a `transformValue` or `flatMapValues` without stores after `convertKey` and before a `groupByKey` no longer fails with a `ClassCastException` on the repartition topic when it changes the value type. KSML now builds these steps with the Kafka Streams `mapValues` and `flatMapValues`, so they stay before the topic. See [Upgrading to 2.0.0](migration-to-2.0.0.md#value-steps-after-convertkey-stay-before-the-repartition-topic).
* Breaking change: with `topology.optimization: all`, a `transformValue` or `flatMapValues` whose function uses stores and changes the value type, between one of these key operations and a `groupByKey` or join, now stops the application with a `ClassCastException` on the repartition topic, as in Kafka Streams ([KAFKA-19668](https://issues.apache.org/jira/browse/KAFKA-19668)). Add a `repartition` step before it. See [Upgrading to 2.0.0](migration-to-2.0.0.md#value-steps-with-a-store-that-change-the-value-type-need-a-repartition-step).
* Fixed the `ksml_app` rule in the Helm chart (`prometheus.config`). The `name`, `version` and `build_time` labels had extra quotes, and `build_time` ended with `"><`. The chart now uses the same rules as the built-in Prometheus configuration.

## 1.3.0 (2026-06-23)

* Apicurio Avro notation changed the default for `apicurio.registry.find-latest` from `false` to `true`, to fix [issue #290](https://github.com/Axual/ksml/issues/290). This setting can be overridden in the config to get the old behavior.
* Removed SOAP notation support                                                                                                                   
* Added KSML pipeline testing framework                                                                                                           
* Added schema evolution compatibility tests for Avro, JSON Schema, and Protobuf
* Fixed Apicurio authentication                                                                                                                   
* Fixed nested schema handling in Apicurio serdes                                                                                                 
* Fixed schema resolving flags in UserTypeParser                                                                                                  
* Fixed field defaults in JSON Schema serialization and Avro union ordering for optional fields                                                 
* Fixed silent integer overflow in Avro schema evolution
* Fixed crash on Avro schemas with composite default values                                                                                       
* Added path traversal safeguard in pipeline definitions
* Bumped Confluent serdes to 8.3.0                                                                                                                
* Improved code quality and fixed JVM warnings                                                                                                  
* Updated to latest RedHat UBI base image and other dependencies

## 1.2.1 (2026-05-08)

* Infer schema from registry and updated serde structure to prepare for more flexible schema loading
* Add configurable runtimeClassName support for pods in Helm chart
* Upgraded to Kafka Clients 4.2.0
* Adopted Testcontainers 2.x
* Fixed Avro record-typed default round-trip regression
* Fixed Dependabot ignore rules and cleaned up hardcoded versions in POMs
* Updated to latest RedHat UBI base image and other dependencies

## 1.2.0 (2026-03-25)

* Strict security implemented to prevent exploits from Python code using Java objects
* Allow your own Python files to be imported, eg. libraries with custom functions
* JSON Schema for ksml-runner.yaml
* Updated to latest RedHat UBI base image and other dependencies
* Redesigned interfaces for Kafka Streams state stores called from Python functions
* Deprecation of @type and @schema fields in Python dicts

## 1.1.0 (2025-09-18)

### BREAKING CHANGES

#### State Store Configuration ([#136](https://github.com/Axual/ksml/pull/136))
The `store` property in aggregate operations is now **required**.

**Migration Required:**
```yaml
# Before (1.0.8)
- type: aggregate
  initializer:
    expression: 0
    resultType: long
  aggregator:
    expression: aggregatedValue+1
    resultType: long

# After (1.1.0) - store is now required
- type: aggregate
  store:                    # REQUIRED
    type: window
    windowSize: 10m
    retention: 1h
  initializer:
    expression: 0
    resultType: long
  aggregator:
    expression: aggregatedValue+1
    resultType: long
```
See example: [09-example-aggregate.yaml](https://github.com/Axual/ksml/blob/main/examples/09-example-aggregate.yaml)

### KEY NEW FEATURES

#### JsonSchema Support
Full JsonSchema support added for better data validation and schema management. Follows JSON Schema specification where missing `additionalProperties` defaults to `true` (allowing additional fields).

**Tutorial:** [Working with JsonSchema Data](tutorials/beginner/data-formats.md#working-with-jsonschema-data)

#### Notation and Schema Registry Configuration
New configuration system for data serialization and schema registries. Configure different implementations for each notation type (Avro, Protobuf, JsonSchema) and schema registry connections.

**Tutorial:** [Working with JsonSchema Data](tutorials/beginner/data-formats.md#working-with-jsonschema-data)

**Example:** [ksml-runner.yaml](https://github.com/Axual/ksml/blob/main/examples/ksml-runner.yaml)
```yaml
ksml:
  schemaRegistries:
    confluent:
      config:
        schema.registry.url: http://confluent-schema-registry:8081
    apicurio:
      config:
        apicurio.registry.url: http://apicurio-registry:8080

  notations:
    avro:
      type: confluent_avro
      schemaRegistry: confluent
    jsonschema:
      type: apicurio_json
      schemaRegistry: apicurio
    protobuf:
      type: apicurio_protobuf
      schemaRegistry: apicurio
```

#### Protobuf Support (BETA)
Added experimental Protocol Buffers support with both Confluent and Apicurio registry compatibility.

**Example:** [00-example-generate-sensordata-protobuf.yaml](https://github.com/Axual/ksml/blob/main/examples/00-example-generate-sensordata-protobuf.yaml)
```yaml
producers:
  sensordata_protobuf_producer:
    generator: generate_sensordata_message
    interval: 3s
    to:
      topic: ksml_sensordata_protobuf
      keyType: string
      valueType: protobuf:sensor_data  # New protobuf type
```

#### Enhanced Type System
- **List and Tuple Types** ([#285](https://github.com/Axual/ksml/pull/285))
- **Map Type** ([#269](https://github.com/Axual/ksml/pull/269))
- Multiple message generation support for producers

#### Kubernetes & Monitoring
- **Helm Charts** for production deployments ([#85](https://github.com/Axual/ksml/pull/85))
- **Kafka Streams Metrics Reporter** with KSML tag enrichment
- **Health Probes**: Separate liveness, readiness, and startup probes
- **NetworkPolicy** and **PrometheusRules** support

### IMPROVEMENTS

#### Syntax Enhancements ([#133](https://github.com/Axual/ksml/pull/133))
Enhanced "to" operation with clearer definitions. Both syntaxes continue to work:
```yaml
# Simple syntax (still supported)
to: my-topic
```
```
# Detailed syntax (recommended for clarity)
to:
  topic: my-topic
  keyType: string
  valueType: json
```

### BUG FIXES

* Fixed `copy.deepcopy()` failing with `TypeError: cannot pickle 'ForeignDict' object` on values read from a state store or passed into a Python function. Python now always receives a real `dict` or `list`. Broken since 1.2.1. ([#707](https://github.com/Axual/ksml/pull/707))
* Fixed AVRO CharSequence crash with nested objects ([#163](https://github.com/Axual/ksml/pull/163))
* Resolved excessive CPU usage issue ([#157](https://github.com/Axual/ksml/pull/157))
* Fixed multiple join operation issues ([#136](https://github.com/Axual/ksml/pull/136), [#143](https://github.com/Axual/ksml/pull/143), [#225](https://github.com/Axual/ksml/pull/225))
* Storage and state management improvements
* Apicurio Registry 2.x compatibility

### DOCUMENTATION & EXAMPLES

#### Improved Documentation with Docker Compose Examples
Updated KSML documentation with:

- **Working examples** that run in Docker Compose
- **Step-by-step tutorials** from beginner to advanced
- **Real-world use cases** with complete implementations
- **Interactive testing** - all examples can be run locally

**Key Resources:**

- **[Getting Started](getting-started/quick-start.md)** - Quick start guide with Docker Compose
- **[Tutorials](tutorials/index.md)** - From basics to advanced patterns
- **[Examples](https://github.com/Axual/ksml/tree/main/examples)** - 20+ working examples
- **[Reference](reference/index.md)** - Complete KSML language reference

### INFRASTRUCTURE UPDATES

* Upgraded to **Kafka 4.0.0** ([#151](https://github.com/Axual/ksml/pull/151))
* Java 23 Security Manager support
* Multi-architecture Docker builds (ARM64/AMD64)
* Configurable GraalVM security options

## 1.0.8 (2025-06-20)

KSML

* Axual header cleaning interceptor to KSML

Helm charts

* Run as Job
* Prometheus alert rules
* Network policies

## 1.0.7 (2025-06-09)

* Fix KSML crash when topic creation is needed and pattern configurations were provided

## 1.0.6 (2025-03-24)

* Fix storage issues, Persistent Volumes always created and never cleaned
* Fix slow and failing builds with multiple architectures

## 1.0.5 (2025-01-14)
* Fix store serde regression

## 1.0.4 (2024-11-22)

* Fix crash when using Avro CharSequence encodings and nested objects

## 1.0.3 (2024-10-18)

* Fix high CPU usage
* Upgrade to Avro 1.11.4 to fix CVE-2024-47561

## 1.0.2 (2024-09-20)

KSML

* Upgrade to Kafka Streams 3.8.0
* Avro Schema Registry settings no longer required if Avro not used 
* Add missing object in KSML Json Schema
* Fix serialisation and list handling issues

Helm charts

* Use liveness and readiness and startup probes to fix state issues
* Fix conflicting default configuration Prometheus export and ServiceMonitor

## 1.0.1 (2024-07-17)

* Topology Optimization can be applied
* Runtime dependencies, like LZ4 compression support, are back in the KSML image
* Fix parse error messages during join
* Fix windowed aggregation flow errors
* Update windowed object support in multiple operations and functions

## 1.0.0 (2024-06-28)

* Reworked parsing logic, allowing alternatives for operations and other definitions to co-exist in the KSML language
  specification. This allows for better syntax checking in IDEs.
* Lots of small fixes and completion modifications.

## 0.9.1 (2024-06-21)

* Fix failing test in GitHub Actions during release
* Unified build workflows

## 0.9.0 (2024-06-05)

* Collectable metrics
* New topology test suite
* Python context hardening
* Improved handling of Kafka tombstones
* Added flexibility to producers (single shot, n-shot, or user condition-based)
* JSON Logging support
* Bumped GraalVM to 23.1.2
* Bumped several dependency versions
* Several fixes and security updates

## 0.8.0 (2024-03-08)

* Reworked all parsing logic, to allow for exporting the JSON schema of the KSML specification:
    * docs/specification.md is now derived from internal parser logic, guaranteeing consistency and completeness.
    * examples/ksml.json contains the JSON schema, which can be loaded into IDEs for syntax validation and completion.
* Improved schema handling:
    * Better compatibility checking between schema fields.
* Improved support for state stores:
    * Update to state store typing and handling.
    * Manual state stores can be defined and referenced in pipelines.
    * Manual state stores are also available in Python functions.
    * State stores can be used 'side-effect-free' (e.g. no Avro schema registration)
* Python function improvements:
    * Automatic variable assignment for state stores.
    * Every Python function can use a Java Logger, integrating Python output with KSML log output.
    * Type inference in situations where parameters or result types can be derived from the context.
* Lots of small language updates:
    * Improve readability for store types, filter operations and windowing operations
    * Introduction of the "as" operation, which allows for pipeline referencing and chaining.
* Better data type handling:
    * Separation of data types and KSML core, allowing for easier addition of new data types in the future.
    * Automatic conversion of data types, removing common pipeline failure scenarios.
    * New implementation for CSV handling.
* Merged the different runners into a single runner.
    * KSML definitions can now include both producers (data generators) and pipelines (Kafka Streams topologies).
    * Removal of Kafka and Axual backend distinctions.
* Configuration file updates, allowing for running multiple definitions in a single runner (each in its own namespace).
* Examples updated to reflect the latest definition format.
* Documentation updated.

## 0.2.2 (2024-01-30)

* Fix KSML java process not stopping on exception
* Fix stream-stream join validation and align other checks
* Bump logback to 1.4.12
* Fix to enable Streams optimisations to be applied to topology
* Fix resolving admin client issues causing warning messages

## 0.2.1 (2023-12-20)

* Fixed an issue with Avro and field validations

## 0.2.0 (2023-12-07)

* Optimized Docker build
* Merged KSML Runners into one module, optimize Docker builds and workflow
* KSML documentation updates
* Docker image, GraalPy venv, install and GU commands fail
* Update GitHub Actions
* Small robustness improvements
* Issue #72 - Fix build failures when trying to use venv and install python packages
* Manual state store support, Kafka client cleanups and configuration changes
* Update and clean up dependencies
* Update documentation to use new runner configurations
* Update to GraalVM for JDK 21 Community

## 0.1.0 (2023-03-15)

* Added XML/SOAP support
* Added data generator
* Added Automatic Type Conversion
* Added Schema Support for XML, Avro, JSON, Schema
* Added Basic Error Handling

## 0.0.4 (2022-12-02)

* Update to Kafka 3.2.3
* Update to Java 17
* Support multiple architectures in KSML, linux/amd64 and linux/arm64
* Refactored internal typing system, plus some fixes to store operations
* Introduce queryable state stores
* Add better handling of NULL keys and values from Kafka
* Implement schema support
* Added Docker multistage build
* Bug fix for windowed objects
* Store improvements
* Support Liberica NIK
* Switch from Travis CI to GitHub workflow
* Build snapshot Docker image on pull request merged

## 0.0.3 (2021-07-30)

* Support for Python 3 through GraalVM
* improved data structuring
* bug fixes

## 0.0.2 (2021-06-28)

* Added JSON support, Named topology and name store supported

## 0.0.1 (2021-04-30)

* First alpha release 
