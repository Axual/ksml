# Parity tests: does KSML behave like Kafka Streams?

KSML builds a Kafka Streams topology from a YAML definition. The parity tests check
that this topology behaves like the same topology written in plain Java with the
Kafka Streams DSL. They found real bugs, for example tombstones that are counted,
joins that cannot be built, and state that is lost after a restart. Each confirmed
difference is marked in its test, so a fix shows up as a failing test that you then
update.

The code is in `ksml/src/test/java/io/axual/ksml/parity/`, and the KSML side of each
case is in `ksml/src/test/resources/parity/`.

## Codes

Issues, pull requests and the reports name cases and findings by short codes:

| Code | Meaning | List |
|---|---|---|
| `C01` to `C61` | A parity case. The code is the first argument of `ParityCase.of("C12", ...)` in a `*ParityTest.java` file | [Cases](#cases) |
| `F01` to `F29` | A finding: a difference between KSML and Kafka Streams that a case found | [Findings](#findings) |
| `u01` to `u13` | A usability probe: a definition with a typical mistake, to see what KSML reports | `UsabilityProbeParityTest.java` |
| Marker | `.knownDifference("Fxx", ...)` on a case: the case is known to differ because of finding `Fxx` | [Known differences](#known-differences) |

## How a case works

Each case gives the same input records to two programs:

- a plain Kafka Streams app, written in Java (the reference);
- a KSML definition, written in YAML.

Then it compares every output record (key, value, timestamp and order) and whether the
app fails. A case can also compare headers, state stores (test driver mode only), the
topology shape and the number of changelog topics. In test driver mode each case runs
with topology optimization `none` and `all`. Docker mode uses `all`.

All cases use string keys and JSON values, simple functions, and edge input such as
null keys, tombstones and late records. The cases were chosen to find problems, so the
number of differences is not a pass rate for KSML in general.

## Two run modes

| | Test driver mode (default) | Docker mode |
|---|---|---|
| Kafka | No broker. `TopologyTestDriver` runs both topologies in memory | Two real Kafka brokers, one per side, started with Docker Compose |
| Kafka Streams side | The Java topology, on its own test driver | The same Java topology, run as an app in a container |
| KSML side | The YAML, turned into a topology by the KSML code in this repo | The YAML, run by the KSML runner in a Docker image built from this repo |
| Run time | Under a minute | About 25 minutes |
| Good for | Exact, repeatable checks in every build | Restarts, several partitions, internal topics, apps that fail |
| When it runs | In every `mvn test` | Every night in CI, or by hand |

## Run the tests

Like all KSML tests, the parity tests need a GraalVM JDK. On another JDK they are
skipped.

### Test driver mode

The cases run in every `mvn test`. To run only the parity cases:

```shell
mvn test -pl ksml -am -Dtest='*ParityTest' -Dsurefire.failIfNoSpecifiedTests=false
```

The Docker-only cases are skipped in this mode.

### Docker mode

1. Build the image from the repo: `./build-local-docker.sh`. It creates
   `axual/ksml:local`.
2. Run the cases:

   ```shell
   mvn test -pl ksml -am -Dtest='*ParityTest' -Dparity.mode=docker -Dsurefire.failIfNoSpecifiedTests=false
   ```

   To use another image, add `-Dparity.image=<image>`.
3. Stop the brokers afterwards:
   `docker compose -f parity-docker/docker-compose.yml --profile apps down -v`.

Docker mode uses the host ports 19092 and 29092. It creates and deletes topics only on
its own two brokers (`parity-docker/docker-compose.yml`).

On Linux, run the apps as your own user, so the test can delete the state that the
apps write into `ksml/target/parity-docker-run/`:

```shell
export PARITY_USER="$(id -u):0"
```

On macOS this is not needed, because Docker maps the file owner.

Docker mode never fails a test. It only writes the report, because real Kafka timing
can make small differences between runs. Read the report instead. Even a case that
could not run, for example because Docker is not running, only shows up there.

### Every night in CI

The workflow `.github/workflows/parity-nightly.yml` runs Docker mode every night on
`main`, with an image built from `main`. You can also start it by hand from the Actions
tab. It does not run on pull requests, because a full run takes 21 to 27 minutes.

The job summary counts the cases per status. The job fails when the report has a
`DIFF`, a `HARNESS-ERROR` or a `MARKER-GONE` line, and lists those cases. The full report
is kept as the build artifact `parity-report-docker-<run number>` for 30 days.

When the job fails, read the case file and both app logs in the artifact. A difference
where only the order of records with different keys changed is timing, not a bug: give
the case `anyOrderInDocker()`. A case that is not stable on real Kafka for another
reason gets `skipInDocker(reason)`. Such a case does not run in Docker mode, so it is not
in the job summary.

## Read the results

Test driver mode writes to `ksml/target/parity-report/`, Docker mode to
`ksml/target/parity-report-docker/`. `summary.tsv` has one line per case (and per
optimization setting in test driver mode) for every run. A new run adds its lines to the
file, so run `mvn clean` first, or delete the file, to start a new report.

- `SAME`: KSML wrote the same as Kafka Streams.
- `KNOWN-DIFF Fxx`: a confirmed difference, see [Known differences](#known-differences).
- `DIFF`: a new difference. In test driver mode this fails the test.
- `MARKER-GONE Fxx` (Docker-only cases): the case has a marker, but KSML now writes the
  same as Kafka Streams.
- `HARNESS-ERROR` (Docker mode only): the case did not run.

For each case there is also a file such as `C12-none.txt`, with the differences, both
topologies, both outputs and the stores. Docker mode also keeps the log of both apps
for each case. The usability probes write what KSML reports for typical mistakes to
`usability.txt`.

## Known differences

A case with `.knownDifference("Fxx", "...", n)` documents a difference that was found
and confirmed. `n` is the number of differences that the report lists for the case, for
both optimization settings together. The test passes while that number stays the same.

The test fails as soon as the number changes:

- When KSML is fixed, it fails with "known difference Fxx is gone, KSML now behaves like
  Kafka Streams. Remove the marker." Remove the marker in the same pull request as the
  fix, and set the finding to `Fixed` in the [Findings](#findings) table. From then on
  the case guards the fix.
- When a fix changes the difference, or a new problem adds to it, it fails with "known
  difference Fxx changed". Read the report of the case. If the change is right, update
  the number, and the marker text if the reason changed.

The number is not a perfect guard: a case lists at most 12 wrong records per topic, so a
new problem in a topic that already shows 12 may not change it.

A Docker-only case uses `.knownDifference("Fxx", "...")` without a number, because Docker
mode does not fail a test. When that difference is gone, the report shows
`MARKER-GONE Fxx`, and the nightly job fails.

### Findings

An open finding that has a case has a marker on that case. So does a finding with the
status `On purpose`, a difference that KSML keeps by design. A fixed finding is guarded by
the cases or tests in the last column.

| Finding | What is or was different | Status | Cases or tests |
|---|---|---|---|
| F01 | A tombstone was not a real `null` inside Kafka Streams | Fixed (#751) | C12, C14, C15, C15b, C21c, C33, C35, C36e |
| F02 | The table-table foreign-key join had its types swapped | Fixed (#734) | C36b, C36d |
| F03 | A foreign-key join needed the same key type on both tables | Fixed (#734) | C36b, C36d |
| F04 | `foreignKeyExtractor` was ignored on a stream-table join | Fixed (#734): rejected at startup | `JoinWithTableOperationTest`, `LeftJoinWithTableOperationTest` |
| F05 | The KTable `aggregate` subtractor has the wrong parameter type | Fixed (#804) | C21, C21b |
| F06 | A store with default options lost its state on a restart | Fixed (#767) | C44a (Docker) |
| F07 | A global table join threw when the key mapper returned `None` | Fixed (#751) | C34 |
| F08 | The stream-stream `outerJoin` passes no key to the joiner | Open | C32, C42 |
| F09 | `toStream` with a `mapper` fails on a windowed table | Open | C24b |
| F10 | `shutdownWhenFull` is ignored for `suppress` with `until: timeLimit` | Open | C22b |
| F11 | `cogroup` took only one grouped stream | Fixed (#733) | C17 |
| F12 | `optimization: all` did not merge repartition topics after a KSML `selectKey`, `map` or `flatMap`, because KSML built them with `process()`, which Kafka Streams does not mark as key-changing | Fixed | C41, C56, C57, C58, C59, C60, `KeyChangeOptimizationTest` |
| F13 | The shared store of a stream-stream outer join or left join had no changelog by default | Fixed (#767) | C30, `KSMLStreamJoinLoggingTest` |
| F14 | KSML requires stores that Kafka Streams creates by itself, and a wrong retention changes the result. Since #794 a declared window or session store without `retention` gets the retention of its windows (C27c). `aggregate` and the stream-stream joins no longer need a store (C27d, C30b). A declared store with a wrong retention still changes the result (C27) | Open | C27, C27c, C27d, C30b |
| F15 | Error messages hide the real reason of a mistake | Partly fixed (#803): parse errors; errors found while building the topology are still open (u05, u06, u08, u10, u13) | u01, u02 |
| F16 | KSML always materialized a source table, so a KTable filter sent fewer tombstones | Fixed (#795) | C18, C18b, C10b, C36g, C36h |
| F17 | JSON fields are written in sorted order, not in the order of the Python dict | Open | No case |
| F18 | No scheduled processing and no custom processors | Partly fixed: `punctuate` (#770) | No case |
| F19 | Windows have no `emitStrategy` | Open | No case (C28 compares the `suppress` workaround) |
| F20 | The Kafka Streams exception handlers and dead letter queue cannot be set | Fixed (#864) for the dead letter queue. The handler classes are replaced on purpose by `errorHandling`, which covers the built-in Kafka Streams handlers | C61, C61b, C61c, `DeadLetterTopicIT`, `ProduceSerializationErrorIT` |
| F21 | The foreign-key extractor could not read the key | Fixed (#787) | C38 |
| F22 | Unknown fields in a definition were ignored without a message | Fixed (#766) | `UnknownFieldsTest` |
| F23 | Gaps in the docs | Open | No case |
| F24 | A Python error points at a line of generated code, not at the definition | Fixed (#803) for errors while loading a function; errors while running still have no user line | u04 |
| F25 | The runner kept running after Kafka Streams failed | Fixed (#750) | `RunnerFailureIT` (no parity case: Docker mode counts a failed app that keeps running as failed too) |
| F26 | Stores declared in KSML ignored `dsl.store.format: HEADERS` | Fixed (#767) | C49 |
| F27 | The runner did not close Kafka Streams on SIGTERM, so a static member could not join again | Fixed (#750) | C53 (Docker), `RunnerShutdownIT` |
| F28 | KSML removes the schema id headers that a record got from its input record (`__value_schema_id`, `apicurio.value.*` and others) before `to`, `toTopicNameExtractor`, repartition topics and stores. Kafka Streams keeps them. Without this, a reader can read the record with the schema of the input record. With optimization `all` it also removes them before a key change, because Kafka Streams moves the removal before a `groupByKey` or join behind the repartition topic | On purpose (#813) | C54, `KSMLSchemaIdHeadersTest`, `KeyChangeOptimizationTest` |
| F29 | With `optimization: all`, a `transformValue` after `convertKey` crashed on the repartition topic when it changed the value type. KSML built it with `processValues()`, which Kafka Streams does not mark as value-changing ([KAFKA-19668](https://issues.apache.org/jira/browse/KAFKA-19668)), so the optimizer moved it behind the repartition topic | Partly fixed: steps with stores still fail, as in Kafka Streams | C55, `KeyChangeOptimizationTest` |

## Add a case

A new operation, or a change to how an operation behaves, needs a parity case.

1. Write the KSML side as a YAML file in `ksml/src/test/resources/parity/`.
2. Add a test method to the matching `*ParityTest.java`, for example:

   ```java
   @Test
   void c60Example() {
       ParityCase.of("C60", "what this case checks")
               .input("in").output("out")
               .reference(builder -> builder.stream("in", CONSUMED)
                       .filter((k, v) -> v != null)
                       .to("out", PRODUCED))
               .ksml("parity/c60-example.yaml")
               .pipe("in", "k1", "{\"amount\":5}", 1000)
               .pipe("in", "k2", null, 2000)
               .check();
   }
   ```

3. Write the Kafka Streams side from the Kafka Streams docs, not from the KSML code.
   Otherwise the reference copies KSML's behaviour.
4. Include edge input: a null key, a tombstone, a late record.
5. Check in the report that both sides really write records. A case where both sides
   write nothing is `SAME`, but it proves nothing.
6. Add the case to the [Cases](#cases) table.
7. If the case shows a real difference, add `.knownDifference("Fxx", "...", n)` with a
   new finding number and the number of differences in the report, add it to the
   [Findings](#findings) table, and open an issue for it. Keep the inputs that differ in a
   small case of their own, so the rest of the scenario stays in a case without a marker.

`DocTablesParityTest` fails when the [Cases](#cases) table does not match the cases in the
code, or when the open findings with a case do not match the markers.

Useful options on `ParityCase`:

- `store(name)` compares a state store.
- `config(key, value)` sets a Kafka Streams setting on both sides, for example
  `dsl.store.format` or `group.protocol`. With `axual.topic.pattern`, the KSML side gets the
  resolved topic names in its serdes and on the list of internal topics, as in the KSML runner
  (C36j). The test driver does not rename the topics themselves.
- `compareHeaders()`, `compareShape()` (topology shape) and `compareChangelogs()`. The headers that name the
  error of a dead letter record (`__streams.errors.exception`, `.message` and `.stacktrace`) are only compared
  for being set, because their text always differs between the sides.
- `partitions(topic, n)` and `restartAfter(step)` for Docker mode.
- `pipeToPartition(topic, partition, ...)` writes an input record to a given partition in
  Docker mode, for input topics with their own partitioning.
- `changeAtRestart(ksmlFile, reference)` for Docker mode: after the restart, both sides run a
  changed app with the same application id and state, as in a deploy (C48).
- `ksmlErrorHandler(errorType, handler)` sets a handler in `ksml.errorHandling` of the KSML runner config in
  Docker mode, for example `continueOnFail` for `consume`. Set the matching Kafka Streams exception handler for
  the reference with `config(...)`; the KSML runner ignores that setting.
- `dockerOnly()` and `skipInDocker(reason)`.
- `global(topic)` for a global table topic.
- `compareFinalValues()` for topics with several partitions.
- `anyOrderInDocker()` when several tasks write to the same output partition, for example after a
  `repartition`: in Docker mode the records are then compared per key, so only the order
  between keys is ignored. Records with the same key keep their order, which holds as long
  as the key decides the partition.

## Files

| File | Role |
|---|---|
| `ParityCase.java` | Builder for one case: the reference topology, the KSML file, the input, and what to compare. Also the run modes |
| `ParityRunner.java` | Builds one side and runs it on a `TopologyTestDriver` |
| `ParityComparison.java` | Compares both sides and lists the differences |
| `ParityReport.java` | Writes the report |
| `DockerParity.java` | Docker mode: creates topics, writes the input, starts both apps with Docker Compose, waits, and reads the output |
| `ReferenceApp.java` | The Kafka Streams app that Docker mode runs in the `reference` container |
| `Format.java`, `Normalizer.java`, `Json.java`, `SideResult.java` | Helpers |
| `*ParityTest.java` | The cases, grouped by area: stateless, grouped streams, tables, windows, joins, topology, Docker only, usability probes, and the Kafka 4.4 features |

## Cases

Each case is a test method in the class named in the table. Docker-only cases run only in
Docker mode. Add a new case to this table.

| Case | Class | What it checks |
|---|---|---|
| C01 | `KStreamStatelessParityTest` | filter / filterNot, with a null key and a null value |
| C02 | `KStreamStatelessParityTest` | mapValues: null key, null value, None result, timestamp and headers are kept |
| C03 | `GroupedStreamParityTest` | selectKey then groupByKey + count: repartition, null keys are dropped |
| C04 | `KStreamStatelessParityTest` | map (transformKeyValue): the new key can be null |
| C05 | `KStreamStatelessParityTest` | flatMap / flatMapValues: empty list and a null item |
| C06 | `KStreamStatelessParityTest` | peek passes every record on, forEach is called once per record, in order |
| C07 | `KStreamStatelessParityTest` | merge keeps the order and the timestamps of both inputs |
| C08 | `KStreamStatelessParityTest` | split/branch: first match wins, default branch, no default branch |
| C09 | `KStreamStatelessParityTest` | to(TopicNameExtractor) routes each record to a topic named in the record |
| C54 | `KStreamStatelessParityTest` | to removes the schema id headers of the input, other headers stay |
| C09b | `TopologyParityTest` | repartition with numberOfPartitions |
| C09c | `TopologyParityTest` | repartition without numberOfPartitions or partitioner |
| C10 | `KStreamStatelessParityTest` | toTable: updates, a tombstone deletes the key |
| C10b | `KTableParityTest` | stream to table without a store, then a filter: a tombstone for each record that does not match |
| C11 | `KStreamStatelessParityTest` | print to a file with a label |
| C12 | `GroupedStreamParityTest` | groupByKey + count, null key and null value are skipped |
| C13 | `GroupedStreamParityTest` | groupBy + count: the mapper can return a null key |
| C14 | `GroupedStreamParityTest` | groupByKey + reduce: a null value is skipped |
| C15 | `GroupedStreamParityTest` | groupByKey + aggregate: initializer once per key, a null value is skipped |
| C15b | `GroupedStreamParityTest` | groupByKey + aggregate where the KSML aggregator guards against None |
| C16 | `GroupedStreamParityTest` | cogroup with one stream gives the same result as aggregate |
| C17 | `GroupedStreamParityTest` | cogroup with two streams into one aggregate |
| C18 | `KTableParityTest` | KTable filter with and without a store: an update that stops matching sends a tombstone |
| C18b | `KTableParityTest` | KTable filter when the source table has a store: KSML materializes it like Kafka Streams |
| C19 | `KTableParityTest` | KTable mapValues: a tombstone stays a tombstone |
| C20 | `KTableParityTest` | KTable toStream with a key mapper, also for tombstones |
| C21 | `KTableParityTest` | KTable groupBy + count and aggregate with subtractor: a value moves to a new key, a delete |
| C21b | `KTableParityTest` | KTable groupBy + count and aggregate, every KSML function guards against None |
| C21c | `KTableParityTest` | KTable groupBy + count only: a value moves to a new key, a delete |
| C22 | `KTableParityTest` | KTable suppress untilTimeLimit with no buffer settings (unbounded in Kafka Streams) |
| C22b | `KTableParityTest` | suppress untilTimeLimit with maxRecords 1 and bufferFullStrategy shutdownWhenFull |
| C23 | `WindowParityTest` | windowed count + suppress untilWindowCloses: one final result per window |
| C24 | `WindowParityTest` | tumbling window count: record on the window end, out-of-order inside grace, late record after grace |
| C24b | `WindowParityTest` | windowed count, the windowed key is mapped in toStream |
| C25 | `WindowParityTest` | hopping window aggregate: one record lands in two windows |
| C26 | `WindowParityTest` | sliding window count |
| C27 | `WindowParityTest` | session window aggregate: a late record merges two sessions |
| C27b | `WindowParityTest` | session window aggregate, KSML store retention set to gap + grace (the Kafka Streams default) |
| C27c | `WindowParityTest` | session window aggregate, KSML store with only name and type: retention of the session windows |
| C27d | `WindowParityTest` | session window aggregate without a KSML store: Kafka Streams builds the store |
| C28 | `WindowParityTest` | Kafka Streams emitStrategy(onWindowClose) against the KSML workaround with suppress |
| C29 | `WindowParityTest` | cogroup, then a tumbling window, then aggregate |
| C30 | `StreamJoinParityTest` | stream-stream join and leftJoin: window edges, a late record, the left-only result comes when the window closes |
| C30b | `StreamJoinParityTest` | stream-stream join and leftJoin without KSML stores: Kafka Streams builds the stores |
| C32 | `StreamJoinParityTest` | stream-stream outerJoin, the joiner gets the key |
| C33 | `StreamJoinParityTest` | stream-table join and leftJoin: table updated and deleted, a null value and a null key on the stream |
| C34 | `StreamJoinParityTest` | stream-globalTable join and leftJoin: the key mapper returns null, a null value on the stream |
| C34b | `Kafka44ParityTest` | stream-globalTable join and leftJoin: the joiner gets the stream key and the mapped key (KIP-1340) |
| C35 | `KTableParityTest` | table-table join, leftJoin and outerJoin with tombstones on both sides |
| C36 | `KTableParityTest` | foreign-key join and leftJoin: the foreign key changes, the other side is deleted, a null foreign key |
| C36b | `KTableParityTest` | foreign-key join where the other table has a different key type (long) |
| C36c | `KTableParityTest` | stream to table, then a foreign-key join (as in the KSML docs example): null key, late record |
| C36d | `Kafka44ParityTest` | foreign-key join with a partitioner and otherPartitioner that read a header (KIP-1321) |
| C36e | `KTableParityTest` | foreign-key join and leftJoin: a tombstone on the orders table |
| C36f | `DockerOnlyParityTest` | foreign-key join and leftJoin with a partitioner and otherPartitioner, orders on 3 and customers on 2 partitions |
| C36g | `KTableParityTest` | foreign-key join between two tables without a store, then a filter: a tombstone for each result that does not match |
| C36h | `KTableParityTest` | stream to table, a foreign-key join and a filter, without stores: a tombstone for each result that does not match |
| C36i | `KTableParityTest` | stream to table, a foreign-key join and a table leftJoin, without stores: KSML names the stores that Kafka Streams builds |
| C36j | `KTableParityTest` | stream to table and a foreign-key join with Protobuf keys and values on the internal topics and stores, with the Axual topic pattern |
| C38 | `KTableParityTest` | foreign-key extractor that reads the key (BiFunction, Kafka Streams 4.x): join and leftJoin, late customer, updates, deletes |
| C41 | `TopologyParityTest` | two aggregations on one re-keyed stream: optimization 'all' merges the repartition topics |
| C42 | `StreamJoinParityTest` | stream-stream outerJoin with logging: true on both KSML stores: which changelog topics are written |
| C42b | `TopologyParityTest` | aggregate with a KSML store set to persistent, logging and timestamped: same changelog as Kafka Streams |
| C43 | `TopologyParityTest` | an exception in a user function stops processing at the same record |
| C44a | `DockerOnlyParityTest` | count survives a restart: KSML store with default options |
| C44b | `DockerOnlyParityTest` | count survives a restart: KSML store with persistent, logging and timestamped |
| C44c | `DockerOnlyParityTest` | count survives a restart: no KSML store definition |
| C44d | `DockerOnlyParityTest` | stream-table join still finds the table rows after a restart |
| C45 | `DockerOnlyParityTest` | to with a partitioner on a topic with 3 partitions |
| C45b | `Kafka44ParityTest` | to with a partitioner that reads a header, 3 partitions; an empty partition set drops the record (KIP-1321) |
| C46 | `DockerOnlyParityTest` | repartition with numberOfPartitions and a partitioner, output on 3 partitions |
| C46b | `Kafka44ParityTest` | repartition with a partitioner that reads a header, output on 3 partitions (KIP-1321) |
| C47 | `DockerOnlyParityTest` | groupBy + count with 3 input and 3 output partitions (repartition between tasks) |
| C48 | `DockerOnlyParityTest` | a pipeline added above a count without a store, at a restart: the count goes on |
| C49 | `Kafka44ParityTest` | dsl.store.format=HEADERS: groupByKey + count (no KSML store) and aggregate (declared KSML store), headers compared |
| C50 | `Kafka44ParityTest` | dsl.store.format=HEADERS: KTable suppress untilTimeLimit, a row updated before it is sent, headers compared |
| C50b | `Kafka44ParityTest` | dsl.store.format=HEADERS: stream-stream join and leftJoin, left-only results come from a buffer, headers compared |
| C52 | `Kafka44ParityTest` | group.protocol=streams: count with a persistent, logged store survives a restart |
| C53 | `Kafka44ParityTest` | group.protocol=streams with static membership (group.instance.id): count survives a restart |
| C55 | `TopologyParityTest` | convertKey, then transformValue to another value type, then groupByKey + count: optimization 'all' keeps the value step before the repartition topic |
| C56 | `TopologyParityTest` | two aggregations on one stream re-keyed with map: optimization 'all' merges the repartition topics |
| C57 | `TopologyParityTest` | two aggregations on one stream re-keyed with flatMap: optimization 'all' merges the repartition topics |
| C58 | `TopologyParityTest` | selectKey, then transformValue to another value type, then groupByKey + count: optimization 'all' keeps the value step before the repartition topic |
| C59 | `TopologyParityTest` | selectKey, then filter, then groupByKey + count: optimization 'all' moves the filter behind the repartition topic |
| C60 | `TopologyParityTest` | selectKey, then a key operation with a store, then two aggregations: optimization 'all' puts one repartition topic after the second key change. The reference adds a pass-through selectKey by hand, because Kafka Streams can not build this topology without it (KAFKA-19668) |
| C61 | `DockerOnlyParityTest` | a value that is not JSON goes to the dead letter topic with continueOnFail, the next records are copied |
| C61b | `DockerOnlyParityTest` | a record whose function fails goes to the dead letter topic with continueOnFail, the next records are processed |
| C61c | `DockerOnlyParityTest` | a value that is not JSON goes to the dead letter topic with stopOnFail, then the app stops |
