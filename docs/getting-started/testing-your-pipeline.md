# Testing Your Pipeline

KSML includes a test runner that lets you verify your pipeline logic without a running Kafka broker. You write a YAML test definition that describes what data to send and what to assert, and the test runner handles the rest using Kafka's `TopologyTestDriver`.

## How It Works

The test runner:

1. Parses your KSML pipeline definition and builds a Kafka Streams topology
2. Sends test messages into the topology's input topics
3. Runs Python assertions against output topics and/or state stores
4. Reports pass/fail results

Since the test runner is using Kafka's topology test driver, there is no infrastructure needed: no Kafka broker, no Schema Registry. Tests can be run on any machine.

The test runner builds the topology with `topology.optimization: all`, the default of the KSML runner, so the steps run in the same place as in production. If you set another `topology.optimization` in the runner configuration, the test runner does not use it.

A test definition file is a *suite* — it describes one pipeline plus one or more named tests that share the suite's configuration. Each test runs against a fresh `TopologyTestDriver`, so tests in the same suite are hermetic and do not share state.

## Test Definition Format

A test definition is a flat YAML document referencing one KSML definition, the streams it touches, and one or more named tests:

```yaml
name: "Filtering pipeline tests"          # optional; falls back to filename without extension
definition: path/to/pipeline.yaml         # path to the KSML pipeline definition YAML
schemaDirectory: path/to/schemas          # optional, for schemas
moduleDirectory: path/to/modules          # optional, for externalized Python modules

streams:
  sensor_source:                          # logical stream name (referenced by to: / on:)
    topic: input-topic-name
    keyType: string                       # optional, defaults to "string"
    valueType: "avro:SensorData"          # optional, defaults to "string"
  sensor_filtered:
    topic: output-topic-name
    keyType: string
    valueType: "avro:SensorData"

tests:
  blue_sensors_pass:                      # test identifier (referenced in reports)
    description: "Blue sensors pass through"   # optional, falls back to the test key
    produce:
      - to: sensor_source                 # references streams: key, not a topic name
        messages:
          - key: "my-key"
            value: { field: "value" }
            timestamp: 1709200000000      # optional, epoch millis

    assert:
      - on: sensor_filtered               # references streams: key, not a topic name
        code: |
          assert len(records) == 1
          assert records[0]["key"] == "my-key"
```

### Suite-level fields

| Field | Required | Description |
|---|---|---|
| `name` | no | Human-readable suite name shown in reports. Falls back to filename without extension. |
| `definition` | yes | Path to the KSML pipeline definition YAML (relative to the test file, on the classpath, or absolute). |
| `schemaDirectory` | no | Path to schema files. Required when any stream uses a schema-bearing notation like `avro:Foo`. |
| `moduleDirectory` | no | Path to externalized Python modules accessible to the pipeline. |
| `notations` | no | Map of named Protobuf notations with their settings. See [Notations](#notations). |
| `streams` | no | Map of named topic+type bindings, referenced by `to:` and `on:`. See below. |
| `tests` | yes | Map of named tests. Must contain at least one entry. See below. |

### Streams

The `streams:` map declares every Kafka topic the test suite produces to or asserts on. Each entry is keyed by a logical stream identifier (matching `^[a-zA-Z][a-zA-Z0-9_]*$`) and binds it to a topic plus key/value types. 

| Field | Required | Default | Description |
|---|---|---|---|
| `topic` | yes | | Kafka topic name. Each topic may appear in at most one stream entry. |
| `keyType` | no | `string` | Key serialization type (e.g. `string`, `avro:MyKey`). |
| `valueType` | no | `string` | Value serialization type (e.g. `string`, `avro:SensorData`). |

Type strings follow KSML's standard type grammar — the same one `StreamDefinitionParser` uses in pipeline yamls:

- **Schema-less notations** (`string`, `long`, `int`, `boolean`, `bytes`, `json`, `binary`) may appear unqualified.
- **Schema-bearing notations** (`avro`, `confluent_avro`, `apicurio_avro`, `protobuf`, `apicurio_protobuf`, `protobuf_cf`, `confluent_protobuf`) **must** be qualified with a schema name (e.g., `avro:SensorData`). The named schema is loaded from `schemaDirectory` and registered in an in-memory mock registry under `<topic>-key` / `<topic>-value`.
- **Bare schema-bearing notations** (e.g., `confluent_avro` without `:Schema`) are rejected — the test runner has no real registry to resolve them against.

**Note:** The test runner supports: `string`, `int`, `long`, `boolean`, `bytes`, `json`, `binary`, `avro`, `confluent_avro`, `apicurio_avro`, `protobuf`, `apicurio_protobuf`, `protobuf_cf`, `confluent_protobuf`.

`apicurio_avro` is backed by a Confluent-compatible mock registry. It works for logic-level tests, but uses 
Confluent wire format rather than Apicurio's.

The following notations are **not yet supported** and will produce a runtime error if used: `xml`, `csv`, `json_schema`.

### Protobuf

For a Protobuf stream, put the `.proto` file of the message in `schemaDirectory`, with the files it imports. The test runner registers the `.proto` and its imports under the subject of the topic, as a producer with auto-register would do.

- `protobuf` and `apicurio_protobuf` use a mock Apicurio registry and the Apicurio wire format.
- `protobuf_cf` and `confluent_protobuf` use a mock Confluent registry and the Confluent wire format.

The runner itself knows only `apicurio_protobuf` and `confluent_protobuf` by default. A definition that uses `protobuf` or `protobuf_cf` needs an entry with that name in the `notations` section of `ksml-runner.yaml`.

The values in `messages` and in `records` are dicts with the field names of the message. A dict in `records` also has the key `@descriptor` (see [Fields that the .proto does not have](../reference/data-and-formats-reference.md#fields-that-the-proto-does-not-have)), so compare single fields, or skip the keys that start with `@` before you compare a whole dict. Internal topics, such as the changelog of a store, are written without a registry, as in the real runner.

```yaml
schemaDirectory: schemas                   # holds SensorReading.proto and the files it imports
streams:
  sensor_source:
    topic: ksml_sensor_protobuf
    valueType: "protobuf:SensorReading"
```

### Notations

The `notations:` map gives a Protobuf notation its own name and settings, as the `notations` section of the runner configuration does. A stream uses the name as its notation (e.g., `sensor_protobuf:SensorReading`). Each key matches `^[a-zA-Z][a-zA-Z0-9_]*$`.

| Field | Required | Default | Description |
|---|---|---|---|
| `type` | yes | | `apicurio_protobuf` or `confluent_protobuf`. |
| `wireFormat` | no | `apicurio` | Only for `apicurio_protobuf`. The wire format of the records. |
| `extraFields` | no | `fail` | What to do with a field that the message does not have, `fail` or `drop`. |
| `writerSchemaCheck` | no | `fail` | What to do when a record was written with another schema than the one of the stream, `fail` or `warn`. |

This version accepts `apicurio` or `confluent` for `wireFormat`, `fail` or `drop` for `extraFields`, and `fail` or `warn` for `writerSchemaCheck`, as the runner does. Another value, or a setting that the type does not have (such as `wireFormat` on `confluent_protobuf`), gives an ERROR result that names the setting. An unknown field or type in the `notations:` map is refused when the file is read.

```yaml
notations:
  sensor_protobuf:
    type: confluent_protobuf
    extraFields: fail
streams:
  sensor_source:
    topic: ksml_sensor_protobuf
    valueType: "sensor_protobuf:SensorReading"
```

### Tests

The `tests:` map carries one or more test entries. Each key is a stable test identifier matching the same regex as stream keys; the value contains that test's produce data and assertions. Tests run in YAML-defined order; failure in one test does not stop later tests.

| Field | Required | Description |
|---|---|---|
| `description` | no | Human-readable label. Falls back to the test key. |
| `produce` | yes | List of produce blocks. |
| `assert` | yes | List of assertion blocks. |

### Produce Blocks

Each produce block targets one stream by reference. You can define multiple produce blocks to feed data into different streams (e.g. for join tests).

| Field | Required | Default | Description |
|---|---|---|---|
| `to` | yes | | Stream key (must exist in `streams:`). |
| `messages` | * | | List of messages with `key`, `value`, and optional `timestamp` (epoch millis). |
| `generator` | * | | Generator function (KSML generator syntax). Mutually exclusive with `messages`. |
| `count` | no | `1` | Number of times to invoke the generator. |
| `advanceWallClockTime` | * | | Duration, such as `1m`, `30s` or `500` (milliseconds). After producing the block's messages, advances the wall-clock time of the test by this amount, so wall-clock punctuations that become due run. |

\* At least one of `messages`, `generator` or `advanceWallClockTime` must be present, and not both `messages` and `generator`.

Inline `topic`, `keyType`, or `valueType` fields on a produce block are not permitted — declare the stream under `streams:` and reference it via `to:`.

#### Testing wall-clock punctuations

A [`punctuate`](../reference/operation-reference.md#punctuate) operation with `punctuationType: wallClockTime` runs when system time passes, which a test does
not do by itself. Set `advanceWallClockTime` on a produce block to move the wall-clock time of the test forward
after the block's messages are produced. Punctuations that become due run before the next produce block and before
the assertions. A block with only `to` and `advanceWallClockTime` produces nothing and only moves the time.
Stream-time punctuations need no extra field: the message `timestamp`s drive stream time.

```yaml
produce:
  - to: numbers
    messages:
      - key: "a"
        value: "1"
    advanceWallClockTime: 1m   # the punctuator runs once here
  - to: numbers
    messages:
      - key: "a"
        value: "10"
  - to: numbers
    advanceWallClockTime: 1m   # and once more here
```

### Assert Blocks

Each assert block runs Python code with injected variables. At least one of `on` or `stores` must be specified.

| Field | Required | Description |
|---|---|---|
| `on` | no* | Stream key (must exist in `streams:`). The runner reads all records from the underlying topic and injects them as a `records` list variable, deserialized using the stream's serdes. |
| `stores` | no* | List of state store names (the names declared in the pipeline's `stores:` block). Each store is injected as a Python variable. |
| `code` | yes | Python assertion code using `assert` statements. |

When `on:` is set, `records` is a list of dicts with `key`, `value`, and `timestamp` fields. When `stores:` is set, each key-value store is available as a Python variable with the key-value store API (e.g. `store.get(key)`, `store.put(key, value)`). A timestamped store works like a plain one there: it has no `*WithTimestamp` methods. Keys and values are converted to the store's declared types the same way, so `counts.get(1)` works on a store with `keyType: long`.

The test runner always uses the default store format: `dsl.store.format: HEADERS` is not applied. Python store methods return the same results in both formats, so your assertions still hold, but the tests don't cover the headers-aware storage itself. See [Store Format](../reference/state-store-reference.md#store-format).

**Note:**  Avro output streams must declare the correct `valueType`"
`records[i]["value"]` is a dict only when the stream's `valueType` in `streams:` matches what the pipeline actually writes. If the pipeline writes Avro but the stream is declared as `valueType: string` (or the field is omitted), the runner falls back to `StringDeserializer`. The raw Confluent wire bytes — magic byte + 4-byte schema ID + Avro payload — are returned as a string, and indexing into `records[i]["value"]` with a field name fails with `TypeError: string indices must be integers`.

    Always declare `valueType: "avro:SchemaName"` (or `confluent_avro:SchemaName`) in `streams:` for any output topic that your pipeline serializes as Avro, and provide the matching `.avsc` file via `schemaDirectory`.

### Reporting

Each test result is labeled `<suite> › <test>` where `<suite>` is the file's `name:` (or the filename without extension) and `<test>` is the test entry's `description:` (or the test key if absent). Suite-level parse failures (missing `definition:`, malformed YAML, undefined stream references, etc.) are reported as a single ERROR result for the whole suite.

## Example: Testing a Filter Pipeline

Let's walk through testing a pipeline that filters sensor data, keeping only sensors with color "blue".

### The Pipeline

??? info "Pipeline definition: `test-filter.yaml` (click to expand)"

    ```yaml
    --8<-- "pipelines/test-filter.yaml"
    ```

This pipeline reads from `ksml_sensordata_avro`, filters messages where the sensor color is "blue", and writes the matching messages to `ksml_sensordata_filtered`.

### The Test

??? info "Test definition: `sample-filter-test.yaml` (click to expand)"

    ```yaml
    --8<-- "sample-filter-test.yaml"
    ```

The suite declares two logical streams (`sensor_source` and `sensor_filtered`) bound to the two Kafka topics, then defines one test that produces three sensor messages (two blue, one red) into `sensor_source` and asserts that only the two blue sensors appear on `sensor_filtered`.

## Example: Testing a Pipeline Using `confluent_avro`

If your pipeline uses `confluent_avro` (or `apicurio_avro`) — notations that would normally fetch schemas from a real registry at runtime — the suite's `streams:` block tells the test runner which schemas to register in the mock registry. Each stream entry's `valueType: "avro:SensorData"` causes `SensorData.avsc` to be loaded from `schemaDirectory` and registered under the `<topic>-key` / `<topic>-value` subjects. The KSML definition's `confluent_avro` types resolve from the mock registry, and the assertion can deserialize the Avro output records correctly.

### The Pipeline

??? info "Pipeline definition: `test-filter-confluent-avro.yaml` (click to expand)"

    ```yaml
    --8<-- "pipelines/test-filter-confluent-avro.yaml"
    ```

### The Test

??? info "Test definition: `sample-filter-test-confluent-avro.yaml` (click to expand)"

    ```yaml
    --8<-- "sample-filter-test-confluent-avro.yaml"
    ```

The same suite shape works for both `avro:SensorData` (where the schema name is part of the type) and `confluent_avro:SensorData` (where it would normally come from a real registry) — the test runner handles them uniformly through the `streams:` block.

## Running Tests with Docker

The KSML Docker image includes the test runner at `/opt/ksml/ksml-test.jar`. Mount your test files and override the entrypoint:

```bash
docker run --rm \
  -v ./my-tests:/tests \
  --entrypoint java \
  axual/ksml:latest \
  --enable-native-access=ALL-UNNAMED --sun-misc-unsafe-memory-access=allow -jar /opt/ksml/ksml-test.jar \
  /tests/my-test.yaml
```

You can pass multiple test files or directories:

```bash
docker run --rm \
  -v ./my-tests:/tests \
  --entrypoint java \
  axual/ksml:latest \
  --enable-native-access=ALL-UNNAMED --sun-misc-unsafe-memory-access=allow -jar /opt/ksml/ksml-test.jar \
  /tests/
```

### Example Output

Output for a single multi-test suite that exercises five cases against the same pipeline:

```
=== KSML Test Results ===

  PASS  Filtering & transforming pipeline › Valid sensor data is filtered through and transformed
  PASS  Filtering & transforming pipeline › Out-of-range temperature is filtered out
  PASS  Filtering & transforming pipeline › Sensor data without temperature is filtered out
  PASS  Filtering & transforming pipeline › Sensor data without humidity is filtered out
  PASS  Filtering & transforming pipeline › Malformed sensor data is routed to alerts_stream when transformation fails

5 passed, 0 failed, 0 errors
```

When a test fails or errors, the offending result also includes the assertion message or exception detail on the line below:

```
=== KSML Test Results ===

  PASS  Filtering & transforming pipeline › Valid sensor data is filtered through and transformed
  FAIL  Filtering & transforming pipeline › Out-of-range temperature is filtered out
        AssertionError: Expected no records on filtered_data, got 1
  PASS  Filtering & transforming pipeline › Sensor data without temperature is filtered out
  PASS  Filtering & transforming pipeline › Sensor data without humidity is filtered out
  PASS  Filtering & transforming pipeline › Malformed sensor data is routed to alerts_stream when transformation fails

4 passed, 1 failed, 0 errors
```

A failure in one test does not stop later tests in the same suite from running. The exit code of the runner is `0` when every result is `PASS` and `1` otherwise. This makes it easy to integrate into CI/CD pipelines.

## Writing Assertions

Assertions use Python's `assert` statement. Some common patterns:

### Check record count

```python
assert len(records) == 3, f"Expected 3 records, got {len(records)}"
```

### Check specific record values

```python
assert records[0]["key"] == "sensor-1"
assert records[0]["value"]["color"] == "blue"
```

### Check timestamps

```python
assert records[0]["timestamp"] == 1709200000000
```

### Check state store contents

```python
# With stores: [my_store] in the assert block
value = my_store.get("sensor-1")
assert value is not None, "Expected sensor-1 in store"
assert value["temperature"] == "25.0"
```

### Combine output records and state stores in one block

```yaml
assert:
  - on: enriched_output
    stores:
      - last_seen_store
    code: |
      assert len(records) == 1
      assert last_seen_store.get(records[0]["key"]) is not None
```

## Schema Validation for Test Files

A JSON Schema is available for test definition files at `docs/ksml-test-spec.json`. See the [Schema Validation](schema-validation.md) page for instructions on setting up editor auto-completion and validation. The schema enforces the identifier regex on stream and test keys via `patternProperties`, so editors will flag invalid keys as you type.

## Logging

The test runner ships with a default Logback configuration that keeps output quiet: `WARN` for everything, `INFO` for the test runner itself so you still see the `Running suite: ...` progress lines and the final results table.

To get verbose output for one run, point Logback at a custom logback configuration file at invocation time:

```bash
docker run --rm \
  -v ./my-tests:/tests \
  --entrypoint java \
  axual/ksml:latest \
  -Dlogback.configurationFile=/tests/logback-debug.xml \
  -jar /opt/ksml/ksml-test.jar /tests/my-test.yaml
```
