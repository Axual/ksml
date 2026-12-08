# test-runner-execution Specification

## Purpose
TBD - created by archiving change ksml-test-runner. Update Purpose after archive.
## Requirements
### Requirement: Test execution lifecycle
The test runner SHALL execute each test definition file by: (1) parsing the suite YAML and resolving its `streams:` declarations, (2) parsing the referenced pipeline YAML once for the file, (3) iterating over the tests in YAML-defined order, and for each test (4) setting up the execution context with notations and schema/module directories, (5) building the Kafka Streams topology and creating a fresh `TopologyTestDriver`, (6) producing the test's data into the streams referenced by `to:`, (7) collecting output from streams referenced by `on:` and running the test's Python assertions, (8) recording the test result, (9) closing the driver and cleaning up the execution context. After every test in the file is processed, the runner SHALL produce a list of per-test results.

#### Scenario: Successful suite execution
- **WHEN** the runner is given a valid suite file containing N tests against a valid pipeline
- **THEN** it SHALL execute all N tests in YAML order and produce N test results

#### Scenario: One test in a suite fails
- **WHEN** one test in a suite of N tests fails or errors
- **THEN** the remaining tests SHALL still execute, and the result list SHALL contain N entries with appropriate per-test statuses

#### Scenario: Pipeline parse failure
- **WHEN** the referenced pipeline YAML cannot be parsed
- **THEN** the runner SHALL report a single error result for the entire suite and exit with code 1

#### Scenario: Pipeline file not found
- **WHEN** the referenced pipeline YAML file does not exist
- **THEN** the runner SHALL report a single error result identifying the missing file and exit with code 1

#### Scenario: Suite YAML parse failure
- **WHEN** the suite YAML itself is malformed or fails validation
- **THEN** the runner SHALL report a single error result identifying the suite file and the parse error, and exit with code 1

#### Scenario: Stream reference resolution failure
- **WHEN** a test references a stream key via `to:` or `on:` that is not defined in the suite's `streams:` map
- **THEN** the runner SHALL report a single error result identifying the offending reference and exit with code 1

### Requirement: Execution context setup
The test runner SHALL register Binary, JSON, Avro and Protobuf notations in `ExecutionContext.INSTANCE` before each test, using `MockConfluentSchemaRegistryClient` for the Avro serde and the Confluent Protobuf serde, and `MockApicurioSchemaRegistryClient` for the Apicurio Protobuf serde. If a `schemaDirectory` is specified, it SHALL be registered in the schema library. Schemas referenced by stream entries with schema-bearing types SHALL be loaded from the schema directory and registered in the mock registry under the conventional `<topic>-key`/`<topic>-value` subjects.

#### Scenario: Avro schema resolution
- **WHEN** a test definition specifies `schemaDirectory: schemas` and a stream entry uses `valueType: "avro:SensorData"`
- **THEN** the Avro schema SHALL be resolved from the specified directory and registered under `<topic>-value` in the mock registry

#### Scenario: Protobuf schema resolution
- **WHEN** a test definition specifies `schemaDirectory: schemas` and a stream entry uses `valueType: "protobuf:SensorReading"`
- **THEN** the `.proto` SHALL be resolved from the specified directory and registered with its imports under `<topic>-value` in the mock Apicurio registry

#### Scenario: No schema directory
- **WHEN** a test definition does not specify `schemaDirectory` and no stream uses a schema-bearing notation
- **THEN** the runner SHALL proceed without schema directory registration

### Requirement: Protobuf notations
Before each test, the test runner SHALL register the notations `protobuf` and `apicurio_protobuf` on a mock Apicurio registry, and `protobuf_cf` and `confluent_protobuf` on the mock Confluent registry. For each stream with a Protobuf key or value type, it SHALL register the `.proto` of the message and the files it imports under the subject `<topic>-key` or `<topic>-value`, as a producer with auto-register does. Internal topics of the topology, such as changelog and repartition topics, SHALL be written without a registry, as in the real runner.

#### Scenario: Apicurio Protobuf stream
- **WHEN** a stream uses `valueType: "protobuf:SensorReading"` and the pipeline filters it to another Protobuf stream
- **THEN** the test SHALL produce and read the records in the Apicurio wire format, and the assertions SHALL get the records as dicts

#### Scenario: Confluent Protobuf stream
- **WHEN** a stream uses `keyType: "protobuf_cf:SensorReading"`
- **THEN** the `.proto` SHALL be registered under `<topic>-key` in the mock Confluent registry, with one version

#### Scenario: Protobuf state store
- **WHEN** the pipeline reduces a Protobuf stream into a state store
- **THEN** the changelog topic SHALL be written without a registry, and the test SHALL pass

#### Scenario: Missing `.proto`
- **WHEN** a stream uses a Protobuf message that `schemaDirectory` does not have
- **THEN** the test SHALL get an ERROR result that names the stream, the topic and the type

### Requirement: Notations of the test file
Before each test, the test runner SHALL register each entry of the `notations:` block under its name, with its type and settings, and SHALL remove these notations after the test. A setting that the type does not accept, or a value that this version does not support, SHALL give an ERROR result with the same message as the real runner, which names the notation and the setting.

#### Scenario: Notation with default settings
- **WHEN** the file has a notation `sensor_protobuf` of type `confluent_protobuf` with `extraFields: fail`, and a stream uses `sensor_protobuf:SensorReading`
- **THEN** the test SHALL run with that notation and pass

#### Scenario: Setting value not supported yet
- **WHEN** a notation of type `apicurio_protobuf` sets `extraFields: drop`
- **THEN** the test SHALL get an ERROR result that says the value `drop` of setting `extraFields` is not supported yet

#### Scenario: Setting the type does not accept
- **WHEN** a notation of type `confluent_protobuf` sets `wireFormat`
- **THEN** the test SHALL get an ERROR result that says the notation does not accept the setting `wireFormat`

#### Scenario: Notations removed after the test
- **WHEN** a test with a notation `sensor_protobuf` is done
- **THEN** the notation library SHALL no longer have `sensor_protobuf`

### Requirement: Execution context isolation
The test runner SHALL reset and re-register the execution context before every test, whether the test is the only one in its file or one of many in a suite. Each test SHALL run against a fresh `TopologyTestDriver`; state stores, output topics, and time advance independently from prior tests.

#### Scenario: Sequential tests in a suite
- **WHEN** multiple tests are defined in a single suite file
- **THEN** each test SHALL start with a clean execution context and a fresh `TopologyTestDriver`, unaffected by prior tests in the same file

#### Scenario: Sequential test files
- **WHEN** multiple test files are provided to the runner
- **THEN** each file's tests SHALL run independently of prior files' state

### Requirement: GraalVM availability check
The test runner SHALL verify that it is running on GraalVM before attempting to execute tests. If GraalVM is not available, it SHALL report a clear error and exit with code 1.

#### Scenario: Running on GraalVM
- **WHEN** the runner detects a GraalVM runtime
- **THEN** it SHALL proceed with test execution

#### Scenario: Running on non-GraalVM JVM
- **WHEN** the runner detects a non-GraalVM runtime
- **THEN** it SHALL print an error message stating that GraalVM is required and exit with code 1

### Requirement: Plain text result reporting
The test runner SHALL output results as plain text to stdout. Each result SHALL be labeled `<suite> › <test>` where `<suite>` is the file's `name` field (or filename without extension as fallback) and `<test>` is the per-test `description` (or test key as fallback). For each result the output SHALL include the qualified label and a PASS/FAIL/ERROR status. For FAIL or ERROR results, the output SHALL also include the assertion error message or exception details. The runner SHALL exit with code 0 if every result is PASS and with code 1 if any result is FAIL or ERROR.

#### Scenario: Passing test output
- **WHEN** a test passes
- **THEN** stdout SHALL contain `<suite> › <test>` together with a PASS indicator

#### Scenario: Failing test output
- **WHEN** a test fails due to an assertion error
- **THEN** stdout SHALL contain `<suite> › <test>`, a FAIL indicator, and the assertion error message

#### Scenario: Errored test output
- **WHEN** a test errors due to a runtime exception
- **THEN** stdout SHALL contain `<suite> › <test>`, an ERROR indicator, and the exception details

#### Scenario: Suite without explicit name
- **WHEN** a suite file has no `name` field
- **THEN** the suite portion of the label SHALL be the filename without its extension

#### Scenario: Test without explicit description
- **WHEN** a test entry has no `description` field
- **THEN** the test portion of the label SHALL be the test key

### Requirement: Single-file CLI interface
The test runner SHALL accept one or more file paths as positional arguments. In the MVP, it SHALL process the provided file(s) sequentially.

#### Scenario: Run single test file
- **WHEN** invoked with `java -jar ksml-test.jar test-filter.yaml`
- **THEN** it SHALL execute the test defined in `test-filter.yaml` and report the result

#### Scenario: No arguments
- **WHEN** invoked with no arguments
- **THEN** it SHALL print usage information and exit with code 1

