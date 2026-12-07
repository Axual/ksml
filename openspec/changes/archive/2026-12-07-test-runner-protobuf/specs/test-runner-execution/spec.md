## ADDED Requirements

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

## MODIFIED Requirements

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
