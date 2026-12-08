## ADDED Requirements

### Requirement: Notations block
A test definition file MAY declare named notations under the optional root-level `notations:` map, as the `notations` section of the runner configuration does. Each map key SHALL match the identifier regex `^[a-zA-Z][a-zA-Z0-9_]*$`, and streams use the key as their notation (e.g., `sensor_protobuf:SensorReading`). Each map value SHALL contain `type`, which is `apicurio_protobuf` or `confluent_protobuf`, and MAY contain the settings `wireFormat`, `extraFields` and `writerSchemaCheck`. The parser SHALL reject a `notations:` value that is not a map, an entry without `type`, an unknown `type`, and an unknown field, with an error that names the notation and lists what is allowed.

#### Scenario: Notation with settings accepted
- **WHEN** the file has `notations: { sensor_protobuf: { type: confluent_protobuf, extraFields: fail } }`
- **THEN** the parser SHALL accept it, and a stream MAY use `valueType: "sensor_protobuf:SensorReading"`

#### Scenario: File without notations block
- **WHEN** the file has no `notations:` field
- **THEN** the suite SHALL have no notations of its own, and the built-in notations SHALL work as before

#### Scenario: Unknown field rejected
- **WHEN** a notation entry has a field other than `type`, `wireFormat`, `extraFields` or `writerSchemaCheck`
- **THEN** the parser SHALL reject the file with an error that names the notation, the field and the allowed fields

#### Scenario: Unknown or missing type rejected
- **WHEN** a notation entry has no `type`, or a `type` other than `apicurio_protobuf` or `confluent_protobuf`
- **THEN** the parser SHALL reject the file with an error that names the notation and the allowed types

#### Scenario: Notations block that is not a map
- **WHEN** `notations:` is a list or a scalar
- **THEN** the parser SHALL reject the file with an error that says `notations` must be a map

## MODIFIED Requirements

### Requirement: Streams declarations
A test definition file SHALL declare named topic-and-type bindings under the optional root-level `streams:` map. Each map key is a stream identifier matching the same regex used for test keys (`^[a-zA-Z][a-zA-Z0-9_]*$`). Each map value SHALL contain `topic` (Kafka topic name, required), `keyType` (a type string, optional, defaults to `string`), and `valueType` (a type string, optional, defaults to `string`). The `streams:` map serves two roles: it provides the type information that drives serdes for produce/assert blocks, and for schema-bearing notations it identifies the schema to register in the in-memory mock registry under `<topic>-key`/`<topic>-value` subjects.

#### Scenario: Valid stream keys accepted
- **WHEN** a stream key matches `^[a-zA-Z][a-zA-Z0-9_]*$`
- **THEN** the parser SHALL accept the key

#### Scenario: Invalid stream key rejected
- **WHEN** a stream key violates the identifier regex
- **THEN** the parser SHALL reject the file with an error identifying the offending key

#### Scenario: Schema registration for vendor-avro stream
- **WHEN** a stream entry has `valueType: "avro:SensorData"` and `schemaDirectory` resolves a `SensorData.avsc`
- **THEN** the schema SHALL be loaded and registered in the in-memory mock registry under the subject `<topic>-value`

#### Scenario: Schema registration for Protobuf stream
- **WHEN** a stream entry has `valueType: "protobuf:SensorReading"` and `schemaDirectory` resolves a `SensorReading.proto`
- **THEN** the `.proto` and the files it imports SHALL be registered in the in-memory mock registry, the `.proto` under the subject `<topic>-value`

#### Scenario: Default key/value type
- **WHEN** a stream entry omits `keyType` or `valueType`
- **THEN** the parser SHALL apply the default `string` for the omitted field

#### Scenario: Two streams with the same topic rejected
- **WHEN** the `streams:` map contains two entries with the same `topic:` value
- **THEN** the parser SHALL reject the file because the mock registry can only register one schema per topic per side, and topic-level type declarations must be unambiguous
