## ADDED Requirements

### Requirement: The producer's schema of each schema id is checked
For a record with a schema id on a topic that is not an internal topic of KSML, KSML SHALL get the producer's schema of that id from the registry once, before the first record with that id is read, and compare its message with the message of the stream. A new field, a removed or renamed field and a new enum value SHALL be safe. A type that the local field can not read exactly, a field name with another number, two producer fields in one local `oneof`, an enum value with another number, presence that the local field does not have, and another full name SHALL be a difference. With `writerSchemaCheck: fail` the records of a schema id with a difference SHALL fail with the reason `writer-schema`; with `warn` KSML SHALL log the difference once and read them. Each schema id with a difference SHALL be counted in `protobuf_writer_schema_differences`, and each schema id with new fields SHALL be logged once at INFO level and counted in `protobuf_newer_schemas`. Concurrent reads of one new schema id SHALL make one registry call, and KSML SHALL keep the results of at most 10,000 schema ids. A schema id that the registry does not know SHALL fail its records, and SHALL be asked again after 5 minutes. When the registry can not be reached, KSML SHALL stop with `fail`, and read on without the check and try again after 5 minutes with `warn`.

#### Scenario: Changed field type
- **WHEN** a producer writes with a schema in which `count` is a `string`, and the local message has `int32 count`
- **THEN** with `writerSchemaCheck: fail` the records of that schema id fail and name the field and both types

#### Scenario: Newer schema
- **WHEN** a producer writes with a schema that has a field the local message does not have
- **THEN** KSML reads the records, logs the schema id once and counts it in `protobuf_newer_schemas`

#### Scenario: Many unknown schema ids
- **WHEN** records come with 1,000 schema ids that the registry does not know
- **THEN** KSML makes one registry call per id within 5 minutes

### Requirement: Unknown fields are kept
When KSML reads a Protobuf message, the dict SHALL have the key `@descriptor`, with a number that names the message, and the key `@unknown`, with the bytes of the fields that the message of the stream does not have, when there are such fields, except in a key. When a struct is written as the same message, KSML SHALL write the unknown fields back, except in a key on a state store or an internal topic; a number that the message knows SHALL be read as that field, unless the struct sets that field. KSML SHALL remove both keys when the struct goes to another message or another format. When a Python function returns a struct of the same message without an unknown field number of its input, KSML SHALL log a warning that names the function, the message and the field numbers, once per pattern and then at most once a minute with a count, and SHALL count it in `protobuf_dropped_fields` with the tags `target`, `notation` and `reason` (`unknown-fields`).

#### Scenario: Pass-through
- **WHEN** a record has a field that the local `.proto` does not have, and a pipeline changes a field of the dict and writes it to a topic of the same message
- **THEN** the written record has the unknown field with its bytes

#### Scenario: New dict
- **WHEN** a Python function `enrich_order` returns `{"id": value["id"]}` for a `shop.Order` input with the unknown fields 3 and 7
- **THEN** KSML logs `Python function enrich_order returned shop.Order without the unknown fields [3, 7] of its input; they are not written. Change the dict that the function got to keep them`

#### Scenario: Reducer
- **WHEN** a reducer returns one of its two values, and both have the same unknown field numbers with other values
- **THEN** KSML logs no warning

#### Scenario: Keys in stores and internal topics
- **WHEN** a pipeline groups records by a Protobuf key, or reads them as a table, and two keys have the same fields but other unknown fields
- **THEN** KSML reads the keys without the unknown fields, and counts them as one key or keeps them as one row

## MODIFIED Requirements

### Requirement: Records are read with the message of the stream
KSML SHALL read a Protobuf key or value itself, with the message of the stream, and SHALL call the schema registry for a read only once per schema id, for the check of the producer's schema. With `apicurio_protobuf`, a record SHALL hold the magic byte `0x00`, the 4-byte content id, the message name and the message. A record without this header SHALL fail. A record with another message name than the message of the stream SHALL fail with `writerSchemaCheck: fail`, and with `warn` SHALL be read with the message of the stream, with one warning for each name.

#### Scenario: Record in the Apicurio format
- **WHEN** a stream of the message `SensorData` gets a record with the magic byte, a 4-byte content id, the message name `SensorData` and a valid message
- **THEN** the Python function gets a dict with the fields of the message, and the registry is called once for the schema id of the record

#### Scenario: Schema id in a Kafka header
- **WHEN** a producer writes the schema id in a Kafka header and not in the record
- **THEN** the read of the record fails

#### Scenario: Another message name
- **WHEN** a stream of the message `SensorData` gets a record with the message name `Order`, and the notation has `writerSchemaCheck: fail`
- **THEN** the read fails with an error that names both messages

### Requirement: Notation settings accept only what is built
A Protobuf notation entry SHALL accept the settings `wireFormat` (`apicurio` or `confluent`, default `apicurio`), `extraFields` (`fail` or `drop`, default `fail`) and `writerSchemaCheck` (`fail` or `warn`, default `fail`). KSML SHALL stop at startup on a value that it does not know, and on the values `confluent` and `drop`, which are not built yet.

#### Scenario: Default values
- **WHEN** a notation entry of type `apicurio_protobuf` sets none of the three settings
- **THEN** KSML starts, reads the Apicurio format and fails on extra fields

#### Scenario: Value that is not built yet
- **WHEN** a notation entry sets `extraFields: drop`
- **THEN** KSML stops at startup with an error that names the setting and the value
