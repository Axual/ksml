# protobuf-notation Specification

## Purpose
How KSML reads and writes Protobuf keys and values of user topics: which records and values fail, how a message looks in Python, and which notation settings exist.

## Requirements

### Requirement: A Protobuf type names a message of a local schema
A Protobuf key or value type SHALL name a message, not a file. At startup KSML SHALL read all `.proto` files and `.desc` descriptor sets of the schema directory and its sub-folders once, following symbolic links, skipping files and folders whose name starts with a dot, reading each real file once, and skipping a link loop with a warning. An `import` path SHALL start at the schema directory. KSML SHALL find the message in two steps: first the name as a full name that is not also the end of another full name, then the name as the end of exactly one full name, cut at a dot. A name with a leading dot SHALL be a full name only. A nested message SHALL be found like any other message. Messages of the package `google.protobuf` SHALL NOT be found by a name. KSML SHALL stop at startup, with an error that says so, when a Protobuf type has no message name, when the name fits more than one message (the error lists each message with its file and proposes a longer name), when the name is only the name of a file, and when two files declare the same full name. A `.proto` file that does not parse SHALL be left out with a warning, and a name that is not the full name of a read message SHALL then stop KSML. A proto2 group or an `edition` line in a `.proto` file, and a descriptor set with an Edition, SHALL stop KSML with an error that names the file. A descriptor set SHALL win over a `.proto` file with the same path.

#### Scenario: Type with a message name
- **WHEN** a stream has `valueType: protobuf:shop.SensorData` and a file of the schema directory declares the message `SensorData` in `package shop;`
- **THEN** KSML reads and writes the values of the stream with that message

#### Scenario: Short name
- **WHEN** a stream has `valueType: protobuf:Order`, and only `shop.Order` ends with `Order`
- **THEN** KSML uses `shop.Order`

#### Scenario: Ambiguous name
- **WHEN** a stream has `valueType: protobuf:Order`, and `anything.proto` declares `shop.Order` and `order_v2.proto` declares `shop.v2.Order`
- **THEN** KSML stops at startup with `Protobuf schema 'Order' is ambiguous: shop.Order (anything.proto), shop.v2.Order (order_v2.proto). Use a longer name, for example 'shop.Order' or 'v2.Order'.`

#### Scenario: File name
- **WHEN** a stream has `valueType: protobuf:order_v2` and no message has that name
- **THEN** KSML stops at startup with an error that says `order_v2` is the name of a file

#### Scenario: ConfigMap mount
- **WHEN** the schema directory is a Kubernetes ConfigMap mount, with the files in a hidden folder and links to them
- **THEN** KSML reads each file once and finds its messages

#### Scenario: Type without a message name
- **WHEN** a stream has `valueType: protobuf`
- **THEN** KSML stops at startup with an error that says the notation has no Protobuf message for the value type, and to name a message from a `.proto` file in the schema directory

### Requirement: Records are read with the message of the stream
KSML SHALL read a Protobuf key or value itself, with the message of the stream, and SHALL call the schema registry for a read only once per schema id, for the check of the producer's schema. With `apicurio_protobuf`, a record SHALL hold the magic byte `0x00`, the 4-byte content id, the message name and the message. With `wireFormat: confluent`, the message indexes of the Confluent format SHALL take the place of the message name, and KSML SHALL write the indexes `[0]` as the single byte `0x00`. When a reader would find another message at the indexes that the serializer writes (a part of the package name is also the name of a top-level message), KSML SHALL stop at startup, with every registry setting. A record without this header SHALL fail. A record with another message name than the message of the stream SHALL fail with `writerSchemaCheck: fail`, and with `warn` SHALL be read with the message of the stream, with one warning for each name.

#### Scenario: Record in the Apicurio format
- **WHEN** a stream of the message `SensorData` gets a record with the magic byte, a 4-byte content id, the message name `SensorData` and a valid message
- **THEN** the Python function gets a dict with the fields of the message, and the registry is called once for the schema id of the record

#### Scenario: Schema id in a Kafka header
- **WHEN** a producer writes the schema id in a Kafka header and not in the record
- **THEN** the read of the record fails

#### Scenario: Confluent wire format
- **WHEN** a notation of type `apicurio_protobuf` sets `wireFormat: confluent`, and a pipeline writes the nested message `Order.Line`
- **THEN** the record holds the magic byte, the content id and the message indexes of `Order.Line`, and a Confluent deserializer reads it through the Confluent API of Apicurio

#### Scenario: Package name hides the message
- **WHEN** a notation with the Confluent wire format writes `Order.Item` of a schema with `package Order;` and the top-level messages `Item` and `Order`, also with `apicurio.registry.auto-register: true`
- **THEN** KSML stops at startup with an error that names the indexes and the message that a reader finds there

#### Scenario: Another message name
- **WHEN** a stream of the message `SensorData` gets a record with the message name `Order`, and the notation has `writerSchemaCheck: fail`
- **THEN** the read fails with an error that names both messages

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

### Requirement: A field that the message does not have fails on write
When KSML writes a Protobuf key or value, a field that the message does not have SHALL fail the record, also inside a nested message, unless the notation sets `extraFields: drop`. The error SHALL list all such fields in one line. KSML SHALL skip keys that start with `@`, and the 1.x keys `@type` and `@schema`. When the field has the name of a `oneof`, the error SHALL name the members of the `oneof`. With `extraFields: drop`, KSML SHALL write the record without these fields, log them once per pattern and then at most once a minute with a count (a field in a list or a map is named without its index or key, for example `items[].note`), and count them in `protobuf_dropped_fields` with the reason `extra-field`. When the fields of the source are known at startup (a stream with a schema), KSML SHALL check them at startup: with `fail` it SHALL stop, with `drop` it SHALL log the fields once. A field that the producer's schema has and the local schema does not have is an unknown field, not an extra field, so `extraFields` SHALL NOT apply to it.

#### Scenario: Extra field
- **WHEN** a Python function returns `{"name": "s1", "colour": "red"}` for a message that has only the field `name`
- **THEN** the write fails with an error that names the message and the field `colour`

#### Scenario: Extra field with drop
- **WHEN** the notation sets `extraFields: drop` and a Python function returns `{"name": "s1", "colour": "red"}` for a message that has only the field `name`
- **THEN** KSML writes `{"name": "s1"}`, logs the field `colour` and counts it with the reason `extra-field`

#### Scenario: Extra field of an Avro stream
- **WHEN** an Avro stream with the field `note` goes to a Protobuf `to` whose message has no field `note`, with `extraFields: fail`
- **THEN** KSML stops at startup with an error that names the message and the field `note`

#### Scenario: Field of a newer producer
- **WHEN** a producer writes `shop.Order` with field 5, the local `shop.Order` does not have field 5, the notation sets `extraFields: fail`, and a pipeline writes the record to a topic of `shop.Order`
- **THEN** KSML writes field 5 back as an unknown field and the record does not fail

#### Scenario: Name of a oneof
- **WHEN** a Python function returns `{"payload": "hello"}` for a message with a `oneof payload` that has the members `text` and `count`
- **THEN** the write fails with an error that says `payload` is a `oneof` and names the members `text` and `count`

### Requirement: A value must fit its field
KSML SHALL NOT change the type of a value before it writes it to a Protobuf field. A number that does not fit the field, and a value of another type than the field, SHALL fail the record. Two kinds of text SHALL be accepted: base64 text for a `bytes` field, and the texts `NaN`, `Infinity` and `-Infinity` for a `float` or `double` field. A whole number SHALL be accepted for a `float` or `double` field, and is rounded when the field can not hold it exactly.

#### Scenario: Number out of range
- **WHEN** a Python function returns `-1` for a `uint32` field
- **THEN** the write fails

#### Scenario: Text in a number field
- **WHEN** a Python function returns the string `"5"` for an `int64` field
- **THEN** the write fails with an error that names the field and both types

#### Scenario: Float in an integer field
- **WHEN** a Python function returns `3.0` for an `int32` field
- **THEN** the write fails

#### Scenario: Text for a bytes field
- **WHEN** a Python function returns the string `"dGVzdA=="` for a `bytes` field
- **THEN** KSML writes the 4 bytes of `test`

#### Scenario: Text that is not base64
- **WHEN** a Python function returns the string `"not base64!"` for a `bytes` field
- **THEN** the write fails

### Requirement: Well-known types are plain values
When KSML reads a Protobuf message, a field of a wrapper type (`DoubleValue`, `FloatValue`, `Int64Value`, `UInt64Value`, `Int32Value`, `UInt32Value`, `BoolValue`, `StringValue`, `BytesValue`) SHALL be its value, and SHALL NOT be in the struct when it is not set. A `Struct` SHALL be a map, a `Value` one value, and a `ListValue` a list, with every number as a double and `null_value` as null. `Timestamp`, `Duration`, `Any`, `FieldMask` and `Empty` SHALL stay structs of their fields. On write, a wrapper field SHALL take its value, null for not set, or a struct with the field `value`; a 0 SHALL be written as a set wrapper. A `Struct`, `Value` or `ListValue` field SHALL take the same form as it is read in; a null that is present for a `Value` field SHALL be written as `null_value`, and an integer that a double can not hold exactly SHALL fail the record. A `Timestamp` field SHALL also take an RFC 3339 text, and a `Duration` field a text such as `1.5s`; other text SHALL fail the record.

#### Scenario: Wrapper read
- **WHEN** KSML reads a message whose `Int64Value` field holds 5
- **THEN** Python sees `5` for the field

#### Scenario: Wrapper set to 0
- **WHEN** a Python function returns `0` for an `Int64Value` field
- **THEN** KSML writes the wrapper as set, and a reader sees `0`, not a missing field

#### Scenario: Struct read and write
- **WHEN** a Python function returns `{"a": 1, "b": [True, None]}` for a `Struct` field
- **THEN** KSML writes the `Struct`, and reads it back as `{"a": 1.0, "b": [True, None]}`

#### Scenario: Integer that a double can not hold
- **WHEN** a Python function returns `{"n": 2**53 + 1}` for a `Struct` field
- **THEN** the write fails with an error that names the field path

#### Scenario: Timestamp from text
- **WHEN** a Python function returns `"2026-11-28T10:00:00.5Z"` for a `Timestamp` field
- **THEN** KSML writes the seconds and 500000000 nanos

### Requirement: Each member of a oneof is a field
A `oneof` SHALL show in KSML data as one field for each of its members, under the name of the member. A member that is not set SHALL NOT be in the dict that Python gets. A write with two set members of one `oneof` SHALL fail.

#### Scenario: Read a oneof
- **WHEN** a Python function receives a message whose `oneof payload` has the member `text` set to `"hello"`
- **THEN** the dict has the key `text` with the value `"hello"`, and has no key `payload` and no key `count`

#### Scenario: Two set members
- **WHEN** a Python function returns `{"text": "hello", "count": 3}` for that message
- **THEN** the write fails

### Requirement: A field takes its name or its JSON name
On write, a field SHALL be filled by its name or by its JSON name. Data that holds both names of one field SHALL fail. KSML SHALL write map entries sorted by key.

#### Scenario: JSON name
- **WHEN** a Python function returns `{"byU32": 5}` for a message with the field `by_u32`
- **THEN** KSML writes `5` to the field `by_u32`

#### Scenario: Both names
- **WHEN** a Python function returns `{"by_u32": 5, "byU32": 6}`
- **THEN** the write fails

#### Scenario: Map order
- **WHEN** two Python functions return the same map entries in another dict order
- **THEN** both records have the same bytes

### Requirement: An enum number must be a value of a closed enum
A number written to an enum field SHALL be a value of the enum when the enum is closed (proto2). An open enum (proto3) SHALL also take a number that the enum does not list.

#### Scenario: Closed enum
- **WHEN** a Python function returns `7` for a proto2 enum field whose values are `0` and `1`
- **THEN** the write fails

#### Scenario: Open enum
- **WHEN** a Python function returns `7` for a proto3 enum field whose values are `0` and `1`
- **THEN** KSML writes the number `7`

### Requirement: Nesting is limited to 100 levels
A write of a message that is nested deeper than 100 levels SHALL fail.

#### Scenario: Deep recursion
- **WHEN** a Python function returns a recursive message with 101 levels
- **THEN** the write fails

### Requirement: Function results are checked on return
KSML SHALL check the result of a Python function with a Protobuf `resultType` against the message when the function returns. The error SHALL name the function.

#### Scenario: Wrong result
- **WHEN** a function with `resultType: protobuf:SensorData` returns a dict with a field that the message does not have
- **THEN** KSML fails at the return of the function, with an error that names the function, the message and the field

### Requirement: Write errors name the place
A failed Protobuf write SHALL give an error that names the notation, whether the key or the value failed, the topic, the message and the path of the field.

#### Scenario: Wrong value in a field
- **WHEN** a string is written to the `int64` field `value` of the message `sensor.Sensor` on the topic `sensors`
- **THEN** the error is `Notation protobuf can not write the value of a record to topic sensors: Protobuf message sensor.Sensor, field 'value': can not write string to a field of type int64`

### Requirement: Protobuf errors are counted and follow error handling
KSML SHALL count each Protobuf record that it can not read or write in the counter `ksml_protobuf_errors_total`, with the labels `topic`, `direction` (`read` or `write`) and `reason` (`header`, `parse`, `value`, `extra-field`, `registry` or `schema`, the last when no registered version has the shape of the local message). The `topic` label SHALL be `none` when the result of a Python function fails its check. After a read error KSML SHALL follow `errorHandling.consume`, and after a write error `errorHandling.produce`, except when the schema registry can not be reached: then KSML stops.

#### Scenario: Record without a header
- **WHEN** a stream gets a record without the magic byte
- **THEN** the counter goes up with `direction` `read` and `reason` `header`, and KSML follows `errorHandling.consume`

#### Scenario: Extra field on write
- **WHEN** a write fails on a field that the message does not have
- **THEN** the counter goes up with `direction` `write` and `reason` `extra-field`, and KSML follows `errorHandling.produce`

### Requirement: A schema registry that can not be reached stops KSML
A Protobuf notation SHALL call its schema registry with the settings of its serde: the URL, the authentication, TLS and mTLS, the proxy and the subject naming strategy. Each call SHALL end after 10 seconds, retries of the registry client included. When a Confluent notation sets `http.read.timeout.ms` or `http.connect.timeout.ms` above 10000, the call SHALL end after the larger value. A read SHALL NOT call the registry. A timeout, HTTP 401, HTTP 403, HTTP 5xx, a TLS error or a network error SHALL mean that the registry can not be reached: KSML SHALL stop, also when the error handler is set to `continueOnFail`. HTTP 404 for the schema id that a write uses (Confluent `use.schema.id`), and a record header that KSML can not read, SHALL be an error of the record, and KSML SHALL follow the error handler. The first line of the error SHALL name the registry, the subject or the schema id, and the cause. Avro and JSON Schema notations SHALL keep their behavior.

#### Scenario: Wrong password
- **WHEN** a Protobuf notation writes a record and the registry answers HTTP 401
- **THEN** KSML stops, also with `errorHandling.produce` set to `continueOnFail`, and the first line of the error names the registry URL, the subject, `HTTP 401` and the notation whose settings to check

#### Scenario: Certificate that KSML does not trust
- **WHEN** the registry has a TLS certificate that is not in the trust store of the notation
- **THEN** KSML stops, and the first line of the error says that the registry refused the TLS connection

#### Scenario: Registry does not answer
- **WHEN** the registry does not answer a call within 10 seconds
- **THEN** KSML stops, and the first line of the error says that the registry did not answer within 10 seconds

#### Scenario: Unknown schema id
- **WHEN** a write with the Confluent Protobuf serde and `use.schema.id` names a schema id that the registry does not know (HTTP 404)
- **THEN** KSML follows `errorHandling.produce`, because the schema of the record is not in the registry

#### Scenario: Read with the registry down
- **WHEN** KSML reads a Protobuf record of a schema id that it did not check yet, while the registry can not be reached
- **THEN** with `writerSchemaCheck: fail` KSML stops, and with `warn` KSML reads the record with the local schema without the check and tries the check again after 5 minutes

### Requirement: A topic that KSML does not own gets the id of the matching version
When a Protobuf notation may not register schemas, KSML SHALL write the schema id of a version that the owner of the subject registered. For `apicurio_protobuf` this SHALL apply when `apicurio.registry.auto-register` is false and neither `apicurio.registry.find-latest: true` nor `apicurio.registry.artifact.version` is set. For `confluent_protobuf` this SHALL apply when `auto.register.schemas` is false and none of `use.latest.version`, `use.schema.id`, `use.schema.guid` and `use.latest.with.metadata` is set. KSML SHALL read the versions of the subject at startup, or at the first record of a topic that a topic name extractor gives, and SHALL take the newest version whose message has the same shape as the local message: the same field numbers, exact types, labels, presence, `oneof` membership, enum numbers, map types, names and syntax, for the message and every type it reaches. Comments, layout, the order of nested types and options other than `packed` and `map_entry` SHALL NOT count. KSML SHALL skip versions that it can not parse, disabled versions, and versions for which the registry answers HTTP 404, also when the 404 is for a schema that the version imports. Other registry errors SHALL NOT be skipped. When no version matches, KSML SHALL stop at startup with an error that names the topic, the subject and the first difference. KSML SHALL NOT register a schema into the subject. The Apicurio notation SHALL write with its schema check off and with one serializer per topic. The Confluent notation SHALL first look the schema up with `normalize.schemas: true`, SHALL compare the shapes when the registry answers `40403`, and SHALL write with `use.schema.id` and `normalize.schemas: false`. The Confluent notation SHALL use the subject of the Confluent serializer, in the context that `context.name.strategy` gives, and SHALL write with the registered schema of the matching version and its references, so that it does not look up imported files by their text.

#### Scenario: Owner registered another text of the same message
- **WHEN** the owner registered the message with other comments, options and layout, and KSML writes the value of a record to the topic
- **THEN** the record carries the id of that version, and the Apicurio or Confluent deserializer of the owner and KSML's own reader read it

#### Scenario: Owner adds a field
- **WHEN** the owner registers a new version with one more field, and KSML starts again
- **THEN** KSML keeps writing the id of the version that has the shape of its local message

#### Scenario: No matching version
- **WHEN** no registered version has the shape of the local message, for example because field 2 has another type
- **THEN** KSML stops at startup, and the error names the topic, the subject and the field that differs

#### Scenario: Topic from a topic name extractor
- **WHEN** a `toTopicNameExtractor` step writes to a topic that KSML does not own
- **THEN** KSML finds the matching version at the first record of that topic, and follows `errorHandling.produce` when no version matches, and asks the registry again 30 seconds later

#### Scenario: Confluent subject in a context
- **WHEN** `context.name.strategy` puts the subjects of a Confluent notation in a context, and the owner registered the message in that context
- **THEN** KSML writes the id of the matching version in that context

#### Scenario: Imported file with another text
- **WHEN** the local `.proto` file imports another file, and the owner registered that file as a reference under another subject and with other comments
- **THEN** KSML writes the id of the matching version, and the Confluent deserializer of the owner reads the record

### Requirement: Definitions that mix Protobuf messages stop at startup
KSML SHALL stop at startup when a pipeline writes a stream of one Protobuf message to a topic of another Protobuf message, when a `union` holds two Protobuf message types, and when a topic with `apicurio_protobuf` and the default `wireFormat: apicurio` has a nested message as its key or value type.

#### Scenario: Another message on the topic
- **WHEN** a pipeline with values of the message `Order` writes to a topic with `valueType: protobuf:Invoice`
- **THEN** KSML stops at startup, also when both messages have the same fields

#### Scenario: Union of two messages
- **WHEN** a type is `union(protobuf:Order, protobuf:Invoice)`
- **THEN** KSML stops at startup

#### Scenario: Nested message
- **WHEN** a topic with `apicurio_protobuf` has the value type `Order.Item`
- **THEN** KSML stops at startup, with an error that proposes `wireFormat: confluent`

### Requirement: Notation settings accept only what is built
A Protobuf notation entry SHALL accept the settings `wireFormat` (`apicurio` or `confluent`, default `apicurio`), `extraFields` (`fail` or `drop`, default `fail`) and `writerSchemaCheck` (`fail` or `warn`, default `fail`). KSML SHALL stop at startup on a value that it does not know.

#### Scenario: Default values
- **WHEN** a notation entry of type `apicurio_protobuf` sets none of the three settings
- **THEN** KSML starts, reads the Apicurio format and fails on extra fields

#### Scenario: Unknown value
- **WHEN** a notation entry sets `wireFormat: protobuf`
- **THEN** KSML stops at startup with an error that names the setting and the value
