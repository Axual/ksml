# schema-id-headers Specification

## Purpose
Which Kafka headers KSML removes before it writes a record to an output topic, a repartition topic or a state store, so that a reader never finds the schema id of the input record.

## Requirements

### Requirement: Schema id headers are removed before a write to an output topic
Before KSML writes a record to an output topic with `to` or `toTopicNameExtractor`, it SHALL remove these headers, for every format and every notation:

- `__key_schema_id` and `__value_schema_id`
- every header whose name starts with `apicurio.key.` or `apicurio.value.`
- `apicurio.protobuf.type` and `apicurio.protobuf.type.key`
- every header name that a notation sets with a setting `apicurio.registry.headers.*.name`

KSML SHALL remove them on a copy of the headers, so that other children of the same step keep theirs.

When the key or the value of the output is written as `bytes`, KSML SHALL keep the schema id headers of that side (the `key` or the `value` names above), because it writes these bytes unchanged.

#### Scenario: Stale Apicurio and Confluent headers
- **WHEN** a record with the headers `apicurio.value.globalId`, `apicurio.value.contentId` and `__value_schema_id` goes to a `to` step
- **THEN** the output record has none of these headers

#### Scenario: Renamed header
- **WHEN** a notation sets `apicurio.registry.headers.value.globalId.name: my.value.id` and a record with the header `my.value.id` goes to a `to` step
- **THEN** the output record does not have the header `my.value.id`

#### Scenario: Value written as bytes
- **WHEN** a record with the headers `__key_schema_id` and `__value_schema_id` goes to a `to` step with `keyType: string` and `valueType: bytes`
- **THEN** the output record has the header `__value_schema_id` and not `__key_schema_id`

#### Scenario: Topic name extractor
- **WHEN** a record with stale schema id headers goes to a `toTopicNameExtractor` step
- **THEN** the output record has none of these headers, and the topic name extractor does not see them

### Requirement: Other headers stay
KSML SHALL keep every other header, in the same order, also more than one header with the same name.

#### Scenario: Trace header
- **WHEN** a record with the headers `traceparent` and `__value_schema_id` goes to a `to` step
- **THEN** the output record has the header `traceparent` and not `__value_schema_id`

### Requirement: One schema id header with the new id
When the serializer of the output writes a schema id header, the output record SHALL have exactly one schema id header, with the id that the serializer wrote.

#### Scenario: Confluent header serializer
- **WHEN** a notation uses `HeaderSchemaIdSerializer` and the input record has a `__value_schema_id` header with another id
- **THEN** the output record has one `__value_schema_id` header, with the id of the output schema

### Requirement: Schema id headers are removed before a stream is written to a repartition topic or a store
Before these steps, KSML SHALL remove the same headers from the records of a stream, with the same `bytes` rule:

- `groupBy` and `groupByKey` on a stream
- `repartition`
- `toTable`
- `join`, `leftJoin` and `outerJoin` of two streams, on both streams
- `join` and `leftJoin` of a stream with a table, on the stream

#### Scenario: Repartition topic
- **WHEN** a record with a `__value_schema_id` header goes to a `repartition` step after a step that changed its value into another schema
- **THEN** the record in the repartition topic has no `__value_schema_id` header from the input record, and the step after the repartition reads the value with its new schema

### Requirement: Internal topics and stores that Kafka Streams writes itself are not changed
KSML SHALL NOT remove headers in the serializer of a state store or a changelog topic. The store and changelog topic of a table read from a topic, the repartition topic of `groupBy` on a table, and the stores of a join of two tables SHALL keep the headers of their records.

#### Scenario: Repartition topic of a table
- **WHEN** a `groupBy` on a table writes a record with a `__value_schema_id` header to its repartition topic
- **THEN** the record in the repartition topic still has the header
