# protobuf-internal-topics Specification

## Purpose
How KSML writes Protobuf keys and values in its internal topics and state stores, and which joins and store lookups of Protobuf keys stop KSML at startup.

## Requirements

### Requirement: Internal topics and stores hold the KSML header
KSML SHALL write Protobuf keys and values in its internal topics (repartition topics, changelog topics and the subscription topics of foreign key joins) and in its state stores with a header of its own. A value SHALL hold the marker byte `02`, the 8-byte id of the message descriptor and the message. A key SHALL hold the marker byte `02` and the message, so that its bytes change only when the key message changes.

#### Scenario: Value in a changelog topic
- **WHEN** an aggregate with a Protobuf value writes to its changelog topic
- **THEN** the value starts with the byte `02`, then 8 bytes of the descriptor id, then the message

#### Scenario: Key in a repartition topic
- **WHEN** a `groupBy` with a Protobuf key writes to its repartition topic
- **THEN** the key starts with the byte `02`, then the message

### Requirement: The reader accepts the marker bytes 02 to 07
When KSML reads a Protobuf key or value from an internal topic or a state store, it SHALL accept a first byte from `02` to `07`. Any other first byte SHALL fail the read with an error that names the byte.

#### Scenario: Record of the registry format
- **WHEN** a changelog topic holds a value that starts with the byte `00`
- **THEN** the read fails with an error that says the first byte is `00` and that KSML writes a marker byte from `02` to `07`

### Requirement: No registry for internal topics and stores
KSML SHALL NOT call the schema registry when it reads or writes a Protobuf key or value of an internal topic or a state store, and SHALL NOT register a subject for an internal topic.

#### Scenario: Auto-registration is off
- **WHEN** a stateful pipeline with Protobuf values runs against a registry with auto-registration off, and the subjects of its user topics exist
- **THEN** the pipeline works, and the registry has no subject for a repartition or changelog topic

### Requirement: Stores on a source topic keep the bytes of the producer
A table whose store uses its own topic as changelog, and a global table, SHALL keep the keys and values as the producer wrote them, in the format of the registry.

#### Scenario: Table that uses its own topic as changelog
- **WHEN** a table reads Protobuf values from the topic `customers`, and its store uses `customers` as its changelog
- **THEN** the store holds the values with the header of the registry format, and KSML reads them with that header

### Requirement: Joins of Protobuf keys of two writers stop at startup
The Protobuf key bytes that KSML writes differ from the bytes that another application wrote to a source topic. KSML SHALL stop at startup when a definition would compare these two kinds of key bytes, in each of these cases:

- a join of a stream that reads Protobuf keys from its topic with a stream whose key KSML wrote, or will write at the join because a step before it changed the key or was a `punctuate` step;
- a join of a stream that merges a stream that reads Protobuf keys from its topic with a stream that went through a `repartition` or `groupBy` step;
- a join with a table that reads Protobuf keys from its topic;
- a join with a global table that reads Protobuf keys from its topic;
- a foreign key join of a table made from Protobuf keys of a source topic;
- a Python function that reads the store of such a table or global table.

The error SHALL name the join or the function, the table when there is one, and the way out.

#### Scenario: Source stream joined with a rekeyed stream
- **WHEN** a stream that reads Protobuf keys from its topic is joined with a stream whose Protobuf key comes from `transformKey`
- **THEN** KSML stops at startup, and the error says to read the first stream through a `repartition` step too, or to use a key that is not Protobuf

#### Scenario: Source stream joined after a punctuate step
- **WHEN** a stream that reads Protobuf keys from its topic goes through a `punctuate` step and is then joined with another stream that reads Protobuf keys from its topic
- **THEN** KSML stops at startup, because Kafka Streams repartitions the first stream at the join and KSML writes its keys

#### Scenario: Merge that the join repartitions
- **WHEN** a stream that reads Protobuf keys from its topic is merged with a stream whose Protobuf key comes from `transformKey`, and the merged stream is joined with a stream that went through a `repartition` step
- **THEN** KSML starts, because Kafka Streams repartitions the whole merged stream at the join and KSML writes all its keys

#### Scenario: Merge with a repartitioned stream
- **WHEN** a stream that reads Protobuf keys from its topic is merged with a stream that went through a `repartition` step, and the merged stream is joined
- **THEN** KSML stops at startup, and the error says to add a `repartition` step after the merge

#### Scenario: Both streams go through a repartition step
- **WHEN** both streams of the join go through a `repartition` step
- **THEN** KSML starts and the records join

#### Scenario: Join with a table
- **WHEN** a stream is joined with a table that reads Protobuf keys from its topic
- **THEN** KSML stops at startup, and the error says to read the topic as a stream, add a `repartition` step and make it a table with `toTable` and `logging: true`

#### Scenario: Join with a table and a source stream
- **WHEN** the stream on the other side of that join reads Protobuf keys from the topic `orders`
- **THEN** the error also says to read `orders` through a `repartition` step

#### Scenario: Join with a global table
- **WHEN** a stream is joined with a global table that reads Protobuf keys from its topic
- **THEN** KSML stops at startup, and the error says to copy the topic with a KSML pipeline that changes the key to a type that is not Protobuf, and to read the global table from the new topic

#### Scenario: Store lookup from Python
- **WHEN** a Python function declares the store of a table that reads Protobuf keys from its topic
- **THEN** KSML stops at startup with an error that names the function and the table

#### Scenario: Keys that are not Protobuf
- **WHEN** the same joins use string keys and Protobuf values
- **THEN** KSML starts
