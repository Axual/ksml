# protobuf-state-upgrade-check Specification

## Purpose
The checks at startup that stop KSML when an internal topic of the application holds Protobuf data that KSML 1.x wrote, or when the local `.proto` files would read the Protobuf data of its state stores and internal topics differently than they were written.

## Requirements

### Requirement: KSML stops on Protobuf data of KSML 1.x in internal topics
Before Kafka Streams starts, KSML SHALL read the oldest records of each changelog and repartition topic of the topology that holds Protobuf keys or values. When the first Protobuf key or value that it finds in a topic starts with the byte `00` or `01`, KSML 1.x wrote it, and KSML SHALL stop. The error SHALL name every such topic, and SHALL say to run the Kafka Streams application reset tool and to delete the local state.

#### Scenario: Changelog topic with old values
- **WHEN** the changelog topic of a store with Protobuf values holds a record whose value starts with the byte `00`
- **THEN** KSML stops before Kafka Streams starts, with an error that names the topic and the reset

#### Scenario: Several topics with old data
- **WHEN** a changelog topic and a repartition topic both hold Protobuf data of KSML 1.x
- **THEN** the error names both topics

#### Scenario: Data of this version
- **WHEN** the first Protobuf value of each topic starts with the marker byte `02`
- **THEN** KSML starts

#### Scenario: After a reset
- **WHEN** the internal topics do not exist or are empty
- **THEN** KSML starts

### Requirement: Only the Protobuf side of a record counts
The check SHALL look at the key only when the key type of the topic is Protobuf, and at the value only when the value type is Protobuf. A key or value that is absent or empty SHALL be skipped.

#### Scenario: String key and Protobuf value
- **WHEN** a changelog topic has string keys and Protobuf values, and its first key starts with the byte `00`
- **THEN** the check does not use the key, and decides on the value

#### Scenario: Tombstones first
- **WHEN** the first records of a topic with Protobuf values are tombstones, and the record after them holds a value that starts with the byte `00`
- **THEN** KSML stops and names the topic

### Requirement: The check is limited in records and time
For each topic, the check SHALL read at most 100 records that have no Protobuf bytes, and SHALL take at most 5 seconds. A topic without a Protobuf key or value in these records SHALL NOT stop KSML.

#### Scenario: Only tombstones
- **WHEN** the first 100 records of a topic are tombstones
- **THEN** the check stops reading that topic and KSML starts

### Requirement: A failed check does not stop KSML
When KSML can not read a topic within the time limit, it SHALL log a warning that names the topic, and SHALL still check the other topics. When KSML can not create the consumer of the check, it SHALL log a warning that names all topics of the check. In both cases the failed check SHALL NOT stop KSML.

#### Scenario: Consumer that can not be created
- **WHEN** the consumer of the check can not be created
- **THEN** KSML logs a warning that names the topics it did not check, and starts

#### Scenario: Topic that can not be read
- **WHEN** the read of one topic fails, and the other topics hold no data of KSML 1.x
- **THEN** KSML logs a warning that names the topic, and starts

#### Scenario: One topic fails and another has old data
- **WHEN** the read of one topic fails, and another topic holds Protobuf data of KSML 1.x
- **THEN** KSML logs the warning and stops with an error that names the other topic

### Requirement: Topologies without Protobuf in internal topics are not checked
When the topology has no changelog or repartition topic with a Protobuf key or value, KSML SHALL NOT create a consumer for the check.

#### Scenario: No Protobuf state
- **WHEN** a definition uses Protobuf only in a stateless pipeline
- **THEN** KSML starts without the check

### Requirement: KSML keeps the descriptors of its Protobuf state
Before Kafka Streams starts, KSML SHALL write each Protobuf key and value descriptor of each state store, `suppress` buffer, changelog topic and repartition topic of the topology to the compacted topic `<application.id>-ksml-descriptors`, once per descriptor id. KSML SHALL create the topic with one partition and `cleanup.policy=compact` when it does not exist. When KSML can not create, read or write the topic, it SHALL stop with an error that names the topic. When the topic exists with another `cleanup.policy`, KSML SHALL log a warning. A table store that uses its source topic as changelog, and a global table store, SHALL NOT be part of the check.

#### Scenario: First start
- **WHEN** an application with a Protobuf aggregate starts for the first time
- **THEN** KSML creates the topic and writes the key and value descriptors of the store

#### Scenario: No Protobuf state
- **WHEN** a definition uses Protobuf only in a stateless pipeline
- **THEN** KSML does not create or read the topic

### Requirement: KSML stops on an unsafe change of the local .proto
KSML SHALL compare the local descriptor of each store and internal topic with every descriptor that it kept for it, by the type rule of the writer schema check. An unsafe change SHALL stop KSML with an error that names the store or topic, the message, the field, and the two ways out: deploy a `.proto` that reads the data, or reset the application. A field with another name and the same number SHALL be logged at the first start with the new name and SHALL NOT stop KSML.

#### Scenario: Field type that reads differently
- **WHEN** a store value field changes from `int32` to `sint32`
- **THEN** KSML stops with an error that names the store and the field

#### Scenario: Safe change
- **WHEN** a field is added, a field is removed, or an `int32` field becomes `int64`
- **THEN** KSML starts and writes the new descriptor

#### Scenario: Renamed field
- **WHEN** a field gets another name at the same number
- **THEN** KSML logs the old and the new name and starts

#### Scenario: Suppress buffer
- **WHEN** the value field of a table that goes into `suppress` changes from `int32` to `sint32` and the buffer holds records
- **THEN** KSML stops with an error that names the suppress buffer

### Requirement: Empty state is not checked
When the changelog or repartition topic of a store or topic has no records and the store has no local data, KSML SHALL remove the descriptors that it kept for it and SHALL NOT check it. A persistent store with `logging: false` SHALL be checked when it has local data. KSML SHALL NOT remove the descriptors of a store without a changelog, because another instance can have its data.

#### Scenario: After a reset
- **WHEN** the application was reset with the Kafka Streams reset tool and its local state was deleted
- **THEN** KSML removes the old descriptors and starts with a changed `.proto`

#### Scenario: Store without changelog
- **WHEN** a persistent store with `logging: false` has local data and its value message changes in an unsafe way
- **THEN** KSML stops with an error that names the store and says that a reset also needs the descriptor topic deleted

#### Scenario: Instance without the local data of a store without changelog
- **WHEN** an instance without local files of a `logging: false` store starts with a changed `.proto`
- **THEN** KSML keeps the descriptors of that store and starts, and logs a warning that names the store and the field when the change would stop an instance with local data
