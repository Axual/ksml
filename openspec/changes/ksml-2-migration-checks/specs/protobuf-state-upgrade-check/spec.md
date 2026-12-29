## MODIFIED Requirements

### Requirement: The check is limited in records and time
For each topic, the check SHALL read at most 100 records that have no Protobuf bytes, and SHALL take at most 5 seconds, but never more than the time that is left of the shared deadline of the startup checks (see the `migration-checks` specification). A topic without a Protobuf key or value in these records SHALL NOT stop KSML.

#### Scenario: Only tombstones
- **WHEN** the first 100 records of a topic are tombstones
- **THEN** the check stops reading that topic and KSML starts

#### Scenario: Little time left
- **WHEN** 2 seconds are left of the shared deadline when the check starts on a topic
- **THEN** the check reads that topic for at most 2 seconds

### Requirement: A failed check does not stop KSML
When KSML can not read a topic within the time limit, it SHALL log a warning that names the topic, and SHALL still check the other topics. When the shared deadline of the startup checks ends during the check, KSML SHALL log a warning that names the topics it did not read, and go on. When KSML can not create the consumer of the check, it SHALL log a warning that names all topics of the check. In these cases the failed check SHALL NOT stop KSML.

#### Scenario: Consumer that can not be created
- **WHEN** the consumer of the check can not be created
- **THEN** KSML logs a warning that names the topics it did not check, and starts

#### Scenario: Topic that can not be read
- **WHEN** the read of one topic fails, and the other topics hold no data of KSML 1.x
- **THEN** KSML logs a warning that names the topic, and starts

#### Scenario: One topic fails and another has old data
- **WHEN** the read of one topic fails, and another topic holds Protobuf data of KSML 1.x
- **THEN** KSML logs the warning and stops with an error that names the other topic

#### Scenario: Deadline ends during the check
- **WHEN** the shared deadline ends before the check read all topics, and the topics it read hold no data of KSML 1.x
- **THEN** KSML logs a warning that names the topics it did not read, and the check doesn't stop KSML

### Requirement: KSML keeps the descriptors of its Protobuf state
Before Kafka Streams starts, and only after all startup checks that can stop the start passed (see the `migration-checks` specification), KSML SHALL write each Protobuf key and value descriptor of each state store, `suppress` buffer, changelog topic and repartition topic of the topology to the compacted topic `<application.id>-ksml-descriptors`, once per descriptor id. KSML SHALL create the topic with one partition and `cleanup.policy=compact` when it does not exist. When KSML can not create or read the topic within the time that is left of the shared deadline of the startup checks, or does not get the ack of a write within 10 seconds or that time left, whichever is longer, it SHALL stop with an error that names the topic. When the topic exists with another `cleanup.policy`, KSML SHALL log a warning. A table store that uses its source topic as changelog, and a global table store, SHALL NOT be part of the check.

#### Scenario: First start
- **WHEN** an application with a Protobuf aggregate starts for the first time
- **THEN** KSML creates the topic and writes the key and value descriptors of the store

#### Scenario: No Protobuf state
- **WHEN** a definition uses Protobuf only in a stateless pipeline
- **THEN** KSML does not create or read the topic

#### Scenario: Another check stops
- **WHEN** an application with a Protobuf aggregate starts, and C2 stops on records in an unused repartition topic
- **THEN** KSML does not create, read or write the topic

#### Scenario: No time left
- **WHEN** the shared deadline ended during the Protobuf 1.x check
- **THEN** the descriptor check stops with an error that names the topic
