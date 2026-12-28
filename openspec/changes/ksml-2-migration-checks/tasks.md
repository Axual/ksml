## 1. Order of the startup steps

- [x] 1.1 Split `StoreUpgrade.prepare` into `check` and `apply`, and let `ProtobufKsml1StateCheck` return its problems
- [x] 1.2 Join the problems of all checks that can stop into one message, with a needed reset first
- [x] 1.3 Run the descriptor check after them, and change state last: window state, the local marker, then the marker in Kafka
- [x] 1.4 One shared deadline of 90 seconds after the JVM started, for all startup checks, also the descriptor check
- [x] 1.5 One topic listing on every start of every application, which stops when it fails
- [x] 1.6 At least 30 seconds for the checks after a slow start, and the limit as the runner setting `ksml.startupChecksTimeoutSeconds` with a Helm value

## 2. State topic and marker

- [x] 2.1 Create `<application.id>-ksml-state` when it is missing, with the settings of the Kafka Streams internal topics and `cleanup.policy=compact`
- [x] 2.2 Stop on a policy other than `compact`, and warn when the configs can't be read
- [x] 2.3 Read the records with `read_committed`, check `ksml/min-level` and the format version, and write the marker with `acks=all`
- [x] 2.4 Add the state topic to the name length check
- [x] 2.5 Write the marker again when the group has committed offsets on a topic that only 2.0 names

## 3. Checks

- [x] 3.1 C3: wait until the consumer group is empty, with `describeStreamsGroups` as fallback, and read the marker on each check
- [x] 3.2 Find the moved steps, stores and topics with the rule of Kafka Streams, for 1.x and 2.0
- [x] 3.3 C1: read the changelogs of moved stores, and check their local files until the local marker exists
- [x] 3.4 C2: read the unused topics and the repartition topics with moved steps from the committed offset
- [x] 3.5 Skip the reads of C1 and C2 when C3 stops, and name the topics to drain
- [x] 3.6 Read the marker again before a stop on C1, C2 or C3, and add the way out of the marker by hand
- [x] 3.7 Resolve `describeStreamsGroups` in `ResolvingAdmin`

## 4. Tests and docs

- [x] 4.1 Unit tests for each check, the state topic, the records, the deadline and the placement rule against the built topology
- [x] 4.2 Update the setup of the existing runner tests
- [x] 4.3 `MigrationChecksUpgradeIT` with a KSML 1.3.2 image
- [ ] 4.4 Run `upgrade-tests-nightly.yml` on the MR branch
- [x] 4.5 Describe the checks in the migration guide, the reference and the release notes, and list the keys of the state topic in `developerdocs/`
