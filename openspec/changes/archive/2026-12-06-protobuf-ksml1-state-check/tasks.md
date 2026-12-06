## 1. Topics with Protobuf data

- [x] 1.1 Add `ProtobufInternalTopics`, which keeps each repartition and changelog topic with a Protobuf key or value
- [x] 1.2 Fill it from `TopologyBuildContext` and `OperationChain`, and give it out through `TopologyGenerator.protobufInternalTopics()`
- [x] 1.3 Add cases to `ProtobufInternalTopicsTest` for stores, repartition steps and topics without Protobuf

## 2. The check

- [x] 2.1 Add `ProtobufKsml1StateCheck` with tests on a mock consumer: old data, new data, empty topic, missing topic, tombstones, a timeout, several topics, a consumer that can not be created
- [x] 2.2 Call it from `KafkaStreamsRunner` after the other startup checks

## 3. Docs

- [x] 3.1 Describe the check, and what it does not see, in `docs/migration-to-2.0.0.md`
- [x] 3.2 Add a sentence to the 2.0 section of `docs/release-notes.md`

## 4. Verify

- [x] 4.1 Run the Protobuf tests of `ksml` and `ksml-runner`
- [x] 4.2 Start an application with Protobuf state of KSML 1.3.2 on this version, with real Kafka and Apicurio, and check that it stops and names the topics
- [x] 4.3 Reset the application and check that it starts
