## Why

KSML 1.x reads and writes Protobuf through the serdes of the schema registry and through several conversion steps of its own (Wire file elements, descriptors, dynamic messages, KSML data). This path drops data without a word: a field that the message does not have is left out, a value of the wrong type is changed to another type, and each stateful step registers a subject for its internal topic. It also calls the registry for every schema id it has not seen. KSML 2.0 is the release for breaking changes, so this change replaces the path with one mapper that works on the descriptor of the stream and fails on data that does not fit.

## What Changes

- **BREAKING**: A stream with a Protobuf type and a local `.proto` schema is read by KSML itself, with the message of that schema and without a registry call. A record without the Apicurio header in the record, or with another message name, fails.
- **BREAKING**: On write, a field that the message does not have fails, a number that does not fit its field fails, and KSML no longer changes the type of a value.
- **BREAKING**: A `oneof` shows in Python as one field for each member. The name of the `oneof` is no longer a field.
- **BREAKING**: The result of a Python function with a Protobuf `resultType` is checked when the function returns.
- **BREAKING**: KSML stops at startup when a pipeline writes one Protobuf message to a topic of another, when a `union` holds two Protobuf message types, and when a topic with `apicurio_protobuf` has a nested message as its type.
- **BREAKING**: Internal topics and state stores hold Protobuf keys and values with a header of KSML itself, and KSML calls no registry for them. State that KSML 1.x wrote can not be read.
- **BREAKING**: KSML stops at startup when a join or a store lookup would compare Protobuf key bytes that another application wrote with key bytes that KSML wrote.
- **BREAKING**: The old Protobuf classes are removed, among them `ProtobufSchema`, `ProtobufSchemaParser`, `ProtobufDataObjectMapper` and the Apicurio and Confluent `ProtobufFileElementDescriptorMapper`.
- New notation settings `wireFormat`, `extraFields` and `writerSchemaCheck`. This version accepts only their default values.
- New Prometheus counter `ksml_protobuf_errors_total`.
- The Helm chart mounts an in-memory volume on `/tmp`.

## Capabilities

### New Capabilities

- `protobuf-notation`: How KSML reads and writes Protobuf keys and values of user topics, which data fails, how a message looks in Python, and which notation settings exist.
- `protobuf-internal-topics`: How KSML writes Protobuf in internal topics and state stores, and which joins and store lookups of Protobuf keys stop KSML at startup.

### Modified Capabilities

None. `python-data-mapping` still holds: a dict made from a Protobuf message has only the fields of the message.

## Impact

- Code: `ksml-data-protobuf` (new `ProtoFileParser`, `ProtobufMessageMapper`, `ProtobufSerde`, `ProtobufSchemaLookup`, `ProtobufDescriptorSchemaMapper`, `ProtobufDescriptorIds`, `ProtobufInternalHeader`; the old mappers and parsers removed), `ksml-data-protobuf-apicurio` and `ksml-data-protobuf-confluent` (header readers), `ksml-data` (`Notation`, `NotationContext`, `NotationMetrics`, `InternalTopicNames`), `ksml` (`ProtobufKeyChecks`, `InternalTopics`, the join operations, `SchemaLibrary`, `UserTypeParser`, `PythonFunction`), `ksml-runner` (`NotationConfig`, `NotationFactories`, `KafkaStreamsRunner`, the metric).
- User definitions: Python code that reads or writes a `oneof` by its name, that returns fields the message does not have, or that returns values of another type than the field must change.
- State: an application with Protobuf data in state stores or internal topics must be reset, or get a new application id, before its first start on 2.0.0.
- Topologies: a join of Protobuf keys of a source topic with keys that KSML wrote needs a `repartition` step or a key that is not Protobuf.
- Tests: new unit tests in the three Protobuf modules, `ProtobufKeyChecksTest`, `ProtobufInternalTopicsTest`, `ProtobufWriteChecksTest`, `ProtobufErrorHandlingTest`, and the parity case `c36j`.
- Docs: `docs/migration-to-2.0.0.md`, `docs/release-notes.md`, `docs/reference/data-and-formats-reference.md`, `docs/reference/configuration-reference.md`, `docs/reference/metrics-reference.md`, `docs/ksml-runner-spec.json`, the Helm chart `README.md`.
- No change to the KSML language schema. Protobuf records on user topics keep the Apicurio format.
