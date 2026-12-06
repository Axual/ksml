## 1. Parser and descriptors

- [x] 1.1 Add `ProtoFileParser` with tests against descriptors made by `protoc` (nested messages, enums, maps, `oneof`, proto2, imports, well-known types)
- [x] 1.2 Add `ProtobufSchemaLookup`, `ProtobufDescriptorSchemaMapper`, `ProtobufStructSchema` and `ProtobufEnumSchema`
- [x] 1.3 Add `ProtobufDescriptorIds`
- [x] 1.4 Fail on a Protobuf type without a message name

## 2. Mapper and serde

- [x] 2.1 Add `ProtobufMessageMapper` with the write checks (extra fields, value types, number ranges, `oneof`, JSON names, nesting depth, enums)
- [x] 2.2 Add `ProtobufSerde`, and the header readers of the Apicurio and Confluent modules
- [x] 2.3 Check the result of a Python function with a Protobuf `resultType` in `PythonFunction`
- [x] 2.4 Remove the old mappers, parsers and their tests

## 3. Internal topics and state stores

- [x] 3.1 Add `ProtobufInternalHeader` and `InternalTopicNames`
- [x] 3.2 Let the runner give the internal topic names of the topology to the notations
- [x] 3.3 Keep the bytes of the producer for a table that uses its own topic as changelog, and for a global table

## 4. Startup checks

- [x] 4.1 Stop on one Protobuf message written to a topic of another, on a `union` of two Protobuf messages, and on a nested message with `apicurio_protobuf`
- [x] 4.2 Add `ProtobufKeyChecks` and call it from the join operations, `merge` and the store lookups of Python functions
- [x] 4.3 Add the settings `wireFormat`, `extraFields` and `writerSchemaCheck`, and stop on a value that is not built yet

## 5. Errors and metrics

- [x] 5.1 Add `NotationMetrics` and the counter `ksml_protobuf_errors_total`
- [x] 5.2 Let read errors follow `errorHandling.consume` and write errors follow `errorHandling.produce`

## 6. Helm chart

- [x] 6.1 Mount an in-memory `emptyDir` on `/tmp` with `tmp.sizeLimit`

## 7. Docs

- [x] 7.1 Add the Protobuf sections to `docs/migration-to-2.0.0.md` and to the quick checklist
- [x] 7.2 Update `docs/release-notes.md`, the data formats, configuration and metrics references, and `docs/ksml-runner-spec.json`

## 8. Verify

- [x] 8.1 Run the parity tests, with the new case `c36j`
- [x] 8.2 Run `mvn clean verify` with a GraalVM JDK and check the Skipped count
- [x] 8.3 Run the definitions on real Kafka with Apicurio, also after a restart of KSML
