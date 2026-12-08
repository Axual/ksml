## 1. Protobuf notations

- [x] 1.1 Register `protobuf`, `apicurio_protobuf`, `protobuf_cf` and `confluent_protobuf` on the mock registries in `TestExecutionContext`
- [x] 1.2 Register the `.proto` of each Protobuf stream and its imports under the subject of the topic
- [x] 1.3 Give the internal topic names of the topology to the execution context in `KSMLTestRunner`

## 2. The `notations` block

- [x] 2.1 Add `NotationDefinition` and the `notations` field of `TestSuiteDefinition`
- [x] 2.2 Parse the block in `TestDefinitionParser`, and refuse unknown fields and types
- [x] 2.3 Register the notations of the block, check their settings, and remove them after the test
- [x] 2.4 Generate the `notations` block in `docs/ksml-test-spec.json`

## 3. Tests and docs

- [x] 3.1 Add Protobuf suites (filter, reduce, Confluent, a `notations` block) and error cases to `KSMLTestRunnerTest`
- [x] 3.2 Add parser cases to `TestDefinitionParserTest`, and add `TestExecutionContextTest`
- [x] 3.3 Describe Protobuf and the `notations` block in `docs/getting-started/testing-your-pipeline.md`
