## Why

The test runner could not run a pipeline with Protobuf streams: it had no Protobuf notation, and the docs said so. Users who move to the Protobuf support of KSML 2.0 need to test their pipelines without a broker, the same way they test Avro pipelines.

## What Changes

- The test runner registers the notations `protobuf`, `apicurio_protobuf`, `protobuf_cf` and `confluent_protobuf` on its mock registries.
- For each stream with a Protobuf type, the test runner registers the `.proto` of the stream and its imports under the subject of the topic.
- Internal topics, such as changelog and repartition topics, are written without a registry, as in the real runner.
- A test file accepts a `notations` block, which gives a Protobuf notation its own name and settings, as the runner configuration does.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `test-definition-format`: the new `notations` block, and Protobuf types in `streams`.
- `test-runner-execution`: the Protobuf notations on the mock registries, the registration of the `.proto`, and the internal topics.

## Impact

- Code: `ksml-test-runner` (`TestExecutionContext`, `TestDefinitionParser`, `KSMLTestRunner`, the new `NotationDefinition`, `KSMLTestDSL`, `JsonSchema` and `TestDefinitionSchemaGenerator` for the `enum` of the type).
- Schema: `docs/ksml-test-spec.json` gets the `notations` block.
- Docs: `docs/getting-started/testing-your-pipeline.md`.
- Users: test files without Protobuf and without `notations` work as before.
