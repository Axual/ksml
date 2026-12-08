## Context

The test runner uses `TopologyTestDriver` and mock schema registries: a mock Confluent registry for Avro, and now a mock Apicurio registry too. The real runner reads its notations from the `notations` section of the runner configuration, and the Protobuf notations there take the settings `wireFormat`, `extraFields` and `writerSchemaCheck`.

## Goals / Non-Goals

**Goals:**

- Run a pipeline with Protobuf streams in the test runner, with both the Apicurio and the Confluent wire format.
- Give the test runner the same Protobuf names and settings as the real runner, so a test file needs no other names.
- Refuse a setting the same way the real runner does.

**Non-Goals:**

- A real registry. The mock registries live in memory, for one test.
- Settings for other notations than Protobuf in the `notations` block.
- Other values than the defaults for the settings. The real runner does not accept them yet either.

## Decisions

- **Register the `.proto` through the serializer of the registry.** The test runner serializes an empty message of each stream with the Confluent or Apicurio serializer, with auto-register on. This registers the `.proto` and its imports under the subject of the topic, the same way a real producer does. Alternative: write the schema into the mock registry by hand. Rejected, because the imports and the references would then be built twice.
- **All four names on every test.** `protobuf` and `apicurio_protobuf` use the Apicurio mock, `protobuf_cf` and `confluent_protobuf` use the Confluent mock. The real runner has no `confluent_protobuf` name yet; the test runner has it already, so a test does not need a change later.
- **A `notations` block with only Protobuf types.** The `type` is required and is `apicurio_protobuf` or `confluent_protobuf`. The parser refuses an unknown field or type when the file is read. The settings are checked by the Protobuf notation itself when the test starts, so the error text is the same as in the real runner.
- **Internal topics from the topology.** Before the driver starts, the runner gives the names of the internal topics of the topology to the execution context, with the application id `<topology name>.test`. Protobuf notations then write those topics without a registry, as in the real runner.

## Risks / Trade-offs

- The test runner accepts `confluent_protobuf` before the real runner does. A test with that name passes, but the same definition does not start on the runner until it has the name.
