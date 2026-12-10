## Why

KSML found a Protobuf schema by the name of its file, with a message of the same name in it. A message in a file with another name, or a nested message, could not be read. In a Kubernetes ConfigMap the files are links into hidden folders, which a plain search by file name did not handle well.

## What Changes

- The name after `protobuf:` is the name of a message. KSML builds an index of all `.proto` files and `.desc` descriptor sets of the schema directory and its sub-folders at startup.
- The lookup has two steps: a full name, then the end of exactly one full name. A leading dot means a full name only.
- An ambiguous name, a file name, two files with the same full name, a group or an `edition` line stop KSML at startup with a clear error.
- A file that does not parse is left out with a warning. A short name then stops KSML.
- A descriptor set made with `protoc --include_imports` is read, and wins over a `.proto` file with the same path.
- A write of a message from an imported file names the file that the subject must hold.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `protobuf-notation`: the requirement on how a Protobuf type names its message.

## Impact

- Code: `ksml-data-protobuf` (`ProtobufMessageIndex`, `ProtobufSchemaLookup`, `ProtoFileParser`, `ProtobufVersionPinner`) and `ksml-data-protobuf-confluent` (`ConfluentProtobufVersionPinner`).
- Tests: unit tests for the index, the lookup and the Confluent pinner.
- Docs: `docs/reference/data-and-formats-reference.md`, `docs/migration-to-2.0.0.md`, `docs/release-notes.md`.
- Users: a type that names a file, or a short name that fits two messages, now stops KSML at startup.
