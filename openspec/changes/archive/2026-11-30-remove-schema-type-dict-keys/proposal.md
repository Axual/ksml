## Why

KSML adds the hidden keys `@type` and `@schema` to every struct it passes to a Python function as a dict, and removes them again when the dict comes back. KSML stopped reading these keys a long time ago, so they only get in the way: they show up in logs, make comparisons and copies of values harder, and force users to delete them by hand. Release 1.2.0 deprecated them, and 2.0 is the planned release to drop deprecated behavior.

## What Changes

- **BREAKING**: Python dicts made from structs no longer contain `@type` or `@schema`. This holds for record keys and values, for metadata, and for keys and values read from state stores (including window store keys).
- **BREAKING**: When a Python function returns a dict, KSML no longer removes `@type` or `@schema` from it. A key with one of these names is treated as an ordinary field.
- Remove the Java class `NativeDataObjectMapperWithSchema` and the `includeSchemaInfo` option of `PythonDataObjectMapper`.
- Update the examples and test definitions that delete or set these keys.
- Describe the change in the 2.0 migration guide and the release notes.

## Capabilities

### New Capabilities

- `python-data-mapping`: How KSML converts structs to Python dicts and back, in particular which keys a dict holds.

### Modified Capabilities

None.

## Impact

- Code: `ksml/src/main/java/io/axual/ksml/python/NativeDataObjectMapperWithSchema.java` (removed), `PythonDataObjectMapper`, and its users `PythonFunction`, `ProcessorContextProxy`, `AbstractStateStoreProxy` and `ProxyUtil`.
- User definitions: Python code that runs `del value["@type"]` or `del value["@schema"]` raises `KeyError` after the upgrade. Code that reads `@schema` or `@type` must use the `resultType` of the function instead.
- Examples: `examples/00-example-dump-messages.yaml`, `examples/13-example-join.yaml`, `examples/00-example-generate-alertsettings.yaml`.
- Tests: `test-field-modification.yaml`, `test-joining.yaml`, `PythonDataObjectMapperTest`.
- Docs: `docs/migration-to-2.0.0.md`, `docs/release-notes.md`.
- No change to data on Kafka, serialization, or the KSML language schema.
