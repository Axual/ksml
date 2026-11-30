## 1. Failing tests first

- [x] 1.1 In `PythonDataObjectMapperTest`, add a test that converts a struct with a schema to Python and asserts the dict has no `@type` or `@schema` keys, also for a nested struct
- [x] 1.2 Add a test that a returned dict with an `@type` key keeps that key as a field
- [x] 1.3 Add a `@KSMLTest` pipeline test that asserts from Python that an Avro value and a window store key have no `@type` or `@schema` keys
- [x] 1.4 Run the new tests and show that they fail

## 2. Remove the mapper

- [x] 2.1 Delete `NativeDataObjectMapperWithSchema`
- [x] 2.2 Make `PythonDataObjectMapper` extend `NativeDataObjectMapper`, and remove the `includeSchemaInfo` parameter and the second mapper instance
- [x] 2.3 Update `PythonFunction`, `ProcessorContextProxy`, `AbstractStateStoreProxy` and `ProxyUtil`
- [x] 2.4 Replace the old `@type` tests in `PythonDataObjectMapperTest`

## 3. Definitions that use the keys

- [x] 3.1 `test-field-modification.yaml`: let `remove_color` only delete the `color` field
- [x] 3.2 `test-joining.yaml`: remove the `del` lines
- [x] 3.3 `examples/00-example-dump-messages.yaml` and `examples/13-example-join.yaml`: remove the `del` lines
- [x] 3.4 `examples/00-example-generate-alertsettings.yaml`: remove the line that sets `@type`

## 4. Docs

- [x] 4.1 Add a section with a before/after example to `docs/migration-to-2.0.0.md`, and add it to the quick checklist
- [x] 4.2 Add the change to the 2.0 section of `docs/release-notes.md`

## 5. Verify

- [x] 5.1 Run the new and changed tests, `KSMLFieldModificationTest` and `KSMLJoinTest`
- [x] 5.2 Run the parity tests
- [x] 5.3 Run `mvn clean verify` with a GraalVM JDK and check the Skipped count
