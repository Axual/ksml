## Context

`PythonDataObjectMapper` converts between KSML data objects and Python values. It extends `NativeDataObjectMapperWithSchema`, which:

- adds `@type` (the schema name) and `@schema` (the full schema as a dict) to the top-level dict of a struct that has a schema. Nested structs go through a second mapper instance without schema info, so they never get the keys.
- removes both keys from a dict before converting it back to a struct. The struct type always comes from the expected type (the function's `resultType`), so an edited `@schema` has no effect.

All four users of the mapper (`PythonFunction`, `ProcessorContextProxy`, `AbstractStateStoreProxy`, `ProxyUtil`) turn the schema info on.

## Goals / Non-Goals

**Goals:**

- Python dicts made from structs hold only the fields of the struct.
- Remove `NativeDataObjectMapperWithSchema` and the `includeSchemaInfo` option.

**Non-Goals:**

- A helper to get the type name of a value in Python. Nothing needs it: the output type comes from `resultType`.
- Other `@`-prefixed keys. Planned Protobuf work may add its own meta keys (such as `@unknown` and `@descriptor`) to keep data that Python can not otherwise round-trip. This change does not add, strip or reserve such keys, and keeps the parts that work needs: the meta-key ordering in `Struct` and the `protected` conversion hooks in `NativeDataObjectMapper`.

## Decisions

- **`PythonDataObjectMapper` extends `NativeDataObjectMapper` directly.** The extra class and the second "recursive" mapper instance only existed to add the keys at the top level. Without them, one mapper instance is enough. Alternative: keep the class with `includeSchemaInfo=false` everywhere. Rejected, because it keeps dead code and a confusing option.
- **Stop stripping `@type` and `@schema` on input.** A dict key with one of these names becomes an ordinary field, like any other key. Alternative: keep a silent filter during 2.x so that old code that sets the keys keeps working. Rejected, because it keeps hidden behavior for names that KSML no longer defines, and because 2.0 is the release for breaking changes. The migration guide tells users to remove such lines.
- **No type-name helper.** See Non-Goals. A helper can be added later without breaking anything.

## Risks / Trade-offs

- [User code deletes the keys with `del` and raises `KeyError` after the upgrade] → The migration guide has a before/after example and suggests `value.pop("@type", None)` for code that must run on both versions.
- [User code sets `@type` on a dict for a schema-less type such as JSON] → The key now ends up in the output. The migration guide says to remove such lines.
- [Tests or tools compare printed dicts that include the keys] → None found in the repo. The full build shows any that remain.
