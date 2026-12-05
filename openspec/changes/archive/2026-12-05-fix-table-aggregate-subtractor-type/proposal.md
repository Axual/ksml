## Why

An `aggregate` after `groupBy` on a table takes an `adder` and a `subtractor`. KSML declares the `value` parameter of the subtractor with the aggregate type instead of the value type. When the two types differ, which is the normal case (for example a `long` sum of `json` values), KSML stops at the first subtract with `expects parameter #2 ("value") to be long but Struct was passed in`. The parity tests found this as finding F05 (cases C21 and C21b).

## What Changes

- The `subtractor` of a table `aggregate` gets the old record value with the value type of the grouped table, the same as the `adder` gets the new value.
- A pipeline test covers a table aggregate whose aggregate type differs from its value type: a value that moves to another group is subtracted from the old group and added to the new one.
- The parity cases C21 and C21b lose their F05 markers, and F05 is set to `Fixed` in `developerdocs/parity-tests.md`.
- `docs/reference/operation-reference.md` lists `adder` and `subtractor` for `aggregate` and for `reduce`, and says that they are used after `groupBy` on a table.
- `docs/tutorials/intermediate/aggregations.md` gets a table aggregate example with an `adder` and a `subtractor`, with a producer, a processor and a test.
- `docs/release-notes.md` gets a line under the fixes.

## Capabilities

### New Capabilities

- `table-aggregation`: How `aggregate` and `reduce` after `groupBy` on a table call their `adder` and `subtractor`, and which types the parameters of these functions have.

### Modified Capabilities

None.

## Impact

- Code: `ksml/src/main/java/io/axual/ksml/operation/AggregateOperation.java` (the subtractor of the `KGroupedTableWrapper` case). `ReduceOperation` is already correct.
- Tests: a new `@KSMLTest` pipeline test, `KTableParityTest` (C21, C21b), and a test for the new docs example.
- Docs: `docs/reference/operation-reference.md`, `docs/tutorials/intermediate/aggregations.md`, `docs/release-notes.md`, `developerdocs/parity-tests.md`.
- Users: a definition whose subtractor failed now works. A definition whose aggregate type equals its value type behaves the same as before.
- No change to the KSML language schema or to data on Kafka.
