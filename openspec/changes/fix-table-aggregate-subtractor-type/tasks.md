## 1. Failing tests first

- [ ] 1.1 Add a `@KSMLTest` pipeline test for a table `aggregate` with `json` values and a `long` sum: `u1` and `u2` in `eu`, `u1` moves to `us`, then a tombstone for `u2`. Expect `eu=10`, `eu=15`, `eu=5`, `us=10`, `eu=0`
- [ ] 1.2 Add a `@KSMLTest` pipeline test for a table `reduce` with an `adder` and a `subtractor`, where a record moves to another group
- [ ] 1.3 Run both tests and show that the aggregate test fails with the subtractor type error, and that the reduce test passes

## 2. Fix

- [ ] 2.1 In `AggregateOperation.apply(KGroupedTableWrapper, ...)`, declare the value parameter of the subtractor as `superOf(v)`
- [ ] 2.2 Run the tests of 1.1 and 1.2 and `AggregateOperationTest`, and check that they pass

## 3. Parity tests

- [ ] 3.1 Run `KTableParityTest` and read the report for C21 and C21b
- [ ] 3.2 Remove the F05 markers on C21 and C21b in `KTableParityTest`, and the comment above them
- [ ] 3.3 Set F05 to `Fixed` in the Findings table of `developerdocs/parity-tests.md`
- [ ] 3.4 Run all parity tests (`-Dtest='*ParityTest'`)

## 4. Docs

- [ ] 4.1 In `docs/reference/operation-reference.md`, add `adder` and `subtractor` to the parameter table of `aggregate`, and say that they replace `aggregator` after `groupBy` on a table and which values they get
- [ ] 4.2 In the same file, add `adder` and `subtractor` to the parameter table of `reduce`, in the same way
- [ ] 4.3 Add a producer and a processor for a table aggregate with `adder` and `subtractor` to `ksml/src/test/resources/docs-examples/intermediate-tutorial/aggregations/`, with matching topic names
- [ ] 4.4 Add a `@KSMLTest` for the example in `io.axual.ksml.docs.examples.intermediate_tutorial.aggregations`
- [ ] 4.5 Add a section with the example to `docs/tutorials/intermediate/aggregations.md`, using the `include` syntax, and explain in a few sentences what it does and why it is useful
- [ ] 4.6 Add a line under the fixes in `docs/release-notes.md`

## 5. Verify

- [ ] 5.1 Run `mvn clean verify` with a GraalVM `JAVA_HOME`, and check the Skipped count
- [ ] 5.2 Check with `git diff --stat` that only the intended lines changed, and that all files use LF
