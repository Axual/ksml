## Context

`AggregateOperation.apply(KGroupedTableWrapper, ...)` builds three user functions for Kafka Streams' `KGroupedTable.aggregate(initializer, adder, subtractor, ...)`. Kafka Streams types the adder and the subtractor the same way: `Aggregator<? super K, ? super V, VR>`. The adder gets the new value of a record and the subtractor gets the old value, and both get the current aggregate.

KSML declares the adder as `(K, V, VR) -> VR`, which is right, but the subtractor as `(K, VR, VR) -> VR`. KSML checks the type of each parameter before it calls a Python function, so the subtractor fails on its first call when `V` and `VR` differ. When they are the same type, the mistake has no effect, which is why it was not seen before.

`ReduceOperation` on a grouped table uses `V` for both parameters of its adder and subtractor, which is right, because `reduce` keeps the value type.

## Goals / Non-Goals

**Goals:**

- The subtractor of a table `aggregate` has the same parameter types as the adder.
- A test that fails on the current code and passes after the fix.
- The parity cases C21 and C21b show the same output as Kafka Streams, without known-difference markers.
- The docs describe `adder` and `subtractor` for `aggregate` and `reduce`, with an example.

**Non-Goals:**

- No change to `aggregate` on a grouped stream, a windowed stream or a cogrouped stream.
- No change to `reduce`, apart from its docs.
- No change to the KSML language schema: `adder` and `subtractor` are already in it.

## Decisions

- **Fix the declared type, not the call.** The subtractor's value parameter becomes `superOf(v)`, the same as the adder's. Converting the value to `VR` before the call, or skipping the type check, would hide the real type from the Python code, which reads fields of the value.
- **Test through a pipeline, not only with mocks.** `AggregateOperationTest` mocks `KGroupedTable` and can't see which types KSML declares. A `@KSMLTest` pipeline test (a `json` table, grouped by a field, summed to `long`) runs the real type check. It moves one record to another group, so both the subtractor and the adder run, and it deletes a record, so the subtractor runs alone. On the current code it fails at the first subtract.
- **The docs example is its own test.** Following the rules for docs examples, the tutorial gets a producer and a processor in `ksml/src/test/resources/docs-examples/intermediate-tutorial/aggregations/`, and a `@KSMLTest` in `io.axual.ksml.docs.examples.intermediate_tutorial.aggregations`. The pipeline test above checks the bug; the docs test checks that the example shown to users works. The example uses `json` values and no `None` guards, which are not needed since tombstones reach Kafka Streams as a real `null`.

## Risks / Trade-offs

- [A definition that worked only because `V` and `VR` were the same type] → Not affected: the declared type stays the same when the two types are equal.
- [The parity cases may show a new difference once they get past the subtract, for example at the delete] → Run the parity tests after the fix and read the report before removing the markers.
