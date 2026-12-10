# table-aggregation Specification

## Purpose
Defines how `aggregate` and `reduce` after `groupBy` on a table call their `adder` and `subtractor`, and which types the parameters of these functions have.

## Requirements

### Requirement: Table aggregate subtractor gets the old value with the value type

For an `aggregate` after `groupBy` on a table, KSML SHALL call the `subtractor` with the key, the old value of the record, and the current aggregate. The `value` parameter of the `subtractor` SHALL have the value type of the grouped table, the same as the `value` parameter of the `adder`, also when the aggregate type differs from the value type.

#### Scenario: A value moves to another group

- **GIVEN** a table with `json` values that is grouped by a field and aggregated to a `long` sum, with an `adder` that adds and a `subtractor` that subtracts a field of the value
- **WHEN** records `u1 = {region: eu, amount: 10}`, `u2 = {region: eu, amount: 5}` and then `u1 = {region: us, amount: 10}` arrive
- **THEN** the output is `eu = 10`, `eu = 15`, `eu = 5` and `us = 10`, and no error is raised

#### Scenario: A record is deleted

- **GIVEN** the same aggregate, after `u2 = {region: eu, amount: 5}` was added
- **WHEN** a tombstone for `u2` arrives
- **THEN** the `subtractor` is called with the old value of `u2`, and the sum of `eu` goes down by 5

#### Scenario: Aggregate type equals the value type

- **GIVEN** a table aggregate whose aggregate type is the same as the value type of the grouped table
- **WHEN** a record moves to another group
- **THEN** the `subtractor` and the `adder` are called as before this change

### Requirement: Table reduce adder and subtractor get values of the value type

For a `reduce` after `groupBy` on a table, KSML SHALL call the `adder` with the current aggregate and the new value, and the `subtractor` with the current aggregate and the old value. Both parameters SHALL have the value type of the grouped table.

#### Scenario: A value moves to another group in a reduce

- **GIVEN** a table with `long` values that is grouped by a new key and reduced with an `adder` and a `subtractor`
- **WHEN** a record moves from one group to another
- **THEN** the `subtractor` is called for the old group and the `adder` for the new group, and no error is raised
