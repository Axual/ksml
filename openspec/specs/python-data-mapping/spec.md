# python-data-mapping Specification

## Purpose
Defines how KSML converts structs to Python dicts and back, in particular which keys such a dict holds.

## Requirements

### Requirement: Python dicts hold only struct fields
When KSML passes a struct to a Python function as a dict, the dict SHALL contain only the fields of the struct. KSML SHALL NOT add the keys `@type` or `@schema`, at any nesting level. A dict of a Protobuf message SHALL also have the key `@descriptor`, and `@unknown` when the message has unknown fields (see the `protobuf-notation` specification). This applies to record keys and values, to metadata, and to keys and values that Python reads from state stores.

#### Scenario: Value with a schema
- **WHEN** a Python function receives an Avro record value with the fields `name` and `value`
- **THEN** the keys of the dict are exactly `name` and `value`

#### Scenario: Nested struct
- **WHEN** a Python function receives a struct value with a field that is itself a struct with a schema
- **THEN** neither the outer nor the inner dict contains `@type` or `@schema`

#### Scenario: Window store key
- **WHEN** a Python function reads all entries of a window store
- **THEN** each windowed key dict contains no `@type` or `@schema`

### Requirement: Dicts from Python are converted as they are
When a Python function returns a dict that KSML converts to a struct, KSML SHALL treat every key of the dict as a field, and SHALL NOT remove keys named `@type` or `@schema`. The struct type SHALL come from the expected type of the function.

#### Scenario: Returned dict with an @type key
- **WHEN** a Python function with `resultType: json` returns `{"city": "Leiden", "@type": "Settings"}`
- **THEN** the resulting struct contains the fields `city` and `@type`

