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


### Requirement: Bytes are Python bytes
When KSML passes a `bytes` value to a Python function, for every format and for the values of a `bytes` state store, Python SHALL get a `bytes` object, built in one step. When a Python function returns a value for a `bytes` type, KSML SHALL take a `bytes` object, a `bytearray` or a `memoryview` (read through its buffer), or a list or tuple of numbers from 0 to 255. Any other value SHALL fail with an error that names the value.

#### Scenario: Bytes field read
- **WHEN** a Python function receives a Protobuf value with a `bytes` field holding `hi`
- **THEN** `value["by"]` is the Python object `b'hi'`, and `hashlib`, `base64` and `.decode()` work on it

#### Scenario: Returned bytearray
- **WHEN** a Python function with a Protobuf `resultType` returns a `bytearray` for a `bytes` field
- **THEN** KSML writes its bytes

#### Scenario: Number out of range in a list
- **WHEN** a Python function returns `[1, 256]` for a `bytes` value
- **THEN** the record fails with an error that says the value is not a byte
