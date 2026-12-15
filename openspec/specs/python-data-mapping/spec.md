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

### Requirement: Values inside a returned dict or list keep their Python type
When a Python function returns a dict or a list, KSML SHALL convert each value inside it by its Python type: `None`, `bool`, `int`, `float`, `str`, a buffer (`bytes`, `bytearray`, `memoryview`), a dict, and a list or tuple. Any other value, such as an object of a Python class, a `set` or a `datetime`, SHALL fail with an error that names its Python type. A dict key that is not a string SHALL become the text of its converted value, and a `None` key SHALL become `null`.

#### Scenario: Object of a Python class inside a dict
- **WHEN** a Python function returns `{"obj": Foo()}`, where `Foo` is a Python class
- **THEN** the record fails with an error that contains `Can not convert Python value of type Foo`

#### Scenario: Keys that are not strings
- **WHEN** a Python function returns `{(1, 2): "a", None: "b"}`
- **THEN** the resulting struct has the fields `[1, 2]` and `null`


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

### Requirement: uint64 values are positive Python ints
When KSML passes a Protobuf `uint64` or `fixed64` value to a Python function, Python SHALL get a positive `int` from 0 to 2^64 - 1, in a plain field, a list, a `oneof`, a map value and a `UInt64Value`. A map key of such a type SHALL stay a positive text. When a Python function returns a value for such a field, KSML SHALL take an `int` from 0 to 2^64 - 1, SHALL fail with an error that names the field for a negative `int`, and SHALL fail for an `int` above 2^64 - 1. A Python `int` above 2^63 - 1 in a returned dict or list SHALL keep its value: a `uint64` field takes it, a JSON value gets the same number, a `double` field takes it rounded, and a signed or Avro `long` field fails.

#### Scenario: Largest uint64 read
- **WHEN** a Python function receives a Protobuf value whose `uint64` field holds 18446744073709551615
- **THEN** `value["u"]` is the Python `int` 18446744073709551615

#### Scenario: Negative uint64 written
- **WHEN** a Python function returns `-1` for a `uint64` field
- **THEN** the record fails with an error that names the field

#### Scenario: Number above 2^64 - 1
- **WHEN** a Python function returns `2**64` for a `uint64` field
- **THEN** the record fails with an error that says the value does not fit in a long or an unsigned 64-bit number
