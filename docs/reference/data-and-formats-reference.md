# Data Types and Notations Reference

KSML supports a wide range of data types and formats for both keys and values in your streams. This comprehensive
reference covers all data types, notation formats, and type conversion capabilities available in KSML.

## Data Types in KSML

### Primitive Types

KSML supports the following primitive types:

| Type      | Description                     | Example               | Java Equivalent |
|-----------|---------------------------------|-----------------------|-----------------|
| `boolean` | True or false values            | `true`, `false`       | `Boolean`       |
| `byte`    | 8-bit integer                   | `42`                  | `Byte`          |
| `short`   | 16-bit integer                  | `1000`                | `Short`         |
| `int`     | 32-bit integer                  | `1000000`             | `Integer`       |
| `long`    | 64-bit integer                  | `9223372036854775807` | `Long`          |
| `float`   | Single-precision floating point | `3.14`                | `Float`         |
| `double`  | Double-precision floating point | `3.141592653589793`   | `Double`        |
| `string`  | Text string                     | `"Hello, World!"`     | `String`        |
| `bytes`   | Array of bytes                  | Binary data           | `byte[]`        |
| `null`    | Null value                      | `null`                | `null`          |

### Complex Types

KSML also supports several complex types that can contain multiple values:

#### Enum

An enumeration defines a set of allowed values.

**Syntax:**

```yaml
valueType: enum(<value1>, <value2>, ...)   # Quotes optional
```

**Example:**

```yaml
streams:
  order_status_stream:
    topic: order-statuses
    keyType: string
    valueType: enum(PENDING, PROCESSING, SHIPPED, DELIVERED, CANCELLED)  # Works without quotes
    # valueType: "enum(PENDING, PROCESSING, SHIPPED, DELIVERED, CANCELLED)"  # Also works with quotes
```

In Python code, an enum value is always represented as a string:

```yaml
functions:
  update_status:
    type: valueTransformer
    code: |
      if value.get("shipped"):
        return "SHIPPED"
      elif value.get("processing"):
        return "PROCESSING"
    expression: "PENDING"
    resultType: string
```

??? info "Producer - Enum example (click to expand)"

    ```yaml
    {% include "../../ksml/src/test/resources/docs-examples/reference/data-types/enum-producer.yaml" %}
    ```

??? info "Processor - Enum example (click to expand)"

    ```yaml
    {% include "../../ksml/src/test/resources/docs-examples/reference/data-types/enum-processor.yaml" %}
    ```

#### List

A list contains multiple elements of the same type.

**Syntax:**

```yaml
# Function notation (recommended - avoids YAML validation warnings)
valueType: list(<element_type>) # valueType: [<element_type>] also works
```

**Example:**

```yaml
streams:
  tags_stream:
    topic: tags
    keyType: string
    valueType: list(string)     # Function notation, valueType: [string] is also valid

  categories_stream:
    topic: categories
    keyType: string
    valueType: list(string)      # Alternative notation (no quotes needed)
```

In Python code, a list is represented as a Python list:

```yaml
functions:
  extract_tags:
    type: keyValueToValueListTransformer
    expression: value.get("tags", [])
    resultType: list(string)    # Function notation, resultType: [string] is also valid

  extract_categories:
    type: keyValueToValueListTransformer
    expression: value.get("categories", [])
    resultType: list(string)    # Alternative notation (no quotes needed)
```

**See it in action**:

- [List example](../reference/function-reference.md#keyvaluetovaluelisttransformer) for predicate functions for data
  filtering

#### Example

```yaml
--8<-- "docs-examples/reference/data-types/list-tuple-simple-processor.yaml:13:23"
```

This example demonstrates using `list(int)` syntax in function result types to avoid YAML validation warnings:

??? info "Producer - `list()` syntax example (click to expand)"

    ```yaml
    {% include "../../ksml/src/test/resources/docs-examples/reference/data-types/list-tuple-simple-producer.yaml" %}
    ```

??? info "Processor - `list()` syntax example (click to expand)"

    ```yaml
    {% include "../../ksml/src/test/resources/docs-examples/reference/data-types/list-tuple-simple-processor.yaml" %}
    ```

**What this example does:**

- **Producer** uses `resultType: tuple(string, json)` instead of `"(string, json)"` to avoid quotes
- **Processor** uses `resultType: list(int)` instead of `"[int]"` to avoid YAML validation warnings
- **Functionality** remains identical - the new syntax is purely for YAML compatibility

#### Map

A map contains key-value pairs where keys are always strings and values are of a specified type.

**Syntax:**

```yaml
valueType: map(<value_type>)   # Quotes optional
```

**Example:**

```yaml
streams:
  user_preferences:
    topic: user-preferences
    keyType: string
    valueType: map(string)  # Map with string keys and string values (quotes optional)

  scores:
    topic: scores
    keyType: string
    valueType: map(int)     # Map with string keys and integer values, "map(int)" also valid
```

In Python code, a map is represented as a Python dictionary:

```yaml
functions:
  create_preferences:
    type: valueTransformer
    code: |
      return {
        "theme": value.get("selected_theme", "default"),
        "language": value.get("user_language", "en"),
        "notifications": value.get("notify_enabled", "true")
      }
    expression: result
    resultType: map(string) # "map(string)" also valid

  calculate_scores:
    type: valueTransformer
    code: |
      return {
        "math": 85,
        "science": 92,
        "english": 78
      }
    expression: result
    resultType: map(int) # "map(int)" also valid 
```

**Key characteristics:**

- Keys are always strings (this is enforced by the type system)
- All values must be of the same type as specified in `map(<value_type>)`
- Useful for representing configuration objects, dictionaries, and key-value stores

#### Example

```yaml
--8<-- "docs-examples/reference/data-types/map-producer.yaml:37:46"
```

This simple example demonstrates using `map(string)` and `map(int)` types in stream definitions and function result
types:

??? info "Producer - `map` example (click to expand)"

    ```yaml
    {% include "../../ksml/src/test/resources/docs-examples/reference/data-types/map-producer.yaml" %}
    ```

??? info "Processor - `map` example (click to expand)"

    ```yaml
    {% include "../../ksml/src/test/resources/docs-examples/reference/data-types/map-processor.yaml" %}
    ```

**What this example does:**

- **Stream definitions** use `valueType: map(string)` and `valueType: map(int)` to define strongly-typed maps
- **Function result types** use `resultType: (string, map(string))` to return maps with type safety
- **Processing functions** use `resultType: map(string)` and `resultType: map(int)` to transform and validate map
  contents
- Demonstrates how the `map(valuetype)` syntax ensures all values in a map conform to the specified type

#### Struct

A struct is a key-value map where all keys are strings. This is the most common complex type and is used for JSON
objects, Avro records, etc.

**Syntax:**

```yaml
valueType: struct
```

**Example:**

```yaml
streams:
  user_profiles:
    topic: user-profiles
    keyType: string
    valueType: struct
```

In Python code, a struct is represented as a dictionary:

```yaml
functions:
  create_user:
    type: valueTransformer
    expression: |
      return {
        "id": value.get("user_id"),
        "name": value.get("first_name") + " " + value.get("last_name"),
        "email": value.get("email"),
        "age": value.get("age")
      }
```

??? info "Producer - Struct example (click to expand)"

    ```yaml
    {% include "../../ksml/src/test/resources/docs-examples/reference/data-types/struct-producer.yaml" %}
    ```

??? info "Processor - Struct example (click to expand)"

    ```yaml
    {% include "../../ksml/src/test/resources/docs-examples/reference/data-types/struct-processor.yaml" %}
    ```

#### Tuple

A tuple combines multiple elements of different types into a single value.

**Syntax:**

```yaml
# Standard bracket notation
keyType: (<type1>, <type2>, ...)

# Alternative function notation (avoids YAML validation warnings)
valueType: tuple(<type1>, <type2>, ...)
```

**Example:**

```yaml
streams:
  sensor_stream:
    topic: sensor-data
    keyType: string
    valueType: (string, avro:SensorData)     # Standard notation

  coordinate_stream:
    topic: coordinates
    keyType: string
    valueType: tuple(double, double)           # Alternative notation (no quotes needed)
```

In Python code, a tuple is represented as a Python tuple:

```yaml
functions:
  create_user_age_pair:
    type: keyValueTransformer
    expression: (value.get("name"), value.get("age"))
    resultType: (string, int)               # Standard notation

  create_coordinate_pair:
    type: keyValueTransformer
    expression: (value.get("lat"), value.get("lng"))
    resultType: tuple(double, double)         # Alternative notation (no quotes needed)
```

**See it in action**:

- [Tuple example](../reference/function-reference.md#foreignkeyextractor)

#### Example

```yaml
--8<-- "docs-examples/reference/data-types/list-tuple-simple-producer.yaml:2:15"
```

This example demonstrates using `tuple(string, json)` syntax in function result types to avoid YAML validation warnings:

??? info "Producer - `tuple()` syntax example (click to expand)"

    ```yaml
    {% include "../../ksml/src/test/resources/docs-examples/reference/data-types/list-tuple-simple-producer.yaml" %}
    ```

??? info "Processor - `tuple()` syntax example (click to expand)"

    ```yaml
    {% include "../../ksml/src/test/resources/docs-examples/reference/data-types/list-tuple-simple-processor.yaml" %}
    ```

**What this example does:**

- **Producer function** uses `resultType: tuple(string, json)` instead of `"(string, json)"` to avoid quotes
- **Processor function** uses `resultType: list(int)` to demonstrate both new syntaxes working together
- **No functional difference** - the new syntax provides YAML-friendly alternatives

#### Union

A union type can be one of several possible types.

**Syntax:**

```yaml
valueType: union(<type1>, <type2>, ...)
```

**Example:**

Union types are used in two main places in KSML:

**1. In stream definitions** - to specify that a stream can contain multiple types:

```yaml
streams:
  optional_messages:
    topic: optional-messages
    keyType: string
    valueType: union(null, json)  # This stream accepts either null OR a JSON object
```

**2. In function return types** - to specify that a function can return multiple types:

```yaml
functions:
  generate_optional:
    type: generator
    code: |
      # Can return either null or a message
      if random.random() > 0.5:
        return ("key1", {"data": "value"})
      else:
        return ("key1", None)
    resultType: (string, union(null, json))  # Returns a tuple with union type
```

**What union types mean:**

- `union(null, json)` means the value can be either `null` OR a JSON object
- When processing union types, your code must check which type was received and handle each case

**Complete example showing both usages:**

??? info "Producer - Union example (click to expand)"

    ```yaml
    {% include "../../ksml/src/test/resources/docs-examples/reference/data-types/union-producer.yaml" %}
    ```

??? info "Processor - Union example (click to expand)"

    ```yaml
    {% include "../../ksml/src/test/resources/docs-examples/reference/data-types/union-processor.yaml" %}
    ```

#### Windowed

Windowing operations in Kafka Streams group messages together in time-based windows. KSML provides the
`windowed(<base_type>)` syntax to work with these windowed keys.

**Syntax:**

```yaml
# Without notation - requires manual transformation for Kafka output
keyType: windowed(<base_type>)

# With notation - automatically serializes to the specified format
valueType: <notation>:windowed(<base_type>)  # e.g., json:windowed(string), avro:windowed(string)
```

**Understanding Windowed Keys:**

After windowing operations (like `windowByTime`), Kafka Streams internally creates windowed keys that contain:

- The original key value
- Window start timestamp (milliseconds)
- Window end timestamp (milliseconds)
- Human-readable start/end times

**Two Approaches for Handling Windowed Keys:**

**1. Without Notation (Manual Transformation Required):**

When using plain `windowed(string)`, the windowed keys cannot be directly serialized to Kafka topics. You must manually
transform them to a regular type:

```yaml
--8<-- "docs-examples/reference/data-types/windowed-processor.yaml:51:52"
```

**2. With Notation Prefix (Automatic Serialization):**

Using a notation prefix like `json:windowed(string)` or `avro:windowed(string)` enables automatic serialization of the
windowed key structure:

```yaml
--8<-- "docs-examples/reference/data-types/windowed-processor-notation.yaml:59:60"
```

The notation automatically serializes the windowed key as a structured object with fields: `start`, `end`, `startTime`,
`endTime`, and `key`.

**Complete Examples:**

??? info "Producer - Generates events for windowing (click to expand)"

    ```yaml
    {% include "../../ksml/src/test/resources/docs-examples/reference/data-types/windowed-producer.yaml" %}
    ```

??? info "Processor - Manual transformation approach (click to expand)"

    This example shows how to manually transform windowed keys to regular strings when not using notation:

    ```yaml
    {% include "../../ksml/src/test/resources/docs-examples/reference/data-types/windowed-processor.yaml" %}
    ```

??? info "Processor - Automatic serialization with notation (click to expand)"

    This example shows the simpler approach using notation for automatic serialization:

    ```yaml
    {% include "../../ksml/src/test/resources/docs-examples/reference/data-types/windowed-processor-notation.yaml" %}
    ```

**When to Use Each Approach:**

- **Use notation prefix** (`json:windowed(string)`) when you want to:
    - Write windowed keys directly to Kafka topics
    - Preserve the complete window structure in a standard format
    - Avoid manual transformation code

- **Use plain windowed type** (`windowed(string)`) when you:
    - Only need windowed keys for internal processing
    - Want custom key formatting for output
    - Need to extract specific window information

**Key Takeaway:**

Windowed types enable time-based analytics like counting events per time window, calculating moving averages, or
detecting patterns over time intervals. The notation prefix approach simplifies working with windowed data by handling
serialization automatically.

### The Any and "?" Types

KSML supports wildcard types `any` and `?` (which are equivalent) that represent unknown or variable data types. These
map internally to `DataType.UNKNOWN` and can only be used for function parameters when the exact type is not known at
definition time. They cannot be used for stream types or function result types due to serialization and type system
requirements.

**Syntax:**

The `any` and `?` types can be used in:

- Function parameters only (`type: any` or `type: "?"`)

```yaml
# Function parameters (SUPPORTED)
functions:
  my_function:
    type: generic
    parameters:
      - name: input
        type: any      # Accepts any type
      - name: other
        type: "?"      # Alternative syntax (quote to avoid YAML issues)
    code: |
      # Process the input parameter of unknown type
      return "processed"
    resultType: string   # Must be a concrete type

# Stream types (NOT SUPPORTED)
# valueType: any     # ❌ This will fail with "JSON serde not found"
# keyType: "?"       # ❌ This will fail with serialization error

# Function result types (NOT SUPPORTED)
# resultType: any    # ❌ This will fail with topology type checking error
```

**Why the limitations exist:**

- **Stream types**: Kafka requires concrete serialization formats. The `any` type cannot be serialized to Kafka topics
  because there's no serde for unknown data types.
- **Result types**: The topology type system requires concrete types for type checking and ensuring data flows correctly
  between operations.

**Key Use Cases:**

- Generic utility functions that accept multiple data types as parameters
- Helper functions that need to handle variable input types
- Functions that process data generically before converting to concrete output types

??? info "Producer - Any type demonstration (click to expand)"

    This example demonstrates using the `?` type for function parameters, showing how to create generic utility functions.

    ```yaml
    --8<-- "docs-examples/reference/data-types/any-producer.yaml"
    ```

??? info "Processor - Any type processing (click to expand)"

    This example shows how to process data using the `any` type for function parameters, demonstrating type-agnostic helper functions.

    ```yaml
    --8<-- "docs-examples/reference/data-types/any-processor.yaml"
    ```

## Notation Formats

KSML uses _notations_ to allow reading/writing different message formats to Kafka topics. Notations are specified as a
prefix to the schema name.

### Examples

**See a working example for every data format in this tutorial**:

- [Data Format Examples](../tutorials/beginner/data-formats.md)

### Notation Behaviour

Some notations behave differently depending on the specific use. For instance, when you specify `keyType: avro`, KSML
loads the schema (once during startup of KSML) from the configured schema registry. For XML this done differently,
namely when you say `keyType: xml` you refer to a schemaless XML type. See the table below for more details.

| Notation   | Primitives | Uses schema | Used as `notation`                   | Used as `notation:Schema`    |
|------------|------------|-------------|--------------------------------------|------------------------------|
| _none_     | Yes        | Never       | Binary encoding (default serdes)     | n/a                          |
| avro       | No         | Always      | Loads latest AVRO schema from SR     | Loads Schema.avsc from disk  |
| binary     | Yes        | Never       | Binary encoding (default serdes)     | n/a                          |
| csv        | No         | Always      | n/a                                  | Loads Schema.csv from disk   |
| json       | No         | Never       | Schemaless JSON                      | n/a                          |
| jsonschema | No         | Always      | Loads latest JSON Schema from SR     | Loads Schema.json from disk  |
| protobuf   | No         | Always      | n/a (stops at startup)               | Loads message Schema from disk |
| xml        | No         | Optional    | Schemaless XML                       | Loads Schema.xsd from disk   |

### Format Selection Guide

The choice of notation depends on your specific requirements:

| If you need...                              | Consider using...             |
|---------------------------------------------|-------------------------------|
| Schema evolution and backward compatibility | Avro, JSON Schema or Protobuf |
| Human-readable data for debugging           | JSON or JSON Schema           |
| Integration with legacy systems             | XML                           |
| Simple tabular data                         | CSV                           |
| Compact binary format                       | Avro or Protobuf              |
| Raw binary data handling                    | Binary                        |

### Avro

Avro is a binary format that supports schema evolution. Make sure to specify
the [correct notation configuration](configuration-reference.md#notation-configuration) in `ksml-runner.yaml` to select
the correct implementation (Apicurio or Confluent).

**Syntax:**

```yaml
# Loads schema_name.avsc from the local schema directory
keyType: avro:<schema_name>
# Or for the dynamic lookup in the configured schema registry
valueType: avro
```

**Example with local schema:**

```yaml
streams:
  sensor_readings:
    topic: sensor-data
    keyType: string
    valueType: avro:SensorData    # Loads SensorData.avsc from the schemaDirectory
```

**Example with schema registry lookup:**

```yaml
streams:
  sensor_readings:
    topic: sensor-data
    keyType: string
    valueType: avro               # Fetches latest schema for subject "sensor-data-value" from the schema registry
```

When using schema registry lookup (no schema name), KSML derives the schema registry subject from the topic name using
the `TopicNameStrategy`: `{topic}-value` for value types and `{topic}-key` for key types. This is useful when schemas
are dynamically generated by external systems (e.g., Kafka Connect) and only exist in the schema registry.

Schema registry lookup requires a schema registry to be configured in `ksml-runner.yaml` under the `schemaRegistries`
section, and the notation must reference it. See
the [Configuration Reference](configuration-reference.md#schema-registry-configuration) for details.

#### Logical types

Avro lets a base type carry a *logical type* that adds meaning, such as a `uuid`, a `decimal`, or a timestamp. KSML
keeps the logical type when it reads and writes Avro, checks that values match it, and hands your Python code a value
that is easy to use.

This table shows each supported logical type and the value your Python function receives:

| Avro logical type        | Avro base type | Value in KSML                                         |
|--------------------------|----------------|-------------------------------------------------------|
| `uuid`                   | string         | string, e.g. `"123e4567-e89b-12d3-a456-426614174000"` |
| `decimal`                | bytes          | string, e.g. `"123.45"`                               |
| `date`                   | int            | int, days since 1970-01-01                            |
| `time-millis`            | int            | int, milliseconds after midnight                      |
| `time-micros`            | long           | long, microseconds after midnight                     |
| `timestamp-millis`       | long           | long, milliseconds since 1970-01-01                   |
| `timestamp-micros`       | long           | long, microseconds since 1970-01-01                   |
| `local-timestamp-millis` | long           | long, milliseconds since 1970-01-01, no time zone     |
| `local-timestamp-micros` | long           | long, microseconds since 1970-01-01, no time zone     |

A `decimal` is shown as a plain string like `"123.45"` so no digit is ever lost. KSML turns that string into the
correct Avro bytes when it writes a message, and back into a string when it reads one. A floating point number is
never used, because it could change the value.

KSML checks a value against its logical type. Examples that fail are a `uuid` that is not a real UUID, a
`time-millis` outside the range `0` to `86399999`, or a `decimal` with more digits than the schema allows.

Writing an invalid value fails, so the mistake is caught at the producer instead of far downstream. Reading an
invalid value only logs a warning and passes the value on, because a bad record in a topic comes from another
system and stopping your application for it would be worse.

Two limits are worth knowing:

- Only a `bytes`-backed decimal is supported. A `fixed`-backed decimal is treated as a plain `fixed`, so it reaches
  Python as bytes.
- Logical types come from the schema, so they work when the schema is loaded from a `.avsc` file or from the schema
  registry. An inline KSML schema cannot express one.

A `decimal` may grow its precision between schema versions as long as the scale does not change. Narrowing the
precision or changing the scale is rejected, because both can lose digits.

**Example schema with logical types:**

```json
{
  "type": "record",
  "name": "Payment",
  "namespace": "io.ksml.example",
  "fields": [
    { "name": "id", "type": { "type": "string", "logicalType": "uuid" } },
    { "name": "amount", "type": { "type": "bytes", "logicalType": "decimal", "precision": 10, "scale": 2 } },
    { "name": "created_at", "type": { "type": "long", "logicalType": "timestamp-millis" } }
  ]
}
```

In a Python function you set these fields with plain values:

```python
import time

value["id"] = "123e4567-e89b-12d3-a456-426614174000"
value["amount"] = "123.45"
value["created_at"] = round(time.time() * 1000)
```

### Binary

Binary data represents raw bytes for custom protocols. It uses the default serializers/deserialiers from Kafka to
write/read the data from topics.

The binary notation only accepts internal types and no schema. When writing out lists or structs, it falls back to JSON
encoding and writes out strings with the encoded values.

**Syntax:**

```yaml
keyType: binary:string
valueType: binary:struct
```

**Example:**

```yaml
streams:
  binary_data:
    topic: binary-messages
    keyType: bytes                   # Reads/writes as a byte array
    valueType: binary:list(string)   # Reads/writes as a JSON array, i.e., a string containing "["a", "b", ...]"
```

### CSV

CSV (Comma-Separated Values) is a simple tabular data format.

**Syntax:**

```yaml
# Loads schema_name.csv from the local schema directory
keyType: csv:<schema_name>
```

**Example:**

```yaml
streams:
  sales_data:
    topic: sales-data
    keyType: string
    valueType: csv:SalesRecord

  inventory_data:
    topic: inventory-data
    keyType: string
    valueType: csv:InventoryRecord
```

### Binary

Binary data represents raw bytes for custom protocols. It uses the default serializers/deserialiers from Kafka to
write/read the data from topics.

The binary notation only accepts internal types and no schema. When writing out lists or structs, it falls back to JSON
encoding and writes out strings with the encoded values.

**Syntax:**

```yaml
keyType: binary:string
valueType: binary:struct
```

**Example:**

```yaml
streams:
  binary_data:
    topic: binary-messages
    keyType: bytes                   # Reads/writes as a byte array
    valueType: binary:list(string)   # Reads/writes as a JSON array, i.e., a string containing "["a", "b", ...]"
```

### CSV

CSV (Comma-Separated Values) is a simple tabular data format.

**Syntax:**

```yaml
# Loads schema_name.csv from the local schema directory
keyType: csv:<schema_name>
```

**Example:**

```yaml
streams:
  sales_data:
    topic: sales-data
    keyType: string
    valueType: csv:SalesRecord

  inventory_data:
    topic: inventory-data
    keyType: string
    valueType: csv:InventoryRecord
```

### JSON

JSON is a text-based, human-readable format for data transfer.

**Syntax:**

```yaml
# JSON is always schemaless
valueType: json
```

**Example:**

```yaml
streams:
  user_profiles:
    topic: user-profiles
    keyType: string
    valueType: json

  orders:
    topic: orders
    keyType: string
    valueType: json
```

Python functions can return JSON by returning a dictionary:

```yaml
functions:
  merge_key_value_data:
    type: valueTransformer
    expression: {'key': key, 'value': value}
    resultType: json
```

### JSON Schema

JSON Schema adds vendor-specific schema support to JSON serialization. Make sure to specify
the [correct notation configuration](configuration-reference.md#notation-configuration) in `ksml-runner.yaml` to select
the correct implementation (Apicurio or Confluent).

**Syntax:**

```yaml
# Loads schema_name.json from the local schema directory
keyType: jsonschema:<schema_name>
# Or for the dynamic lookup in the configured schema registry
valueType: jsonschema
```

**Example:**

```yaml
streams:
  user_profiles:
    topic: user-profiles
    keyType: string
    valueType: jsonschema:UserProfile
```

KSML reads the JSON Schema `format: uuid` on a string field as a `uuid` logical type, and keeps the `format` when it
writes the schema back, so a `uuid` field stays a `uuid` field. Other string formats such as `date-time` are not
mapped to logical types yet.

### Protobuf

Protobuf is a popular encoding format developed by Google. KSML reads and writes Protobuf records itself, with a
message from the `.proto` files in the schema directory. In `ksml-runner.yaml`, use a notation entry of type
`apicurio_protobuf`, see [Notation Configuration](configuration-reference.md#notation-configuration).

**Syntax:**

```yaml
# The name of a message, best its full name with a leading dot, such as .shop.Order
valueType: protobuf:<message name>
```

The name after `protobuf:` is the name of a message, not the name of a file. At startup KSML reads all `.proto` files
of the schema directory and its sub-folders, once. An `import` path starts at the schema directory. KSML finds the
message in two steps:

1. The name is the full name of a message, for example `shop.Order` for the message `Order` in `package shop;`, and
   not also the end of another full name. A name that starts with a dot, such as `.shop.Order`, is only looked up as
   a full name.
2. Otherwise the name is the end of exactly one full name, cut at a dot. `Order`, `v2.Order` and `Order.Item` (a
   nested message) are such ends. `der` never matches `Order`.

For example, with `anything.proto` that declares `shop.Order` and `order_v2.proto` that declares `shop.v2.Order`,
`protobuf:shop.Order` and `protobuf:v2.Order` each find one message. `protobuf:Order` stops KSML, because it fits both:

```text
Protobuf schema 'Order' is ambiguous: shop.Order (anything.proto), shop.v2.Order (order_v2.proto).
Use a longer name, for example 'shop.Order' or 'v2.Order'.
```

A name can become ambiguous when someone adds a file to the schema directory later. This is also true for a full
name: `protobuf:shop.Order` stops KSML when a file with `com.shop.Order` is added. Only a name with a leading dot, such
as `protobuf:.shop.Order`, can never become ambiguous, so use that form. `protobuf:order_v2` (a file name) stops KSML
too. Some more rules:

- Two files that declare the same full name stop KSML, also when no stream uses the name.
- A `.proto` file that does not parse is left out with a warning. A short name then stops KSML, because KSML can not know
  whether the left-out file has a message with that name. Full names keep working. A `.desc` file that is not a
  descriptor set stops KSML, and so does a sub-folder that KSML can not read.
- The Google well-known types, such as `google.protobuf.Timestamp`, can be imported, but are never found by a name
  after `protobuf:`.
- KSML follows symbolic links, such as the links of a Kubernetes ConfigMap, and skips files and folders whose name
  starts with a dot.
- A proto2 group or an `edition` line in a `.proto` file stops KSML, also when no stream uses the file. Put a descriptor set in the schema directory
  instead: a `.desc` file made with `protoc --include_imports --descriptor_set_out=Name.desc`. When a `.proto` file
  has the same path as a file in a descriptor set, KSML uses the descriptor set. A descriptor set with an Edition
  stops KSML.
- The schema that KSML registers keeps the custom options and `extend` blocks of your `.proto` file. With
  `apicurio_protobuf` KSML adds them to the schema that Apicurio prints from the file, so a change to a comment or
  to the way a type name is written does not give a new schema version. A file from a descriptor set has no text, so
  with `apicurio_protobuf` its custom options and `extend` blocks are left out. A KSML version before 2.0 left them
  out, so a file that has them gets a new schema version in the registry at the first write after the upgrade. Other
  files keep their schema version.
- With the Apicurio wire format, KSML can not write a nested message to a topic. Set `wireFormat: confluent` on the notation to write one. When a stream writes a message that
  an imported file declares, the subject in the registry must hold that imported file.

A Protobuf type without a message name, such as `valueType: protobuf`, stops KSML at startup.

**Example:**

```yaml
streams:
  user_profiles:
    topic: user-profiles
    keyType: string
    valueType: protobuf:shop.UserProfile
  orders:
    topic: orders
    keyType: string
    valueType: protobuf:shop.Order
```

A `bytes` field reaches Python as `bytes`. It takes Python `bytes`, a `bytearray`, a list of numbers from 0 to 255, or a text with base64. KSML reads every text for a `bytes` field as base64, so a
Python function that wants to write raw bytes must return `bytes`, not a string. For example, the text `"test"` is
valid base64, so KSML writes it as 3 other bytes, without an error. Return `b"test"` to write the 4 bytes of `test`.

A proto2 field with a custom default, such as `optional int32 x = 1 [default = 5]`, is not in the dict when it is not
set. Use `value.get("x", 5)` to read it with its default. A `float` field reaches Python with its exact value, so
`0.1` shows as `0.10000000149011612`. Use `round()` when you compare or show it.

A `oneof` shows in Python as one field for each of its members, under the name of the member. A member that is not
set is not in the record, so read a member with `value.get("text")`, which gives `None` then. To write a `oneof`, set one of its members. The name of the `oneof` itself is not a field.

A whole number written to a `float` or `double` field is rounded when the field can not hold it exactly. For example,
`9007199254740993` becomes `9007199254740992` in a `double` field.

A `uint64` or `fixed64` field reaches Python as a positive `int` from 0 to `18446744073709551615` (2^64 - 1), also in a
list, a `oneof`, a map value and a `UInt64Value`. A map key of such a type stays a positive text. Python may write an
`int` in the same range; a negative number fails the record with the name of the field. When such a value goes to
another format, JSON gets the same number, a `double` gets it rounded, and an Avro `long` fails for a value above
`9223372036854775807`.

The Google well-known types show in Python as plain values, like in the JSON form of Protobuf. Python can write them
in the same form:

| Type | Python reads | Python may write |
|---|---|---|
| `Int32Value`, `Int64Value`, `UInt32Value`, `UInt64Value`, `DoubleValue`, `FloatValue`, `BoolValue`, `StringValue`, `BytesValue` | The value, such as `5` or `"hi"`. A field that is not set is not in the dict | The value, `None` for not set, or `{"value": 5}`. `0` is written as a set field |
| `Struct` | A dict, such as `{"a": 1.0, "b": [True, None]}` | A dict |
| `Value` | One value: `None`, a `bool`, a `float`, a `str`, a dict or a list | The same. `None` is written as `null_value` |
| `ListValue` | A list, such as `[1.0, "a"]` | A list |
| `Timestamp` | A dict, such as `{"seconds": 1767225600, "nanos": 0}` | The dict, or a text such as `"2026-01-01T00:00:00Z"` |
| `Duration` | A dict, such as `{"seconds": 1, "nanos": 500000000}` | The dict, or a text such as `"1.5s"` |
| `Any`, `FieldMask`, `Empty` | A dict with the fields of the message, such as `{"paths": ["a.b"]}` for a `FieldMask` | The same |

A `Struct`, `Value` or `ListValue` holds every number as a `float`, so `1` reads back as `1.0`. An `int` that a
`float` can not hold exactly, such as `2**53 + 1`, fails the record. A dict with the key `fields` is written as a
`Struct` with the key `fields`, not as the inner form of a `Struct`. A `Timestamp` and a `Duration` stay a dict, because
a Python `datetime` holds only microseconds and would lose the nanoseconds.

#### Fields that the .proto does not have

A producer can write a record with a newer schema that has more fields than the `.proto` of the stream. KSML keeps
these fields as they are, as unknown fields, and writes them back when the record goes to a topic with the same
message. A Python dict of a Protobuf message has two keys for this:

- `@descriptor` is a number that tells KSML which message the dict came from. Every dict of a Protobuf message has it.
- `@unknown` holds the unknown fields as `bytes`. It is only there when the record has unknown fields.

These keys show in `value.keys()`, `len(value)`, `str(value)`, `json.dumps(value)` and in log lines, and a compare
with a plain dict, such as `value == {"id": "o1"}`, is `False`. Python code must not change them. Code that loops over
all keys, or compares whole dicts, should skip the keys that start with `@`:

```python
fields = {k: v for k, v in value.items() if not k.startswith("@")}
```

KSML removes both keys when the dict goes to another message or another format, such as JSON. To keep the unknown
fields, change the dict that the function got, or copy it with `{**value}`. A new dict, such as
`{"id": value["id"]}`, does not have them. When a function returns a dict of the same message without the unknown
fields of its input, KSML logs a warning once, then at most once a minute with a count, and counts the record in
`ksml_protobuf_dropped_fields_total`:

```text
Python function enrich_order returned shop.Order without the unknown fields [3, 7] of its input; they are not written. Change the dict that the function got to keep them
```

KSML compares the field numbers, not the values. A reducer that returns one of its two values gives no warning when
both values have the same unknown field numbers. A join that returns `{**left, **right}` keeps the unknown fields of
the right side only, and gives this warning when the left side has a number that the right side does not have.

Keys are the exception. Kafka Streams compares keys by their bytes, so KSML drops the unknown fields when it reads a
Protobuf key, and a Protobuf key has no `@unknown`. Two keys with the same fields and other unknown fields are then
one key in a group, a join, a table or a store, and the output topic gets the key without them. A key that a function
makes from a value loses its unknown fields when KSML writes it to a state store or an internal topic.

#### The writer schema check

When a record has a schema id, KSML gets the producer's schema of that id from the registry once, before it reads the
first record with that id. It compares the message of that schema with the message of the stream. A new field, a
removed or renamed field and a new enum value are fine. A type that KSML can not read exactly, such as an `int64` read
as an `int32`, a field name with another number, or another message name, is a difference.

With `writerSchemaCheck: fail` (the default), KSML logs one error line for a schema id with a difference, and its
records fail and follow the error handler. Kafka Streams logs a warning with a stack trace for each failed record. With `warn`, KSML logs the difference once and reads the records with the `.proto` of the stream. A schema id
with new fields is logged once at INFO level and counted in `ksml_protobuf_newer_schemas_total`: restart KSML with the
new `.proto` to read the new fields.

The check does not run for the internal topics of KSML. A schema id that the registry does not know fails its records,
and KSML asks again after 5 minutes. When the registry can not be reached, KSML stops with `fail`, and reads on without
the check with `warn`, and tries again after 5 minutes. Records with a Confluent schema GUID instead of a schema id are
read without the check. A producer's schema that KSML can not parse is logged once with a warning, and its records are
read with the `.proto` of the stream.

#### A changed .proto of stored data

KSML keeps Protobuf data in its state stores, in the buffers of `suppress` and in its internal topics (changelog
and repartition topics). When you change
the `.proto` of such data, KSML reads the old data with the new `.proto`. So KSML keeps each key and value message that
it used for a store or internal topic in the compacted topic `<application.id>-ksml-descriptors`, and at startup,
before Kafka Streams starts, it compares the local messages with the kept ones. It uses the rules of
[the writer schema check](#the-writer-schema-check):

- A new field, a removed field, a new enum value and a type that KSML reads exactly, such as an `int32` field that
  becomes `int64`, are fine.
- A field with a new name and the same number is fine. KSML logs it at INFO level at the first start with the new
  name. The old name stays in use as long as the store holds data written with it: a new field with the old name and
  another number stops KSML until a reset.
- Any other change stops KSML, for example `int32` to `sint32`, `int64` to `int32`, a field name with another
  number, an enum value with another number, or another message name. The error names the store or topic, the message
  and the field, and the two ways out:

```text
KSML can not start. State store 'agg-store' holds values of s.Agg written with another .proto (descriptor
1ef0b4ab99bcca55), and the local .proto reads them differently: [message s.Agg, field 'total': ...]. Deploy a .proto
that reads this data, such as the last .proto that ran, or reset the application (the Kafka Streams application reset
tool, and delete the local state) to start with empty state.
```

KSML keeps a message from the first start with it, because it can not know when the first record is written with it.
So a rollback after a safe change is also stopped when the rollback reads the data differently: from `int64` back to
`int32`, for example, after the `int64` version ran once. Deploy the newer `.proto` again, or reset the application.

KSML creates the topic with one partition, `cleanup.policy=compact`, and the `replication.factor` and `topic.*`
settings of the Kafka Streams configuration. Its name starts with the application id, like the other internal topics,
so the rights for those also cover it. If topics are created by hand in your cluster, create it before the first
start, with one partition and `cleanup.policy=compact`. Without compaction the kept messages expire and the check
stops working, so KSML logs a warning when the topic has another `cleanup.policy`. KSML skips this warning when it can
not read the topic settings, for example with Axual topic name resolving. When KSML can not create, read or write the
topic, it stops.

After a reset with the Kafka Streams reset tool, the changelog and repartition topics are empty or gone and the local
state is deleted, so KSML finds the stores and topics empty. It then removes the kept messages of that store or topic
and starts. A store with `logging: false` has no changelog topic, so KSML checks it only on an instance that has its
local files. An instance without them starts, and logs a warning when the change would stop an instance that has
them. Another instance can still have the data, so KSML never removes the kept messages of such a store. For a
reset of an application with such a store, also delete the topic `<application.id>-ksml-descriptors`: the reset tool
keeps it, and KSML creates it again at the next start.

The check does not cover:

- A field number that is used again for another field of the same type. By its bytes it is a renamed field, so KSML
  reads the old data as the new field.
- A table whose store uses its own topic as changelog, and a global table: they keep the bytes of the producer, and
  the writer schema check covers them.
- The stores and topics of a foreign key join, when the key of the left table is Protobuf.
- A rolling deploy: while instances with the old and the new `.proto` run at the same time, both write to the same
  stores.

#### Fields that the message does not have

When KSML writes a Protobuf record, the data can have fields that the message does not have, for example a Python
dict with a key too many, or an Avro or JSON record with more fields. The setting `extraFields` of the notation says
what KSML does with them:

- `fail` (the default): the record fails and follows the error handler, and is counted in
  `ksml_protobuf_errors_total` with the reason `extra-field`. The error lists all such fields in one line:
  `Protobuf message shop.Order has no fields [cnt]`.
- `drop`: KSML writes the record without these fields. It logs the fields once, then at most one line a minute with
  the number of records, and counts the records in `ksml_protobuf_dropped_fields_total` with the reason
  `extra-field`. The log names a field in a list or a map without its index or key, for example `items[].note`, so
  records with longer lists or other map keys give no new log line, and map keys stay out of the log.

The keys `@descriptor` and `@unknown`, and `@type` and `@schema` that 1.x code may still set, are never such fields.

When the fields of the data are known at startup, for example a stream with an Avro `.avsc` schema that goes to a
Protobuf `to`, KSML checks them at startup. With `fail` KSML then stops with the same error, and with `drop` it logs
the fields that it will drop.

To choose per stream, define two notations of the same type in `ksml-runner.yaml`, and pick one in the `valueType`:

```yaml
ksml:
  notations:
    protobuf:
      type: apicurio_protobuf
      schemaRegistry: apicurio
    protobuf_lenient:
      type: apicurio_protobuf
      schemaRegistry: apicurio
      extraFields: drop
```

```yaml
streams:
  orders:
    topic: orders
    valueType: protobuf:shop.Order           # fails a record with extra fields
  order_summaries:
    topic: order-summaries
    valueType: protobuf_lenient:shop.Summary # drops the extra fields
```

On Axual Cloud only the defaults are set (`extraFields: fail`). To drop fields there, add a `mapValues` step before
the `to` that keeps only the fields of the target message:

```yaml
- type: mapValues
  mapper:
    expression: '{k: v for k, v in value.items() if k in ("id", "total")}'
    resultType: protobuf:shop.Summary
```

A field that a newer producer adds is not an extra field. KSML reads it as an unknown field (see
[Fields that the .proto does not have](#fields-that-the-proto-does-not-have)), so `extraFields` does not
apply to it.

### XML

XML (Extensible Markup Language) is used for complex hierarchical data.

**Syntax:**

```yaml
# Loads schema_name.xsd from the local schema directory
keyType: xml:<schema_name>
# Or use schemaless XML
valueType: xml
```

**Example:**

```yaml
streams:
  customer_data:
    topic: customer-data
    keyType: string
    valueType: xml:CustomerData
```

## Schema Management

When working with structured data, it's important to manage your schemas effectively.

### Examples

**See a working example for every type of schema in this tutorial**:

- [Schema Examples](../tutorials/beginner/data-formats.md)

### Local Files vs. Schema Registry

**Local Schema Files:**
When a schema name is specified (e.g., `avro:SensorReading`), KSML loads the schema from a local file in the`schemaDirectory`. The notation determines the filename extension:

- Avro schemas: `.avsc` extension
- XML schemas: `.xsd` extension
- CSV schemas: `.csv` extension
- JSON schemas: `.json` extension

```yaml
streams:
  sensor_data:
    topic: sensor-reading
    keyType: string
    valueType: avro:SensorReading  # Looks for SensorReading.avsc in schemaDirectory
```

**Schema Registry Lookup:**
When no schema name is specified and the notation is backed by a schema registry (e.g., `confluent_avro`), KSML fetches
the latest schema from the registry at startup using the topic name:

```yaml
streams:
  sensor_data:
    topic: sensor-reading
    keyType: string
    valueType: confluent_avro  # Fetches latest schema for "sensor-reading-value" from registry
```

KSML uses the Confluent `TopicNameStrategy` to derive the subject name:

- Value schemas: `{topic}-value` (e.g., `sensor-reading-value`)
- Key schemas: `{topic}-key` (e.g., `sensor-reading-key`)

This is particularly useful when:

- Schemas are dynamically generated by external systems (e.g., Kafka Connect producing Avro from database tables)
- You prefer not to maintain local copies of schemas that already exist in the registry
- You want to always use the latest schema version without manual file updates

## Type Conversion

KSML handles type conversion differently depending on the context:

| Context       | Conversion Type | When to Use                                   |
|---------------|-----------------|-----------------------------------------------|
| **Functions** | Automatic       | When `resultType` differs from returned value |
| **Streams**   | Explicit        | When input/output stream formats differ       |

### Function Type Conversion (Automatic)

Functions automatically convert return values to match their declared `resultType` when possible:

**Successful Conversions:**

- Any type → string: Always works via automatic `.toString()` conversion
- String → numeric types (int, long, float, double): Works only if string contains a valid numeric value (e.g., "123" →
  int)
- Numeric conversions: Work between compatible numeric types (int ↔ long, float ↔ double)
- Complex types: Dict → JSON, lists/structs/tuples with matching schemas

**Failed Conversions:**

- Invalid string → numeric: Throws exception and stops processing (e.g., "not_a_number" → int fails)
- Incompatible complex types: Mismatched schemas or structures

**Example:**

```yaml
functions:
  string_to_int:
    type: valueTransformer
    code: |
      result = "123"        # Valid numeric string
    expression: result
    resultType: int         # ← Succeeds: converts "123" → 123

  invalid_conversion:
    type: valueTransformer
    code: |
      result = "not_a_number"  # Invalid numeric string
    expression: result
    resultType: int         # ← Fails: throws conversion exception
```

??? info "Working example - Automatic type conversion in functions"

    Producer:
    ```yaml
    --8<-- "docs-examples/reference/data-types/auto-conversion-producer.yaml"
    ```

    Processor:
    ```yaml
    --8<-- "docs-examples/reference/data-types/auto-conversion-processor.yaml"
    ```

### Stream Format Conversion (Explicit)

Streams require explicit `convertValue` operations when formats differ:

```yaml
pipelines:
  example_pipeline:
    from: json_input      # JSON format
    via:
      - type: convertValue
        into: string      # Must explicitly convert
    to: string_output     # String format
```

Without `convertValue`, KSML will fail with a type mismatch error.

??? info "Working example - Explicit stream conversion"

    Producer:
    ```yaml
    --8<-- "docs-examples/reference/data-types/explicit-conversion-producer.yaml"
    ```

    Processor:
    ```yaml
    --8<-- "docs-examples/reference/data-types/explicit-conversion-processor.yaml"
    ```

### Chaining Multiple Conversions

Chain `convertValue` operations for complex transformations:

```yaml
pipelines:
  multi_conversion:
    from: json_stream
    via:
      - type: convertValue
        into: string      # JSON → String
      - type: convertValue
        into: json        # String → JSON
    to: json_output
```

??? info "Working example - Chained conversions"

    Producer:
    ```yaml
    --8<-- "docs-examples/reference/data-types/multi-conversion-producer.yaml"
    ```

    Processor:
    ```yaml
    --8<-- "docs-examples/reference/data-types/multi-conversion-processor.yaml"
    ```

**Key Takeaway:** Functions convert automatically, streams need explicit conversion.

## Working with Multiple Formats in a Single Pipeline

Process different data formats within one KSML definition using separate pipelines.

This producer generates both JSON config data and Avro sensor data:

??? info "Producer definition (click to expand)"

    ```yaml
    {% include "../../ksml/src/test/resources/docs-examples/beginner-tutorial/different-data-formats/producer-multiple-formats.yaml" %}
    ```

This processor shows two pipelines handling different formats (Avro and JSON) and combining results:

??? info "Processor definition for working with multiple formats in a single pipeline (click to expand)"

    ```yaml
    {% include "../../ksml/src/test/resources/docs-examples/beginner-tutorial/different-data-formats/processor-multiple-formats.yaml" %}
    ```

## Type Definition Quoting Rules

In KSML, quotes around type definitions are **always optional**. KSML can parse all type expressions correctly whether
they have quotes or not. The choice to use quotes is purely a matter of style and preference.

### All Type Expressions Work Without Quotes:

```yaml
# Basic types
keyType: string
valueType: json
resultType: int
```

```yaml
# Complex types
keyType: enum(PENDING, PROCESSING, SHIPPED)
valueType: map(string)
resultType: windowed(string)
resultType2: list(int)
resultType3: tuple(string, json)
```

```yaml
# Composed types
keyType: union(null, string)
valueType: list(tuple(string, json)) # [(string, json)] also valid
resultType: (string, json)
```

```yaml
# Notation prefixes (with colons)
valueType: avro:SensorData
resultType: protobuf:UserProfile
```

```yaml
# With quotes (also valid)
valueType: list(tuple(string, json)) # [(string, json)] also valid
resultType: enum(PENDING, SHIPPED)
```

### YAML Syntax Highlighting Note

Some YAML syntax highlighters may incorrectly interpret bracket notation like `[(string, json)]`, expecting an array
syntax after the opening bracket.

For better highlighting, use quotes `"[(string, json)]"` or the cleaner `list(tuple(string, json))` syntax.

### Summary:

**All type expressions work without quotes in KSML.** Use quotes only if you prefer them for style, but they are never
functionally required. For bracket notation, consider using the `list()` function syntax for cleaner, more readable
code.
