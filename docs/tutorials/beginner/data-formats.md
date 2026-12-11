# Working with Different Data Formats

Learn how to process, convert, and validate data using KSML's supported formats through practical, hands-on examples. This tutorial provides complete working examples for each data format.

For comprehensive syntax reference and format details, see the [Data Types and Formats Reference](../../reference/data-and-formats-reference.md).

## Prerequisites

- Basic understanding of Kafka concepts (topics, messages)
- Familiarity with basic KSML concepts (streams, functions, pipelines)

## Supported Data Formats

- **String**: Plain text (used in the [conversion example](#converting-between-data-formats))
- **JSON**: Structured data without schema validation
- **Avro**: Binary format with schema registry integration
- **JsonSchema**: JSON data validated against a JSON Schema (local `.json` file or schema registry)
- **CSV**: Tabular data with optional schema
- **XML**: Hierarchical data with XSD schema support
- **Binary**: Raw bytes for custom protocols

## Specifying Data Formats

When defining streams in KSML, you specify the data format using the `keyType` and `valueType` properties:

??? info "Specifying data formats (click to expand)"

    ```yaml
    streams:
      json_stream:
        topic: example_json_topic
        keyType: string
        valueType: json

      avro_stream:
        topic: example_avro_topic
        keyType: string
        valueType: avro:SensorData
    ```

Schema-based formats (Avro, JsonSchema, XML, CSV) can specify a schema name: `format:SchemaName` (e.g., `avro:SensorData`). For notations backed by a schema registry (e.g., `confluent_avro`), the schema name can be omitted — KSML will fetch the latest schema from the registry using the topic name. See the [Data Types and Notations Reference](../../reference/data-and-formats-reference.md#local-files-vs-schema-registry) for details.

The `keyType` and `valueType` of a stream decide how KSML turns the bytes on a topic into a value for your Python code, and back into bytes when it writes:

```mermaid
--8<-- "snippets/mermaid-init.txt"
graph LR
    %% Reading and writing
    In[("Input topic<br/>bytes")]
    Read["<b>Read</b><br/>input stream's<br/>keyType / valueType"]
    Python["<b>Your Python code</b><br/>json, avro, jsonschema, csv, xml: dict<br/>string: str<br/>bytes: bytes"]
    Write["<b>Write</b><br/>output stream's<br/>keyType / valueType"]
    Out[("Output topic<br/>bytes")]

    %% Where the schema comes from
    Schema["<b>Schema</b><br/>registry: avro, jsonschema<br/>file in examples/: avro .avsc, jsonschema .json,<br/>csv .csv, xml .xsd<br/>none: json, string, bytes"]

    %% Data Flow
    In --> Read --> Python --> Write --> Out
    Schema -.-> Read
    Schema -.-> Write

    %% Styling
    --8<-- "snippets/mermaid-classes.txt"

    class In,Out topic
    class Read,Write operation
    class Python result
    class Schema external
```


## Working with Avro Data

Avro provides schema-based binary serialization with validation, evolution support, and compact encoding.

### Setup Requirements for Avro

**Avro format requires a schema registry**, so this tutorial needs a different docker-compose.yml than other tutorials.

Create `docker-compose.yml` with schema registry and pre-created topics:

??? info "Docker Compose Configuration (click to expand)"

    ```yaml
    {%
      include "../../local-docker-compose-setup-with-sr/docker-compose.yml"
    %}
    ```

Create `kowl-ui-config.yaml` for Kafka UI:

??? info "Kafka UI Configuration (click to expand)"

    ```yaml
    {%
      include "../../local-docker-compose-setup-with-sr/kowl-ui-config.yaml"
    %}
    ```

### KSML Runner Configuration Options

KSML supports two Avro implementations. Choose one based on your schema registry setup:

#### Option 1: confluent_avro (Confluent Schema Registry Compatible)

Use this configuration when working with Confluent Schema Registry or when you need full Confluent compatibility:

??? info "KSML Runner Configuration - confluent_avro (click to expand)"

    ```yaml
    {%
      include "../../../ksml-integration-tests/src/test/resources/docs-examples/beginner-tutorial/different-data-formats/avro-confluent/confluent_avro/ksml-runner.yaml"
    %}
    ```

**Key features:**

- Uses Confluent compatibility API (`/apis/ccompat/v7`)
- Full compatibility with Confluent Schema Registry ecosystem
- Works seamlessly with Kowl UI for schema viewing

#### Option 2: apicurio_avro (Apicurio Native API)

Use this configuration when working with Apicurio Schema Registry's native capabilities:

??? info "KSML Runner Configuration - apicurio_avro (click to expand)"

    ```yaml
    {%
      include "../../../ksml-integration-tests/src/test/resources/docs-examples/beginner-tutorial/different-data-formats/avro/apicurio_avro/ksml-runner.yaml"
    %}
    ```

**Key features:**

- Uses Apicurio native API (`/apis/registry/v3`)
- Apicurio-specific features and configuration options
- **KSML 2.0.0 supports `/v3` endpoint only** (does not support `/v2` endpoint)

**Important Notes:**

- **Kowl UI compatibility warning**: When using `apicurio_avro`, you may see compatibility mode warnings in Kowl. This is expected because Kowl only supports the Confluent compatibility endpoint (`/apis/ccompat/v7`) for viewing schemas, while `apicurio_avro` uses the native Apicurio API.
- The warning doesn't affect schema viewing in Kowl UI nor KSML functionality. Everything works correctly.

#### Running the Examples

- For each example, create `producer.yaml` and `processor.yaml` files and reference them from your chosen `ksml-runner.yaml`
- Restart KSML: `docker compose down && docker compose up -d && docker compose logs ksml -f` (which is faster than `docker compose restart ksml`)

### Avro Examples

This producer generates JSON data that KSML automatically converts to Avro format using the schema registry:

??? info "Producer definition for Avro messages (click to expand)"

    ```yaml
    {%
      include "../../../ksml-integration-tests/src/test/resources/docs-examples/beginner-tutorial/different-data-formats/avro/producer-avro.yaml"
    %}
    ```

Create `examples/SensorData.avsc` schema file (JSON format, auto-loaded from working directory):

??? info "Avro Schema for examples below (click to expand)"

    ```json
    {%
      include "../../../ksml-integration-tests/src/test/resources/docs-examples/beginner-tutorial/different-data-formats/avro/SensorData.avsc"
    %}
    ```

This processor converts Avro messages to JSON using the `convertValue` operation. It is the processor used by the `apicurio_avro` runner configuration above:

??? info "Avro to JSON conversion processor (click to expand)"

    ```yaml
    {%
      include "../../../ksml-integration-tests/src/test/resources/docs-examples/beginner-tutorial/different-data-formats/avro/processor-avro-convert.yaml"
    %}
    ```

This processor transforms Avro data (uppercases sensor names) while maintaining the Avro format. It reads from a different topic, `sensor_data_avro_confluent`, and is the processor used by the `confluent_avro` runner configuration above. Use this producer for it; it is the same as the producer above, except for the topic:

??? info "Producer definition for the Avro transformation (click to expand)"

    ```yaml
    {%
      include "../../../ksml-integration-tests/src/test/resources/docs-examples/beginner-tutorial/different-data-formats/avro-confluent/producer-avro.yaml"
    %}
    ```


??? info "Avro transformation processor (click to expand)"

    ```yaml
    {%
      include "../../../ksml-integration-tests/src/test/resources/docs-examples/beginner-tutorial/different-data-formats/avro-confluent/processor-avro-transform.yaml"
    %} 
    ```

## Working with JsonSchema Data

JsonSchema provides structured JSON data validation with schema registry support and strict type enforcement, enabling schema evolution and compatibility checks.

### Setup Requirements for JsonSchema

JsonSchema requires a schema registry setup with manual schema registration. Use this Docker Compose configuration:

??? info "Docker Compose setup with JsonSchema support (click to expand)"

    ```yaml
    {%
      include "../../local-docker-compose-setup-with-sr-jsonschema/docker-compose.yml"
    %}
    ```

**Key features:**

- Includes automatic JsonSchema schema registration service (`schema-registration`)
- Creates topics for JsonSchema examples
- Uses Apicurio Schema Registry with both Confluent compatibility API and native Apicurio API endpoints

Create the required Kafka UI configuration file for schema registry integration:

??? info "Kafka UI Configuration (kowl-ui-config.yaml) (click to expand)"

    ```yaml
    {%
      include "../../local-docker-compose-setup-with-sr-jsonschema/kowl-ui-config.yaml"
    %}
    ```

**Note:** This configuration file is essential for the Kafka UI (Kowl) to connect to both Kafka brokers and the schema registry for viewing schemas and deserializing messages.

Configure KSML runner for JsonSchema processing:

??? info "KSML Runner configuration for JsonSchema (click to expand)"

    ```yaml
    {%
      include "../../../ksml-integration-tests/src/test/resources/docs-examples/beginner-tutorial/different-data-formats/jsonschema/apicurio_jsonschema/ksml-runner.yaml"
    %}
    ```

**Important configuration details:**

- Defines schema registry: `my_apicurio_registry` (for JsonSchema)
- Shows how to configure **`apicurio_jsonschema`** notation
- JsonSchema schemas must be **manually registered** with Apicurio (auto-registration not supported by Apicurio)

### JsonSchema Examples

This producer generates JSON data that KSML validates against JsonSchema format using the schema registry:

??? info "Producer definition for JsonSchema messages (click to expand)"

    ```yaml
    {%
      include "../../../ksml-integration-tests/src/test/resources/docs-examples/beginner-tutorial/different-data-formats/jsonschema/jsonschema-producer.yaml"
    %}
    ```

Create `examples/SensorData.json` schema file (JSON Schema format, manually registered via Docker service):

??? info "JsonSchema Schema for examples below (click to expand)"

    ```json
    {%
      include "../../../ksml-integration-tests/src/test/resources/docs-examples/beginner-tutorial/different-data-formats/jsonschema/SensorData.json"
    %}
    ```

This processor transforms JsonSchema data (adds processing timestamp and uppercase sensor ID) then converts to JSON format:

??? info "JsonSchema transformation processor (click to expand)"

    ```yaml
    {%
      include "../../../ksml-integration-tests/src/test/resources/docs-examples/beginner-tutorial/different-data-formats/jsonschema/jsonschema-processor.yaml"
    %}
    ```

## Working with Schemaless JSON Data

JSON provides flexible, human-readable structured data without schema validation requirements.

### Setup Requirements

JSON data processing does not require a schema registry. Make sure there is a running Docker Compose KSML environment as described in the [Quick Start](../../getting-started/quick-start.md). Add the following topics to your `kafka-setup` service in docker-compose.yml to run the examples:

??? info "Topic creation commands - click to expand"

    ```yaml
    # JSON examples
    kafka-topics.sh --create --if-not-exists --bootstrap-server broker:9093 --partitions 1 --replication-factor 1 --topic sensor_data_json_raw && \
    kafka-topics.sh --create --if-not-exists --bootstrap-server broker:9093 --partitions 1 --replication-factor 1 --topic sensor_data_json_processed && \
    ```

This producer generates JSON sensor data directly (no format conversion needed):

??? info "Producer definition for JSON messages (click to expand)"

    ```yaml
    {% include "../../../ksml/src/test/resources/docs-examples/beginner-tutorial/different-data-formats/producer-json.yaml" %}
    ```

This processor demonstrates key-value transformation using `keyValueTransformer` to modify both message keys and values:

??? info "Processor definition for JSON messages (click to expand)"

    ```yaml
    {% include "../../../ksml/src/test/resources/docs-examples/beginner-tutorial/different-data-formats/processor-json.yaml" %}
    ```

## Working with CSV Data

CSV handles tabular data with schema-based column definitions and structured object access.

### Setup Requirements

CSV data processing does not require a schema registry. Make sure there is a running Docker Compose KSML environment as described in the [Quick Start](../../getting-started/quick-start.md). Add the following topics to your `kafka-setup` service in docker-compose.yml to run the examples:

??? info "Topic creation commands - click to expand"

    ```yaml
    # CSV examples
    kafka-topics.sh --create --if-not-exists --bootstrap-server broker:9093 --partitions 1 --replication-factor 1 --topic ksml_sensordata_csv && \
    kafka-topics.sh --create --if-not-exists --bootstrap-server broker:9093 --partitions 1 --replication-factor 1 --topic ksml_sensordata_csv_processed && \
    ```

Create `examples/SensorData.csv` schema file (defines column order):

??? info "CSV schema (click to expand)"

    ```yaml
    {%
      include "../../../ksml-integration-tests/src/test/resources/docs-examples/beginner-tutorial/different-data-formats/csv/SensorData.csv"
    %}
    ```

This producer generates JSON data that KSML converts to CSV format using the schema:

??? info "Producer definition for CSV messages (click to expand)"

    ```yaml
    {%
      include "../../../ksml-integration-tests/src/test/resources/docs-examples/beginner-tutorial/different-data-formats/csv/csv-producer.yaml"
    %}
    ```

This processor demonstrates CSV data manipulation (uppercases city names) while maintaining CSV format:

??? info "Processor definition for CSV messages (click to expand)"

    ```yaml
    {%
      include "../../../ksml-integration-tests/src/test/resources/docs-examples/beginner-tutorial/different-data-formats/csv/csv-processor.yaml"
    %}
    ```

A CSV message has no field names, only values in a fixed order. KSML takes the names from the header line in `SensorData.csv`, so your Python code gets a dict. The diagram below follows one message through the processor:

```mermaid
--8<-- "snippets/mermaid-init.txt"
graph TB
    %% Schema and input
    Schema["<b>SensorData.csv</b><br/>name,timestamp,value,type,unit,color,city,owner"]
    In@{ shape: doc, label: "<b>ksml_sensordata_csv</b><br/>sensor6,1754376106863,12,TEMPERATURE,%,black,Rotterdam,Alice" }

    %% Python
    Dict@{ shape: doc, label: "<b>Python dict</b><br/>name: sensor6, timestamp: 1754376106863<br/>value: 12, type: TEMPERATURE<br/>unit: %, color: black<br/>city: Rotterdam, owner: Alice" }
    Upper["<code>transformValue</code><br/>uppercase_city"]
    Out@{ shape: doc, label: "<b>ksml_sensordata_csv_processed</b><br/>sensor6,1754376106863,12,TEMPERATURE,%,black,ROTTERDAM,Alice" }

    %% Data Flow
    In -->|"read with csv:SensorData"| Dict
    Schema -.->|"column names"| Dict
    Dict --> Upper
    Upper -->|"write with csv:SensorData"| Out

    %% Styling
    --8<-- "snippets/mermaid-classes.txt"

    class Schema external
    class In,Dict message
    class Upper operation
    class Out result
```

## Working with XML Data

XML (eXtensible Markup Language) is a structured format for representing hierarchical data with custom tags and attributes.

### Setup Requirements

XML data processing does not require a schema registry. Make sure there is a running Docker Compose KSML environment as described in the [Quick Start](../../getting-started/quick-start.md). Add the following topics to your `kafka-setup` service in docker-compose.yml to run the examples:

??? info "Topic creation commands - click to expand"

    ```yaml
    # XML examples
    kafka-topics.sh --create --if-not-exists --bootstrap-server broker:9093 --partitions 1 --replication-factor 1 --topic ksml_sensordata_xml && \
    kafka-topics.sh --create --if-not-exists --bootstrap-server broker:9093 --partitions 1 --replication-factor 1 --topic ksml_sensordata_xml_processed && \
    ```

- XML data is represented as nested elements with opening and closing tags
- Elements can contain text content, attributes, and child elements
- XSD (XML Schema Definition) defines the structure, data types, and constraints for XML documents

Like the CSV example, `SensorData.xsd` describes the fields, and your Python code gets a dict with one entry per element.

### Requirements for running KSML XML definitions

To run KSML XML processing definitions below, please follow these steps:

- Save this `examples/SensorData.xsd` as XML schema:

??? info "XSD schema (click to expand)"

    ```xml
    {%
      include "../../../ksml-integration-tests/src/test/resources/docs-examples/beginner-tutorial/different-data-formats/xml/SensorData.xsd"
    %}
    ```

- Use this `examples/producer.yaml` that produces XML messages that our processing definition below can work with:

??? info "Producer definition for XML messages (click to expand)"

    ```yaml
    {%
      include "../../../ksml-integration-tests/src/test/resources/docs-examples/beginner-tutorial/different-data-formats/xml/producer-xml.yaml"
    %}
    ```

This processor demonstrates XML data manipulation (uppercases city names) while maintaining XML format:

??? info "Processor definition for XML messages (click to expand)"

    ```yaml
    {%
      include "../../../ksml-integration-tests/src/test/resources/docs-examples/beginner-tutorial/different-data-formats/xml/processor-xml.yaml"
    %}
    ```

- Please note that `kowl` is not capable of deserializing XML messages and will display the value of the messages as blank.
- To read the XML messages use kcat:

```shell
kcat -b localhost:9092 -t ksml_sensordata_xml -C -o -1 -c 1 -f '%s\n' | xmllint --format -
```

??? info "XML message example (click to expand)"

    ```xml
    <?xml version="1.1" encoding="UTF-8"?>
    <SensorData>
      <city>Rotterdam</city>
      <color>black</color>
      <name>sensor6</name>
      <owner>Alice</owner>
      <timestamp>1754376106863</timestamp>
      <type>TEMPERATURE</type>
      <unit>%</unit>
      <value>12</value>
    </SensorData>
    ```

## Working with Binary Data

Binary data represents raw bytes as sequences of numeric values ranging from 0 to 255, ideal for handling non-text content like images, files, or custom protocols.

### Setup Requirements

Binary data processing does not require a schema registry. Make sure there is a running Docker Compose KSML environment as described in the [Quick Start](../../getting-started/quick-start.md). Add the following topics to your `kafka-setup` service in docker-compose.yml to run the examples:

??? info "Topic creation commands - click to expand"

    ```yaml
    # Binary examples
    kafka-topics.sh --create --if-not-exists --bootstrap-server broker:9093 --partitions 1 --replication-factor 1 --topic ksml_sensordata_binary && \
    kafka-topics.sh --create --if-not-exists --bootstrap-server broker:9093 --partitions 1 --replication-factor 1 --topic ksml_sensordata_binary_processed && \
    ```

- Python gets binary data as a `bytes` object, so `hashlib`, `base64` and `.decode()` work on it
- A function can return `bytes`, a `bytearray` or a list of numbers from 0 to 255
- To change single bytes, copy the value into a `bytearray` first, because `bytes` can not be changed
- Binary processing enables direct byte manipulation, bit-level operations, and efficient handling of structured binary formats

This producer creates simple binary messages as byte arrays (7-byte messages with counter, random bytes, and ASCII "KSML"):

??? info "Producer definition for Binary messages (click to expand)"

    ```yaml
    {%
      include "../../../ksml-integration-tests/src/test/resources/docs-examples/beginner-tutorial/different-data-formats/binary/binary-producer.yaml"
    %}
    ```

This processor demonstrates binary data manipulation (increments first byte) while maintaining binary format:

??? info "Processor definition for Binary messages (click to expand)"

    ```yaml
    {%
      include "../../../ksml-integration-tests/src/test/resources/docs-examples/beginner-tutorial/different-data-formats/binary/binary-processor.yaml"
    %}
    ```

## Converting Between Data Formats

Use the `convertValue` operation to transform data between formats within a single pipeline.

### Setup Requirements

This example converts Avro messages, which requires a schema registry. Use the same Docker Compose setup as described in the [Working with Avro Data](#setup-requirements-for-avro) section above.

This producer generates Avro messages for format conversion demonstrations:

??? info "Producer definition (click to expand)"

    ```yaml
    {% include "../../../ksml/src/test/resources/docs-examples/beginner-tutorial/different-data-formats/producer-converting.yaml" %}
    ```

This processor demonstrates multiple format conversions (Avro → JSON → String → JSON) using `convertValue`:

??? info "Processing definition for converting between multiple formats (click to expand)"

    ```yaml
    {% include "../../../ksml/src/test/resources/docs-examples/beginner-tutorial/different-data-formats/processor-converting.yaml" %}
    ```

The diagram below shows what the value looks like after each `convertValue` step:

<div class="diagram-w40" markdown>

```mermaid
--8<-- "snippets/mermaid-init.txt"
graph TB
    %% Steps
    In[("sensor_data_avro<br/>Avro")]
    V1@{ shape: doc, label: "Avro record<br/>name, type, value, unit, ..." }
    C1["<code>convertValue</code><br/>into: json"]
    V2@{ shape: doc, label: "JSON object<br/>Python dict" }
    C2["<code>convertValue</code><br/>into: string"]
    V3@{ shape: doc, label: "String<br/>#123;#quot;name#quot;: #quot;sensor0#quot;, ...#125;" }
    C3["<code>convertValue</code><br/>into: json"]
    V4@{ shape: doc, label: "JSON object<br/>Python dict again" }
    Out[("sensor_data_converted_formats<br/>JSON")]

    %% Data Flow
    In --> V1 --> C1 --> V2 --> C2 --> V3 --> C3 --> V4 --> Out

    %% Styling
    --8<-- "snippets/mermaid-classes.txt"

    class In,Out topic
    class C1,C2,C3 operation
    class V1,V2,V3 message
    class V4 result
```

</div>

Each step is followed by a `peek` that logs the value, so you can see every format in the KSML logs.

### Format Conversion and Multiple Formats

For comprehensive information on format conversion requirements, chaining conversions, and working with multiple formats in a single pipeline, see the [Data Types and Formats Reference - Type Conversion](../../reference/data-and-formats-reference.md#type-conversion) section.


## Conclusion

You've learned to work with KSML's data formats through practical examples: JSON, Avro, JsonSchema, CSV, XML and Binary. Key concepts covered include format specification, schema usage, conversion operations, and multi-format pipelines.

For complete syntax reference, type definitions, and advanced format features, refer to the [Data Types and Formats Reference](../../reference/data-and-formats-reference.md).

## Next Steps

- [Logging and Monitoring](logging-monitoring.md) for adding effective logging to pipelines
- [Intermediate Tutorials](../intermediate/index.md) for advanced KSML features
