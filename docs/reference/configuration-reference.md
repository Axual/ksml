# Configuration Reference

This document provides a comprehensive reference for configuring the KSML Runner application through the
`ksml-runner.yaml` configuration file.

## Configuration File Structure

The KSML Runner configuration consists of two main sections:

```yaml
ksml:
  # KSML-specific configuration
  configDirectory: .
  definitions:
    my_app: app-definition.yaml

kafka:
  # Kafka client configuration (standard Kafka properties)
  bootstrap.servers: "localhost:9092"
  application.id: "my-ksml-app"
```

### Unknown and duplicate keys are rejected

KSML checks the configuration file strictly:

* An unknown or misspelled key makes KSML stop at startup with an error. A typo such as
  `schemaRegsitry` is reported instead of quietly disabling the setting.
* A key that appears twice in the same block is an error as well, instead of the last one
  quietly winning.

The same duplicate-key rule applies to KSML definition files. A definition file that KSML cannot
parse stops startup as well, rather than being skipped. See
[Upgrading to 2.0.0](../migration-to-2.0.0.md) if you are coming from the 1.x line.

## Minimal Working Configurations

### Without Schema Registry

For applications that don't use schema-based formats (Avro, Protobuf, JSON Schema):

??? info "Minimal Configuration - No Schema Registry (click to expand)"

    ```yaml
    ksml:
      # Section where you specify which KSML definitions to load, parse and execute.
      definitions:
        # Format is <namespace>: <ksml_definition_filename>
        producer: producer.yaml
        processor: processor.yaml
      storageDirectory: /ksml/state  # Directory for state stores (inside /ksml which is writable because /ksml is the mounted working directory)
      createStorageDirectory: true    # Create the directory if it doesn't exist

    # This setup connects to the Kafka broker and schema registry started with the example docker-compose file
    # These examples are intended to run from a inside a container on the same network
    kafka:
      bootstrap.servers: broker:9093
      application.id: io.ksml.example.producer
      security.protocol: PLAINTEXT
      acks: all
    ```

### With Schema Registry

For applications using schema-based formats (Avro, Protobuf, JSON Schema):

??? info "Minimal Configuration - With Schema Registry (click to expand)"

    ```yaml
    ksml:
      definitions:
        producer: producer.yaml
        processor: processor.yaml
      schemaRegistries:
        my_schema_registry:
          config:
            schema.registry.url: http://schema-registry:8081/apis/ccompat/v7
      notations:
        avro:  
          type: confluent_avro         # For Avro there are two implementations: apicurio_avro and confluent_avro
          schemaRegistry: my_schema_registry
          ## Below this line, specify properties to be passed into Confluent's KafkaAvroSerializer and KafkaAvroDeserializer
          config:
            normalize.schemas: true
            auto.register.schemas: true

    kafka:
      bootstrap.servers: broker:9093
      application.id: io.ksml.example.producer
      security.protocol: PLAINTEXT
      acks: all
    ```

## KSML Configuration Section

The `ksml` section contains all configuration specific to the KSML Runner application:

### Directory Configuration

| Property                 | Type    | Default           | Description                                  |
|--------------------------|---------|-------------------|----------------------------------------------|
| `configDirectory`        | String  | Working directory | Directory containing KSML definition files   |
| `schemaDirectory`        | String  | Working directory | Directory containing schema files            |
| `storageDirectory`       | String  | Working directory | Directory for Kafka Streams state stores     |
| `createStorageDirectory` | Boolean | false             | Create storage directory if it doesn't exist |

```yaml
ksml:
  configDirectory: .
  schemaDirectory: ./schemas
  storageDirectory: /tmp/kafka-streams
  createStorageDirectory: true
```

`storageDirectory` is the Kafka Streams `state.dir`. Persistent state stores keep their RocksDB state there, so in a
container put it on a volume that is kept between restarts. Otherwise the stores are restored from their changelog
topics after every restart.

!!! note
    `schemaDirectory` is mainly intended for scenarios where your pipeline uses schemas but no schema
    server is present. In production using a schema server is preferred.

### Application Server Configuration

Enables a REST API for state store queries and health checks:

| Property  | Type    | Default | Description                      |
|-----------|---------|---------|----------------------------------|
| `enabled` | Boolean | false   | Enable/disable the REST server   |
| `host`    | String  | 0.0.0.0 | IP address to bind the server to |
| `port`    | Integer | 8080    | Port number for the REST API     |

```yaml
ksml:
  applicationServer:
    enabled: true
    host: 0.0.0.0
    port: 8080
```

### Prometheus Metrics Configuration

Enables Prometheus metrics endpoint:

| Property     | Type    | Default  | Description                                                                         |
|--------------|---------|----------|-------------------------------------------------------------------------------------|
| `enabled`    | Boolean | false    | Enable/disable Prometheus metrics                                                   |
| `host`       | String  | 0.0.0.0  | IP address to bind the metrics server to                                            |
| `port`       | Integer | 9999     | Port number for metrics endpoint                                                    |
| `configFile` | String  | internal | Path to a Prometheus JMX Exporter configuration file. If unset, a built-in default is used. |

```yaml
ksml:
  prometheus:
    enabled: true
    host: 0.0.0.0
    port: 9999
    configFile: /path/to/prometheus-exporter.yaml  # optional; built-in default used if omitted
```

### Error Handling Configuration

Configure how different types of errors are handled:

Each error type (`consume`, `process`, `produce`) supports these properties:

| Property     | Type    | Default        | Description                                                             |
|--------------|---------|----------------|-------------------------------------------------------------------------|
| `log`        | Boolean | true           | Whether to log errors                                                   |
| `logPayload` | Boolean | false          | Whether to include message payload in error logs                        |
| `loggerName` | String  | Auto-generated | Custom logger name for this error type                                  |
| `handler`    | String  | stopOnFail     | Error handling strategy (`continueOnFail`, `stopOnFail`, and for `produce` only, `retryOnFail`) |
| `deadLetterTopic` | String | `errors.dead.letter.queue.topic.name` | Topic that gets the records that fail. See [Dead letter topic](#dead-letter-topic) |

```yaml
ksml:
  errorHandling:
    consume:
      log: true
      logPayload: false
      loggerName: ConsumeError
      handler: stopOnFail
    process:
      log: true
      logPayload: false
      loggerName: ProcessError
      handler: continueOnFail
    produce:
      log: true
      logPayload: false
      loggerName: ProduceError
      handler: continueOnFail
```

#### Errors in functions and operations

The `process` handler decides what happens when a Python function or an operation in a pipeline fails, for example when a `mapper` divides by zero. This includes errors in a `punctuator`. It does not apply to producers (`producers:`).

| Handler          | A function or operation that fails                                                                                                    |
|------------------|---------------------------------------------------------------------------------------------------------------------------------------|
| `stopOnFail`     | KSML logs the error and stops.                                                                                                        |
| `continueOnFail` | KSML logs the error, skips the record and goes on with the next one. When the punctuator code itself fails, KSML skips the rest of that run. |

With `continueOnFail`, KSML still stops when the error comes from the schema registry or the network, or when KSML could not write a record and the `produce` handler chose to stop. The record itself may be fine in that case, so KSML does not skip it, and processes it again after a restart.

KSML does not undo what happened before the error. Records that earlier steps or the punctuator already sent on stay sent, and store updates stay.

The log line names the topic, partition, offset and the processor. It shows the key and the value only when `logPayload` is `true`. For an error in a punctuator there is no record, so the topic is `<null>`, and the key and the value are `<no record>`.

#### Records that KSML can not write

The `produce` handler also decides what happens to a record that KSML can not serialize, in a pipeline (`to`, `toTopicNameExtractor`) and in a producer (`producers:`). This happens, for example, when a value does not match the Avro schema of the topic.

| Handler          | A record that can not be serialized                                                                                                                                 |
|------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `stopOnFail`     | KSML logs the error and stops.                                                                                                                                      |
| `continueOnFail` | KSML logs the error, skips the record and goes on with the next one. In a producer, a skipped record counts for `count`.                                           |
| `retryOnFail`    | KSML logs the error and stops, like `stopOnFail`. A retry would give the same error. In a pipeline, `retryOnFail` still retries a record that the broker did not accept for a temporary reason. |

With `continueOnFail`, KSML still stops when the error comes from the schema registry or the network, for example when the registry can not be reached or refuses the login. The record itself is fine in that case, so KSML does not skip it, and writes it after a restart.

The log line names the topic and the reason. It shows the key and the value only when `logPayload` is `true`.

#### Dead letter topic

KSML can write the records that fail to a dead letter topic, as Kafka Streams does. Set `errors.dead.letter.queue.topic.name` in the `kafka` section for all error types, or `deadLetterTopic` per error type. The `deadLetterTopic` of an error type wins over the `kafka` setting, and an empty `deadLetterTopic` (`""`) writes no dead letter records for that type.

```yaml
ksml:
  errorHandling:
    consume:
      handler: continueOnFail
      deadLetterTopic: orders_consume_errors
    process:
      handler: continueOnFail

kafka:
  # Used by process and produce, because they set no deadLetterTopic
  errors.dead.letter.queue.topic.name: orders_errors
```

A dead letter record has the key and the value of the input record as KSML read them from the topic, as raw bytes, also for a process error or a serialization error. This is not true when Kafka refuses a record that KSML writes (for example, the record is too large, or a timeout): Kafka Streams has already freed the input record then, so the dead letter record can have no key and no value, or the key, the value and the `__streams.errors.*` headers of a later input record. Kafka Streams does the same. A dead letter record keeps the headers of the input record and gets these headers:

| Header                        | Content                                         |
|-------------------------------|-------------------------------------------------|
| `__streams.errors.exception`  | The class of the error                          |
| `__streams.errors.message`    | The message of the error                        |
| `__streams.errors.stacktrace` | The stack trace of the error                    |
| `__streams.errors.topic`      | The topic of the input record                   |
| `__streams.errors.partition`  | The partition of the input record               |
| `__streams.errors.offset`     | The offset of the input record                  |

KSML writes a dead letter record with `continueOnFail` and with `stopOnFail`. With `stopOnFail`, KSML writes it and then stops, as Kafka Streams does. With `retryOnFail`, KSML retries an error that can be retried (for example, a timeout) and writes no dead letter record for it. For any other error, KSML writes the dead letter record and then stops, as the default handler of Kafka Streams does. KSML writes no dead letter record in these cases:

* KSML stops because the error is not a problem of the record: the schema registry can not be reached, the error comes from the registry or the network, or KSML could not write a record and the `produce` handler chose to stop.
* The record comes from a producer (`producers:`), because it has no input record.
* The record that failed is a dead letter record itself.
* The record comes from the topic of a global table (`globalTables:`), because Kafka Streams can not write a dead letter record for it.

The dead letter topic must exist, and KSML must be allowed to write to it. If KSML has no rights on the topic, it stops. If the write fails for another reason, the `produce` handler decides. With `retryOnFail`, KSML tries the write again, as Kafka Streams does, so a missing topic makes KSML retry without end.

!!! warning "Duplicates after a restart"
    A dead letter record is written before KSML commits the offset of the input record. When KSML stops or crashes in between, it reads the input record again after a restart and writes another dead letter record for it. With `stopOnFail`, KSML stops at the same record after every restart, so every restart adds a dead letter record for that record until you fix the cause. Readers of the dead letter topic must handle duplicates.

!!! note "Exactly once"
    With `processing.guarantee: exactly_once_v2`, a dead letter record is part of the transaction. With `continueOnFail` it is committed with the other records. With `stopOnFail` the transaction is aborted when KSML stops, so a reader with `isolation.level: read_committed` does not see the dead letter record.

#### Schema registry errors of Protobuf notations

The Protobuf notations call the schema registry when they write a record, with the registry settings of the notation: authentication, TLS and mutual TLS, and the proxy. A read calls the registry once per schema id, for the [writer schema check](data-and-formats-reference.md#the-writer-schema-check), and reads the record with the local schema. Each call ends after 10 seconds. A Confluent Protobuf notation that sets `http.read.timeout.ms` or `http.connect.timeout.ms` above 10000 gets the larger value as the time limit. A registry error then gets one of two kinds:

* The registry can not be reached: no answer within the time limit, HTTP 401, 403 or 5xx, or a TLS error. KSML stops, with every handler, because the record itself is fine. The first line of the error names the registry, the subject or the schema id, and the cause. Only a read with `writerSchemaCheck: warn` goes on: KSML reads the record without the check and tries the check again after 5 minutes.
* A Protobuf record has a header that KSML can not read. This is a problem of the record, so the handler decides, and `continueOnFail` skips the record.

Avro and JSON Schema notations keep the behaviour described above.

### Stopping KSML

When an error stops processing, KSML closes Kafka Streams and exits with code 1, so Docker or Kubernetes can restart it. This happens with the `stopOnFail` handler, with `retryOnFail` for a record that can not be serialized, and with errors KSML cannot handle, for example when a producer can not send a record. Errors handled with `continueOnFail` do not stop KSML.

On SIGTERM (for example `docker stop` or a Kubernetes pod stop), KSML commits the offsets of processed records and closes Kafka Streams before it exits. This can take up to 25 seconds, so give the container enough time:

* Kubernetes: the default `terminationGracePeriodSeconds` of 30 seconds is enough.
* Docker: use `docker stop --time` or `stop_grace_period` in Docker Compose to wait longer than the default 10 seconds.

If KSML is killed before Kafka Streams is closed, the last records are processed again after a restart.

### Feature Enablement

Control which KSML features are enabled:

| Property          | Type    | Default | Description                               |
|-------------------|---------|---------|-------------------------------------------|
| `enableProducers` | Boolean | true    | Enable producer definitions in KSML files |
| `enablePipelines` | Boolean | true    | Enable pipeline definitions in KSML files |

```yaml
ksml:
  enableProducers: false  # Disable producers for pipeline-only applications
  enablePipelines: true
```

### Upgrading from KSML 1.x

On the first start, KSML stops when KSML 1.x left state of a store that no step uses any more, in the local `storageDirectory` or in a changelog topic. To find the changelog topics, it lists the topics of the cluster. On every start it also warns about the internal topics of the application that no step uses. See [Stores and internal topics without a name get new names](../migration-to-2.0.0.md#stores-and-internal-topics-without-a-name-get-new-names).

| Property                | Type    | Default | Description                                                                                                                                            |
|-------------------------|---------|---------|--------------------------------------------------------------------------------------------------------------------------------------------------------|
| `allowUnusedKsml1State` | Boolean | false   | Start without the KSML 1.x state of stores that no step uses any more. KSML then only warns about their changelog topics. That state is lost to the application. |

```yaml
ksml:
  allowUnusedKsml1State: true
```

### Python Context Configuration

Control Python execution security and permissions:

| Property                      | Type    | Default | Description                                       |
|-------------------------------|---------|---------|---------------------------------------------------|
| `allowHostFileAccess`         | Boolean | false   | Allow Python code to access host file system      |
| `allowHostSocketAccess`       | Boolean | false   | Allow Python code to open network sockets         |
| `allowNativeAccess`           | Boolean | false   | Allow Graal native access / JNI. Only one Python context can load C extension modules, see below. |
| `allowCreateProcess`          | Boolean | false   | Allow Python code to execute external processes   |
| `allowCreateThread`           | Boolean | false   | Allow Python code to create new Java threads      |
| `inheritEnvironmentVariables` | Boolean | false   | Inherit JVM process environment in Python context |
| `modulePath`                  | String  | empty   | Path to customer defined Python modules           |

```yaml
ksml:
  pythonContext:
    allowHostFileAccess: false
    allowHostSocketAccess: false
    allowNativeAccess: false
    allowCreateProcess: false
    allowCreateThread: false
    inheritEnvironmentVariables: false
    modulePath: /ksml
```

KSML runs Python 3.13 (GraalPy 25.6). With `allowNativeAccess: true`, Python code can load C extension modules, such as `ctypes`, `sqlite3` and `termios` (which `getpass`, `tty` and `pty` load). Only one Python context per KSML process can do this. KSML creates one context for the pipelines of a definition file and one for its producers, and both load all functions of the file. A second context that imports such a module gets a `SystemError`. In `globalCode`, this stops KSML at startup. Which context is first does not follow the order in the runner config.

### Schema Registry Configuration

Configure connections to schema registries:

#### Basic Configuration

```yaml
ksml:
  schemaRegistries:
    # Confluent Schema Registry
    confluent:
      config:
        schema.registry.url: "http://schema-registry:8081"

    # Apicurio Schema Registry
    apicurio:
      config:
        apicurio.registry.url: "http://apicurio:8080/apis/registry/v3"
```

#### SSL-Enabled Schema Registry

```yaml
ksml:
  schemaRegistries:
    confluent_secure:
      config:
        schema.registry.url: "https://schema-registry:8081"
        schema.registry.ssl.protocol: TLSv1.3
        schema.registry.ssl.keystore.location: /path/to/keystore.jks
        schema.registry.ssl.keystore.type: JKS
        schema.registry.ssl.keystore.password: "${env:KEYSTORE_PASSWORD}"
        schema.registry.ssl.truststore.location: /path/to/truststore.jks
        schema.registry.ssl.truststore.type: JKS
        schema.registry.ssl.truststore.password: "${env:TRUSTSTORE_PASSWORD}"

    apicurio_secure:
      config:
        apicurio.registry.url: "https://apicurio:8080/apis/registry/v3"
        apicurio.registry.tls.keystore.location: /path/to/keystore.jks
        apicurio.registry.tls.keystore.type: JKS
        apicurio.registry.tls.keystore.password: password
        apicurio.registry.tls.truststore.location: /path/to/truststore.jks
        apicurio.registry.tls.truststore.type: JKS
        apicurio.registry.tls.truststore.password: password
```

The `${env:...}` values need the config provider in the `kafka` section, see
[Environment Variables in the Kafka Configuration](#environment-variables-in-the-kafka-configuration). They work in
Confluent registry settings, because KSML passes the `kafka` section to the Confluent serializer. Apicurio settings
do not support them.

### Notation Configuration

Configure data format serializers and deserializers. Each notation entry defines:

| Property         | Type   | Required | Description                              |
|------------------|--------|----------|------------------------------------------|
| `type`           | String | Yes      | Serializer implementation type           |
| `schemaRegistry` | String | No       | Schema registry to use (if applicable)   |
| `config`         | Object | No       | Additional properties for the serializer |
| `wireFormat`     | String | No       | Only for `apicurio_protobuf`: the format of the records, `apicurio` (default) or `confluent`. With `confluent` the records have the message indexes of the Confluent format after the content id, instead of the message name |
| `extraFields`    | String | No       | Only for Protobuf: what to do with a field that the message does not have, `fail` (default) or `drop`. See [Fields that the message does not have](data-and-formats-reference.md#fields-that-the-message-does-not-have) |
| `writerSchemaCheck` | String | No    | Only for Protobuf: what to do when a record was written with a schema that KSML can not read exactly with the schema of the stream, `fail` (default) or `warn`. See [The writer schema check](data-and-formats-reference.md#the-writer-schema-check) |

An unknown value of `wireFormat`, `extraFields` or `writerSchemaCheck` stops KSML at startup. Use `wireFormat: confluent` when Confluent clients read or write the topic through the Confluent API of Apicurio (`/apis/ccompat/v7`), or to write a nested message. Apicurio's own Java deserializer can not read this format. Run Apicurio without legacy-id mode (`apicurio.ccompat.legacy-id-mode.enabled=false`, the default): in that mode the Confluent API uses global ids, and KSML uses content ids.

```yaml
ksml:
  notations:
    # Avro with Confluent implementation, registered as notation "avro" for use in KSML definitions
    avro:
      type: confluent_avro
      schemaRegistry: confluent
      config:
        normalize.schemas: true
        auto.register.schemas: false

    # Avro with Apicurio implementation, registered as notation "apicurio_avro" for use in KSML definitions
    apicurio_avro:
      type: apicurio_avro
      schemaRegistry: apicurio
      config:
        apicurio.registry.auto-register: true

    # JSON Schema with Apicurio implementation, registered as notation "jsonschema" for use in KSML definitions
    jsonschema:
      type: apicurio_jsonschema
      schemaRegistry: apicurio
      config:
        apicurio.registry.auto-register: true

    # Protobuf with Apicurio implementation, registered as notation "protobuf" for use in KSML definitions
    protobuf:
      type: apicurio_protobuf
      schemaRegistry: apicurio
      config:
        apicurio.registry.auto-register: false
```

!!! note
    As of release 1.3.0 Apicurio AVRO has the default for `apicurio.registry.find-latest` changed to `true` (was: `false`).
    The previous behavior is obtained by overriding the new default as follows:
    ```yaml
        notations:
          avro:
            type: apicurio_avro
            config:
              apicurio.registry.find-latest: false   # restore the old content-based lookup
    ```
    The default was changed due to issue [#290](https://github.com/Axual/ksml/issues/290).

Available serializer types:

| Internal notation name | Exposed as | Schema Registry | Description                   |
|------------------------|------------|-----------------|-------------------------------|
| `apicurio_avro`        | avro       | Apicurio        | Avro with Apicurio SR         |
| `confluent_avro`       | avro       | Confluent       | Avro with Confluent SR        |
| `apicurio_jsonschema`  | jsonschema | Apicurio        | JSON Schema with Apicurio SR  |
| `apicurio_protobuf`    | protobuf   | Apicurio        | Protobuf with Apicurio SR     |

Built-in serializers (no configuration needed):

- `binary`: Raw binary data. This is the default notation used when a type does not specify one.
- `json`: Schemaless JSON
- `csv`: Comma-separated values
- `xml`: XML format

#### Protobuf topics that KSML does not own

When a Protobuf notation may not register schemas, another app owns the subjects of the topics that KSML writes. KSML then writes the schema id of a version that the owner registered:

* `apicurio_protobuf` with `apicurio.registry.auto-register: false` (the default), without `apicurio.registry.find-latest: true` and without `apicurio.registry.artifact.version`.
* `confluent_protobuf`, with `auto.register.schemas: false`, without `use.latest.version`, `use.schema.id`, `use.schema.guid` and `use.latest.with.metadata`.

At startup, KSML reads the versions of the subject of each output topic. For a topic that a topic name extractor gives, it does this at the first record of that topic. KSML takes the newest version that has the same shape as the message of its local `.proto` file, and writes the id of that version in every record. The same shape means the same field numbers, field types, labels, `optional` fields, `oneof` members, enum numbers, map types, names and syntax. Comments, layout, the order of nested types and most options do not count. KSML skips versions that it can not read: versions that it can not parse, versions that are disabled, and versions that the registry does not have, for example when a schema that the version imports was deleted. When the registry can not be reached, KSML stops.

So the owner can add a new version, for example with one more field, while KSML runs or before a restart. KSML keeps writing the id of the version that has its shape, and readers that decode with the schema of the id read the records right.

When no version has the shape of the local message, KSML stops at startup. The error names the topic, the subject and the first difference, for example:

```text
Notation protobuf can not write the value of a record to topic sensors: no version of subject 'sensors-value' has the shape of message sensor.Sensor. The newest difference: in version 2, field 2 (value) of message sensor.Sensor has type double in the local schema and string in the registered schema. Register the local schema as a new version, or change the local schema to match a registered version
```

Register the local schema as a new version, or change the local `.proto` file to match a registered version.

For a topic that a topic name extractor gives, the match runs at the first record, so a record without a matching version follows `errorHandling.produce`. KSML then asks the registry again after 30 seconds, so a version that the owner registers later is used without a restart.

With the Confluent Protobuf module, KSML first asks the registry for the normalized form of its schema. Register your schemas with `normalize.schemas: true` too, as Confluent advises. When the registry does not know the normalized form, KSML compares the shapes as above.

With the Confluent Protobuf module, KSML uses the same subject as the Confluent serializer: the subject of the subject name strategy, in the context that `context.name.strategy` gives. A context in `schema.registry.url` (for example `http://registry:8081/contexts/.sensors`) works too. When the local `.proto` file imports other files, the owner registers the imported files as references, under any subject and with any comments or layout. KSML writes with the references of the matching version, so it does not look up the imported files in the registry.

KSML does not advise `apicurio.registry.find-latest: true` or `use.latest.version: true` for Protobuf. With these settings, the serializer writes the id of the newest version, also when it has another shape than the data. Readers that decode with the schema of the id can then read wrong values, without an error.

### KSML Definition Loading

Specify which KSML definition files to load and execute:

```yaml
ksml:
  definitions:
    # Format: <namespace>: <filename>
    my_producer: producer-definition.yaml
    my_processor: processor-definition.yaml
    order_pipeline: order-processing.yaml
```

## Kafka Configuration Section

The `kafka` section contains standard Kafka client configuration properties. All Kafka Streams and Kafka client
properties are supported, except `state.dir`: KSML sets it from `storageDirectory` in the `ksml` section (see
[Directory Configuration](#directory-configuration)), and logs a warning when the `kafka` section sets another value.

KSML also replaces the exception handler classes (`deserialization.exception.handler`, `processing.exception.handler`
and `production.exception.handler`) with its own, which follow [Error Handling Configuration](#error-handling-configuration),
and logs a warning when the `kafka` section sets another class. `errors.dead.letter.queue.topic.name` works as in Kafka
Streams, see [Dead letter topic](#dead-letter-topic).

### Essential Properties

| Property            | Type   | Required | Description                                 |
|---------------------|--------|----------|---------------------------------------------|
| `bootstrap.servers` | String | Yes      | Comma-separated list of Kafka brokers       |
| `application.id`    | String | Yes      | Unique identifier for the Kafka Streams app |

!!! note "Application ID"
    Matches the standard Kafka property name `application.id`. 

### Common Properties

| Property            | Type   | Default   | Description                                  |
|---------------------|--------|-----------|----------------------------------------------|
| `group.instance.id` | String | -         | Static member ID for faster rebalancing      |
| `security.protocol` | String | PLAINTEXT | Security protocol (PLAINTEXT, SSL, SASL_*)   |
| `auto.offset.reset` | String | latest    | Offset reset policy (earliest, latest, none) |
| `acks`              | String | 1         | Producer acknowledgment mode                 |
| `dsl.store.format`  | String | DEFAULT   | `HEADERS` builds the declared stores that support it as headers-aware stores (persistent; for key-value and window stores also timestamped and not versioned). See [Store Format](state-store-reference.md#store-format) |

```yaml
kafka:
  # Essential configuration
  bootstrap.servers: "kafka1:9092,kafka2:9092,kafka3:9092"
  application.id: "my-ksml-application"
  group.instance.id: "instance-1"

  # Security configuration
  security.protocol: PLAINTEXT
  auto.offset.reset: earliest
  acks: all

  # Performance tuning
  batch.size: 16384
  linger.ms: 5
  buffer.memory: 33554432
```

### SSL Configuration

For secure connections to Kafka:

```yaml
kafka:
  security.protocol: SSL
  ssl.protocol: TLSv1.3
  ssl.enabled.protocols: TLSv1.3,TLSv1.2
  ssl.endpoint.identification.algorithm: ""
  ssl.keystore.type: JKS
  ssl.keystore.location: /path/to/ksml.keystore.jks
  ssl.keystore.password: "${env:KEYSTORE_PASSWORD}"
  ssl.key.password: "${env:KEY_PASSWORD}"
  ssl.truststore.type: JKS
  ssl.truststore.location: /path/to/ksml.truststore.jks
  ssl.truststore.password: "${env:TRUSTSTORE_PASSWORD}"
```

The `${env:...}` values need the config provider, see
[Environment Variables in the Kafka Configuration](#environment-variables-in-the-kafka-configuration).

### SASL Configuration

For SASL authentication:

```yaml
kafka:
  security.protocol: SASL_SSL
  sasl.mechanism: PLAIN
  sasl.jaas.config: "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"${env:KAFKA_USERNAME}\" password=\"${env:KAFKA_PASSWORD}\";"
```

The `${env:...}` values need the config provider, see
[Environment Variables in the Kafka Configuration](#environment-variables-in-the-kafka-configuration).

### Axual Platform Configuration

For Axual platform with naming patterns:

```yaml
kafka:
  # Axual naming patterns
  axual.topic.pattern: "{tenant}-{instance}-{environment}-{topic}"
  axual.group.id.pattern: "{tenant}-{instance}-{environment}-{group.id}"
  axual.transactional.id.pattern: "{tenant}-{instance}-{environment}-{transactional.id}"

  # Pattern variables
  tenant: "mytenant"
  instance: "myinstance"
  environment: "dev"
```

The topic pattern also applies to the internal topics of Kafka Streams, such as changelog and repartition topics:
`<tenant>-<instance>-<environment>-<application.id>-<store name>-changelog`. The prefix counts towards the limit of
249 characters for a topic name. KSML checks every internal topic name with the prefix at startup, and stops with an
error that names the pipeline, the step and the topic when one is too long. A shorter `name:` on the step, or a
shorter store name, fixes it. See [Name Length](state-store-reference.md#name-length).

## Environment Variables in the Kafka Configuration

KSML does not replace `${NAME}` in the runner configuration. In the `kafka` section, use a Kafka config provider:

```yaml
kafka:
  config.providers: env
  config.providers.env.class: org.apache.kafka.common.config.provider.EnvVarConfigProvider
  bootstrap.servers: "${env:KAFKA_BROKERS}"
```

`${env:NAME}` works in every value of the `kafka` section, also in `application.id` and the Axual pattern keys
(`tenant`, `instance`, `environment` and the `axual.*.pattern` keys), and inside a longer value, such as
`sasl.jaas.config`.

There is no default value: `${env:NAME:-default}` stops KSML with `Path is not supported for EnvVarConfigProvider`.
If the variable is not set, the value stays the text `${env:NAME}`. For `bootstrap.servers`, KSML then stops with
`Invalid url in bootstrap.servers: ${env:KAFKA_BROKERS}`.

The Helm chart already sets the two `config.providers` lines. Do not add them to `ksmlRunnerConfig.kafka`: KSML then
stops with `Duplicate Object property "config.providers"`.

## Complete Configuration Example

```yaml
ksml:
  configDirectory: /app/definitions
  schemaDirectory: /app/schemas
  storageDirectory: /app/state-stores
  createStorageDirectory: true

  applicationServer:
    enabled: true
    host: 0.0.0.0
    port: 8080

  prometheus:
    enabled: true
    host: 0.0.0.0
    port: 9999

  errorHandling:
    consume:
      log: true
      logPayload: false
      loggerName: ConsumeError
      handler: stopOnFail
    process:
      log: true
      logPayload: true
      loggerName: ProcessError
      handler: continueOnFail
    produce:
      log: true
      logPayload: true
      loggerName: ProduceError
      handler: retryOnFail

  enableProducers: true
  enablePipelines: true

  pythonContext:
    allowHostFileAccess: false
    allowHostSocketAccess: false
    allowNativeAccess: false
    allowCreateProcess: false
    allowCreateThread: false
    inheritEnvironmentVariables: false

  schemaRegistries:
    confluent:
      config:
        schema.registry.url: "${env:SCHEMA_REGISTRY_URL}"

  notations:
    avro:
      type: confluent_avro
      schemaRegistry: confluent
      config:
        normalize.schemas: true
        auto.register.schemas: false

  definitions:
    order_processor: order-processing.yaml
    user_events: user-event-pipeline.yaml

kafka:
  config.providers: env
  config.providers.env.class: org.apache.kafka.common.config.provider.EnvVarConfigProvider
  bootstrap.servers: "${env:KAFKA_BROKERS}"
  application.id: "my-ksml-app"
  group.instance.id: "${env:INSTANCE_ID}"
  security.protocol: PLAINTEXT
  auto.offset.reset: earliest
  acks: all
```

## Best Practices

### Configuration Management

- Use environment variables for environment-specific values (URLs, passwords), see
  [Environment Variables in the Kafka Configuration](#environment-variables-in-the-kafka-configuration)
- Keep sensitive information out of configuration files
- Use different configuration files for different environments (dev, staging, prod)
- Version control your configuration files (excluding secrets)

### Security

- Use environment variables for sensitive information like passwords and API keys
- Enable SSL/TLS for production environments
- Use proper authentication mechanisms (SASL_PLAIN, SASL_SSL, SCRAM, etc.)
- Store certificates and keystores securely
- Regularly rotate passwords and certificates

### Performance

- Set appropriate batch sizes and linger times for producers
- Configure adequate buffer memory for high-throughput scenarios
- Use static member IDs (`group.instance.id`) for faster rebalancing
- Monitor storage directory disk usage for stateful applications
- Choose appropriate serialization formats (Avro for efficiency, JSON for debugging)

### Operational

- Set unique `application.id` for each KSML application
- Enable application server for health checks and state store queries
- Enable Prometheus metrics for monitoring and alerting
- Configure appropriate error handling strategies for your use case
- Use descriptive application IDs and instance IDs
- Regularly backup state store directories for stateful applications
- Plan for disaster recovery and state store restoration

### Development

- Start with minimal configuration and add complexity as needed
- Use `logPayload: true` during development for debugging (disable in production)
- Test with different error scenarios to validate error handling configuration
- Use schema registries to enforce data contracts between services
- Use `continueOnFail` for non-critical processing errors during testing
