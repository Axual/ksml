# Release Notes

## Releases

* [Release Notes](#release-notes)
    * [Releases](#releases)
        * [1.4.2 (unreleased)](#142-unreleased)
        * [1.4.1 (2026-12-18)](#141-2026-12-18)
        * [1.4.0 (2026-12-14)](#140-2026-12-14)
        * [1.3.2 (2026-09-21)](#132-2026-09-21)
        * [1.3.1 (2026-09-11)](#131-2026-09-11)
        * [1.3.0 (2026-06-23)](#130-2026-06-23)
        * [1.2.1 (2026-05-08)](#121-2026-05-08)
        * [1.2.0 (2026-03-25)](#120-2026-03-25)
        * [1.1.0 (2025-09-18)](#110-2025-09-18)
        * [1.0.8 (2025-06-20)](#108-2025-06-20)
        * [1.0.7 (2025-06-09)](#107-2025-06-09)
        * [1.0.6 (2025-03-24)](#106-2025-03-24)
        * [1.0.5 (2025-01-14)](#105-2025-01-14)
        * [1.0.4 (2024-11-22)](#104-2024-11-22)
        * [1.0.3 (2024-10-18)](#103-2024-10-18)
        * [1.0.2 (2024-09-20)](#102-2024-09-20)
        * [1.0.1 (2024-07-17)](#101-2024-07-17)
        * [1.0.0 (2024-06-28)](#100-2024-06-28)
        * [0.8.0 (2024-03-08)](#080-2024-03-08)
        * [0.9.1 (2024-06-21)](#091-2024-06-21)
        * [0.9.0 (2024-06-05)](#090-2024-06-05)
        * [0.2.2 (2024-01-30)](#022-2024-01-30)
        * [0.2.1 (2023-12-20)](#021-2023-12-20)
        * [0.2.0 (2023-12-07)](#020-2023-12-07)
        * [0.1.0 (2023-03-15)](#010-2023-03-15)
        * [0.0.4 (2022-12-02)](#004-2022-12-02)
        * [0.0.3 (2021-07-30)](#003-2021-07-30)
        * [0.0.2 (2021-06-28)](#002-2021-06-28)
        * [0.0.1 (2021-04-30)](#001-2021-04-30)

## 1.4.2 (unreleased)

## 1.4.1 (2026-12-18)

* Fixed `repartition` without `numberOfPartitions` and `partitioner`. It did not pass the serdes of the stream, so Kafka Streams failed at startup with "Please specify a key serde" unless the runner set default serdes. The repartition topic keeps its generated name, so state is kept on upgrade.
* Fixed `toTable` without a `store` after a key change, for example after `selectKey`. It did not pass the serdes of the stream, so Kafka Streams failed at startup with "Please specify a key serde" unless the runner set default serdes. The names of the state store and the repartition topic stay the same, so state is kept on upgrade.
* Fixed: with a Kafka config provider, KSML read `application.id` and the Axual pattern keys before the provider replaced `${env:NAME}`, so topic names and schema subjects got the raw text, and the `ksml_app` metric was missing. KSML now replaces the config provider values first. The configuration reference now shows `${env:NAME}`: KSML does not replace a plain `${NAME}`. See [Environment Variables in the Kafka Configuration](reference/configuration-reference.md#environment-variables-in-the-kafka-configuration).
* Fixed: before KSML writes a record to an output topic with `to` or `toTopicNameExtractor`, or the records of a stream to a repartition topic or a state store, it now removes the schema id headers that Kafka Streams copied from the input record: `__key_schema_id`, `__value_schema_id` and all `apicurio.key.*`, `apicurio.value.*` and `apicurio.protobuf.type*` headers, plus the header names that a notation renames with `apicurio.registry.headers.*.name`. Before, a reader that looks at these headers first could read the record with the schema of the input record, and fail or read wrong data. Other headers, such as `traceparent`, stay, and so do the headers of a key or value that is written as `bytes`. See [Schema id headers of the input are not written](reference/data-and-formats-reference.md#schema-id-headers-of-the-input-are-not-written).
* Fixed the labels of the `ksml_app` Prometheus metric in the built-in Prometheus configuration. The `name`, `version` and `build_time` labels had extra quotes in their values, and `build_time` also ended with `><`. The values are now clean. The label names stay the same. The Helm chart had the same problem in its own copy of the rules (`prometheus.config`). The chart now uses the same rules as the built-in configuration.
* Fixed: a `cogroup` with `windowBySession` and then `aggregate` with a `merger` stopped KSML at startup with "Merger is expected to take at least 3 parameters". KSML now passes the key and value types to the merger check, as it already did for `aggregate` on a session-windowed grouped stream.
* Fixed: a table `join` or `leftJoin` with a `foreignKeyExtractor` stopped KSML at startup, because the key type check compared the wrong types. The `otherPartitioner` of such a join is now used also without a `partitioner`, and a `partitioner` alone no longer stops KSML. A stream join with a `foreignKeyExtractor` now logs a warning, because it does not use the extractor.
* Fixed: a Python float in a list or tuple without a number type, such as `77.94`, stopped the app. It is now read as a double. A value with type `float`, such as `3.14`, no longer gives an error.
* Fixed: `convertValue` with `into: json` failed on a tuple, and a tuple returned by a Python function could not be passed to a later Python function. A tuple now becomes a list when a list is expected, and reaches Python as a tuple.
* Fixed: when a call to the Apicurio registry fails, the log and the fatal report now show the HTTP status, the title and the detail of the answer, instead of only a class name or `null`.
* Fixed the docs: a Protobuf type always needs a schema name in KSML 1.4, the only Protobuf notation is `apicurio_protobuf`, and the `selectKey` example now has a `resultType`.
* Updated the `ubi9/ubi-minimal` base image to 1797316105.
* Updated dependencies to their latest patch versions: Kafka 4.3.2, Confluent 8.3.3, Apicurio Registry 3.3.6, Avro 1.12.2, Jersey 4.0.3, Dropwizard Metrics 4.2.40, XmlSchema 2.3.3 and org.json 20261213.

## 1.4.0 (2026-12-14)

This release moves the Apicurio notations to Apicurio Registry 3. Some changes below are breaking, so please read the [Upgrading to 1.4.0](migration-to-1.4.0.md) guide before you upgrade.

* Upgraded to the Apicurio Registry 3 client (3.3.5). Breaking change: KSML now needs an Apicurio 3.x registry. Point Apicurio registry URLs at the v3 endpoint (`/apis/registry/v3`).
* Breaking change: the Apicurio basic-auth keys were renamed. Use `apicurio.registry.auth.username` and `apicurio.registry.auth.password` instead of `apicurio.auth.username` and `apicurio.auth.password`. KSML stops at startup with a clear error if the old keys are still present.
* Breaking change: `apicurio.registry.auto-register.if-exists` no longer accepts `RETURN`. Use one of `FAIL`, `CREATE_VERSION` or `FIND_OR_CREATE_VERSION`.
* Breaking change: the Apicurio TLS keys moved from `apicurio.registry.request.ssl.*` to `apicurio.registry.tls.*`. KSML stops at startup if it finds an old key.
* The Apicurio notations keep the same on-wire format as 1.3.x: a 4-byte content id in the payload and no Kafka headers. No topic reprocessing is needed.
* Breaking change: `apicurio.registry.as-confluent` and `Legacy4ByteIdHandler` no longer exist in Apicurio 3. KSML stops at startup if it finds them.
* By default, KSML now registers the named types inside an Avro schema (records and enums) as separate artifacts. KSML 1.3.x apps that read such a topic without a schema name stop with "Undefined schema". Set `apicurio.registry.dereference-schema: true` on the writers, or upgrade the readers first.
* Fixed: `apicurio_avro` without a schema name can now read a schema that refers to other artifacts.
* Upgraded Protobuf to 4.x and Wire to 6.x, which the Apicurio 3 Protobuf serde needs.
* Breaking change: upgraded GraalVM from 25.0.2 to 25.6.5.1 (OpenJDK 25.0.5) for security fixes. Python code now runs on Python 3.13 instead of 3.12, and some old Python modules are gone. See [Upgrading to 1.4.0](migration-to-1.4.0.md).
* Breaking change: with `allowNativeAccess: true`, only one Python context in a KSML process can load C extension modules such as `ctypes`. See [Upgrading to 1.4.0](migration-to-1.4.0.md).
* Fixed: when Kafka Streams fails, for example after an error in a Python function, KSML now exits with code 1. Before, it kept running without processing, so Docker or Kubernetes did not restart it.
* Fixed: on SIGTERM, KSML now commits and closes Kafka Streams before it exits, so records are not processed twice after a restart. See [Stopping KSML](reference/configuration-reference.md#stopping-ksml).
* Upgraded Jackson from 2.22.0 to 2.22.4 for security fixes in `jackson-core` and `jackson-databind`.
* Fixed: a record that KSML can not serialize, in a pipeline or in a producer, now follows `errorHandling.produce`. Before, KSML always stopped on it, also with `continueOnFail`. With `retryOnFail`, KSML stops on such a record, because a retry gives the same error. KSML also stops when the schema registry can not be reached, so it does not skip good records. See [Records that KSML can not write](reference/configuration-reference.md#records-that-ksml-can-not-write).
* Fixed: an error in a Python function or an operation in a pipeline now follows `errorHandling.process`. Before, KSML always stopped on it, also with `continueOnFail`, and the `ProcessError` logger logged nothing. With `continueOnFail`, KSML still stops when the schema registry or the network fails, or when the `produce` handler chose to stop. See [Errors in functions and operations](reference/configuration-reference.md#errors-in-functions-and-operations).
* Fixed `aggregate` after `groupBy` on a table when the aggregate type differs from the value type, for example a `long` sum of `json` values. The `subtractor` failed on its first call, because KSML expected its `value` parameter to have the aggregate type. See [Aggregating a table](tutorials/intermediate/aggregations.md#aggregating-a-table).
* Fixed `reduce` after `groupBy` on a table: KSML did not read its `adder` and `subtractor`, so it failed.
* The Helm chart has a new `env` value to add environment variables to the KSML container, in both the StatefulSet and the Job.
* The Docker image no longer has the build tools `gcc`, `gcc-c++`, `make`, `patch` and `openssl-devel`. KSML does not need them, and the image is about 290 MB smaller.
* Upgraded libraries with known security issues: Guava 33.8.0, Apache HttpClient 5.6.6, Jackson 3.2.4 (used by the Apicurio client), OpenTelemetry 1.68.0, org.json 20260814, lz4-java 1.11.4 and snappy-java 1.1.10.12.
* The Docker images in the docs Docker Compose setups now use KSML 1.4.0.

## 1.3.2 (2026-09-21)

* Fixed KSML dropping the Avro `logicalType` attribute (for example `timestamp-millis`) when producing a message, which could cause schema registry lookups to fail with `error code: 40403` when `auto.register.schemas` is `false` and the correct schema is already registered. ([#714](https://github.com/Axual/ksml/pull/714))

## 1.3.1 (2026-09-11)

* Fixed `copy.deepcopy()` failing with `TypeError: cannot pickle 'ForeignDict' object` on values read from a state store or passed into a Python function. Python now always receives a real `dict` or `list`. Broken since 1.2.1. ([#707](https://github.com/Axual/ksml/pull/707))

## 1.3.0 (2026-06-23)

* Apicurio Avro notation changed the default for `apicurio.registry.find-latest` from `false` to `true`, to fix [issue #290](https://github.com/Axual/ksml/issues/290). This setting can be overridden in the config to get the old behavior.
* Removed SOAP notation support                                                                                                                   
* Added KSML pipeline testing framework                                                                                                           
* Added schema evolution compatibility tests for Avro, JSON Schema, and Protobuf
* Fixed Apicurio authentication                                                                                                                   
* Fixed nested schema handling in Apicurio serdes                                                                                                 
* Fixed schema resolving flags in UserTypeParser                                                                                                  
* Fixed field defaults in JSON Schema serialization and Avro union ordering for optional fields                                                 
* Fixed silent integer overflow in Avro schema evolution
* Fixed crash on Avro schemas with composite default values                                                                                       
* Added path traversal safeguard in pipeline definitions
* Bumped Confluent serdes to 8.3.0                                                                                                                
* Improved code quality and fixed JVM warnings                                                                                                  
* Updated to latest RedHat UBI base image and other dependencies

## 1.2.1 (2026-05-08)

* Infer schema from registry and updated serde structure to prepare for more flexible schema loading
* Add configurable runtimeClassName support for pods in Helm chart
* Upgraded to Kafka Clients 4.2.0
* Adopted Testcontainers 2.x
* Fixed Avro record-typed default round-trip regression
* Fixed Dependabot ignore rules and cleaned up hardcoded versions in POMs
* Updated to latest RedHat UBI base image and other dependencies

## 1.2.0 (2026-03-25)

* Strict security implemented to prevent exploits from Python code using Java objects
* Allow your own Python files to be imported, eg. libraries with custom functions
* JSON Schema for ksml-runner.yaml
* Updated to latest RedHat UBI base image and other dependencies
* Redesigned interfaces for Kafka Streams state stores called from Python functions
* Deprecation of @type and @schema fields in Python dicts

## 1.1.0 (2025-09-18)

### BREAKING CHANGES

#### State Store Configuration ([#136](https://github.com/Axual/ksml/pull/136))
The `store` property in aggregate operations is now **required**.

**Migration Required:**
```yaml
# Before (1.0.8)
- type: aggregate
  initializer:
    expression: 0
    resultType: long
  aggregator:
    expression: aggregatedValue+1
    resultType: long

# After (1.1.0) - store is now required
- type: aggregate
  store:                    # REQUIRED
    type: window
    windowSize: 10m
    retention: 1h
  initializer:
    expression: 0
    resultType: long
  aggregator:
    expression: aggregatedValue+1
    resultType: long
```
See example: [09-example-aggregate.yaml](https://github.com/Axual/ksml/blob/main/examples/09-example-aggregate.yaml)

### KEY NEW FEATURES

#### JsonSchema Support
Full JsonSchema support added for better data validation and schema management. Follows JSON Schema specification where missing `additionalProperties` defaults to `true` (allowing additional fields).

**Tutorial:** [Working with JsonSchema Data](tutorials/beginner/data-formats.md#working-with-jsonschema-data)

#### Notation and Schema Registry Configuration
New configuration system for data serialization and schema registries. Configure different implementations for each notation type (Avro, Protobuf, JsonSchema) and schema registry connections.

**Tutorial:** [Working with JsonSchema Data](tutorials/beginner/data-formats.md#working-with-jsonschema-data)

**Example:** [ksml-runner.yaml](https://github.com/Axual/ksml/blob/main/examples/ksml-runner.yaml)
```yaml
ksml:
  schemaRegistries:
    confluent:
      config:
        schema.registry.url: http://confluent-schema-registry:8081
    apicurio:
      config:
        apicurio.registry.url: http://apicurio-registry:8080

  notations:
    avro:
      type: confluent_avro
      schemaRegistry: confluent
    jsonschema:
      type: apicurio_json
      schemaRegistry: apicurio
    protobuf:
      type: apicurio_protobuf
      schemaRegistry: apicurio
```

#### Protobuf Support (BETA)
Added experimental Protocol Buffers support with both Confluent and Apicurio registry compatibility.

**Example:** [00-example-generate-sensordata-protobuf.yaml](https://github.com/Axual/ksml/blob/main/examples/00-example-generate-sensordata-protobuf.yaml)
```yaml
producers:
  sensordata_protobuf_producer:
    generator: generate_sensordata_message
    interval: 3s
    to:
      topic: ksml_sensordata_protobuf
      keyType: string
      valueType: protobuf:sensor_data  # New protobuf type
```

#### Enhanced Type System
- **List and Tuple Types** ([#285](https://github.com/Axual/ksml/pull/285))
- **Map Type** ([#269](https://github.com/Axual/ksml/pull/269))
- Multiple message generation support for producers

#### Kubernetes & Monitoring
- **Helm Charts** for production deployments ([#85](https://github.com/Axual/ksml/pull/85))
- **Kafka Streams Metrics Reporter** with KSML tag enrichment
- **Health Probes**: Separate liveness, readiness, and startup probes
- **NetworkPolicy** and **PrometheusRules** support

### IMPROVEMENTS

#### Syntax Enhancements ([#133](https://github.com/Axual/ksml/pull/133))
Enhanced "to" operation with clearer definitions. Both syntaxes continue to work:
```yaml
# Simple syntax (still supported)
to: my-topic
```
```
# Detailed syntax (recommended for clarity)
to:
  topic: my-topic
  keyType: string
  valueType: json
```

### BUG FIXES

* Fixed AVRO CharSequence crash with nested objects ([#163](https://github.com/Axual/ksml/pull/163))
* Resolved excessive CPU usage issue ([#157](https://github.com/Axual/ksml/pull/157))
* Fixed multiple join operation issues ([#136](https://github.com/Axual/ksml/pull/136), [#143](https://github.com/Axual/ksml/pull/143), [#225](https://github.com/Axual/ksml/pull/225))
* Storage and state management improvements
* Apicurio Registry 2.x compatibility

### DOCUMENTATION & EXAMPLES

#### Improved Documentation with Docker Compose Examples
Updated KSML documentation with:

- **Working examples** that run in Docker Compose
- **Step-by-step tutorials** from beginner to advanced
- **Real-world use cases** with complete implementations
- **Interactive testing** - all examples can be run locally

**Key Resources:**

- **[Getting Started](getting-started/quick-start.md)** - Quick start guide with Docker Compose
- **[Tutorials](tutorials/index.md)** - From basics to advanced patterns
- **[Examples](https://github.com/Axual/ksml/tree/main/examples)** - 20+ working examples
- **[Reference](reference/index.md)** - Complete KSML language reference

### INFRASTRUCTURE UPDATES

* Upgraded to **Kafka 4.0.0** ([#151](https://github.com/Axual/ksml/pull/151))
* Java 23 Security Manager support
* Multi-architecture Docker builds (ARM64/AMD64)
* Configurable GraalVM security options

## 1.0.8 (2025-06-20)

KSML

* Axual header cleaning interceptor to KSML

Helm charts

* Run as Job
* Prometheus alert rules
* Network policies

## 1.0.7 (2025-06-09)

* Fix KSML crash when topic creation is needed and pattern configurations were provided

## 1.0.6 (2025-03-24)

* Fix storage issues, Persistent Volumes always created and never cleaned
* Fix slow and failing builds with multiple architectures

## 1.0.5 (2025-01-14)
* Fix store serde regression

## 1.0.4 (2024-11-22)

* Fix crash when using Avro CharSequence encodings and nested objects

## 1.0.3 (2024-10-18)

* Fix high CPU usage
* Upgrade to Avro 1.11.4 to fix CVE-2024-47561

## 1.0.2 (2024-09-20)

KSML

* Upgrade to Kafka Streams 3.8.0
* Avro Schema Registry settings no longer required if Avro not used 
* Add missing object in KSML Json Schema
* Fix serialisation and list handling issues

Helm charts

* Use liveness and readiness and startup probes to fix state issues
* Fix conflicting default configuration Prometheus export and ServiceMonitor

## 1.0.1 (2024-07-17)

* Topology Optimization can be applied
* Runtime dependencies, like LZ4 compression support, are back in the KSML image
* Fix parse error messages during join
* Fix windowed aggregation flow errors
* Update windowed object support in multiple operations and functions

## 1.0.0 (2024-06-28)

* Reworked parsing logic, allowing alternatives for operations and other definitions to co-exist in the KSML language
  specification. This allows for better syntax checking in IDEs.
* Lots of small fixes and completion modifications.

## 0.9.1 (2024-06-21)

* Fix failing test in GitHub Actions during release
* Unified build workflows

## 0.9.0 (2024-06-05)

* Collectable metrics
* New topology test suite
* Python context hardening
* Improved handling of Kafka tombstones
* Added flexibility to producers (single shot, n-shot, or user condition-based)
* JSON Logging support
* Bumped GraalVM to 23.1.2
* Bumped several dependency versions
* Several fixes and security updates

## 0.8.0 (2024-03-08)

* Reworked all parsing logic, to allow for exporting the JSON schema of the KSML specification:
    * docs/specification.md is now derived from internal parser logic, guaranteeing consistency and completeness.
    * examples/ksml.json contains the JSON schema, which can be loaded into IDEs for syntax validation and completion.
* Improved schema handling:
    * Better compatibility checking between schema fields.
* Improved support for state stores:
    * Update to state store typing and handling.
    * Manual state stores can be defined and referenced in pipelines.
    * Manual state stores are also available in Python functions.
    * State stores can be used 'side-effect-free' (e.g. no Avro schema registration)
* Python function improvements:
    * Automatic variable assignment for state stores.
    * Every Python function can use a Java Logger, integrating Python output with KSML log output.
    * Type inference in situations where parameters or result types can be derived from the context.
* Lots of small language updates:
    * Improve readability for store types, filter operations and windowing operations
    * Introduction of the "as" operation, which allows for pipeline referencing and chaining.
* Better data type handling:
    * Separation of data types and KSML core, allowing for easier addition of new data types in the future.
    * Automatic conversion of data types, removing common pipeline failure scenarios.
    * New implementation for CSV handling.
* Merged the different runners into a single runner.
    * KSML definitions can now include both producers (data generators) and pipelines (Kafka Streams topologies).
    * Removal of Kafka and Axual backend distinctions.
* Configuration file updates, allowing for running multiple definitions in a single runner (each in its own namespace).
* Examples updated to reflect the latest definition format.
* Documentation updated.

## 0.2.2 (2024-01-30)

* Fix KSML java process not stopping on exception
* Fix stream-stream join validation and align other checks
* Bump logback to 1.4.12
* Fix to enable Streams optimisations to be applied to topology
* Fix resolving admin client issues causing warning messages

## 0.2.1 (2023-12-20)

* Fixed an issue with Avro and field validations

## 0.2.0 (2023-12-07)

* Optimized Docker build
* Merged KSML Runners into one module, optimize Docker builds and workflow
* KSML documentation updates
* Docker image, GraalPy venv, install and GU commands fail
* Update GitHub Actions
* Small robustness improvements
* Issue #72 - Fix build failures when trying to use venv and install python packages
* Manual state store support, Kafka client cleanups and configuration changes
* Update and clean up dependencies
* Update documentation to use new runner configurations
* Update to GraalVM for JDK 21 Community

## 0.1.0 (2023-03-15)

* Added XML/SOAP support
* Added data generator
* Added Automatic Type Conversion
* Added Schema Support for XML, Avro, JSON, Schema
* Added Basic Error Handling

## 0.0.4 (2022-12-02)

* Update to Kafka 3.2.3
* Update to Java 17
* Support multiple architectures in KSML, linux/amd64 and linux/arm64
* Refactored internal typing system, plus some fixes to store operations
* Introduce queryable state stores
* Add better handling of NULL keys and values from Kafka
* Implement schema support
* Added Docker multistage build
* Bug fix for windowed objects
* Store improvements
* Support Liberica NIK
* Switch from Travis CI to GitHub workflow
* Build snapshot Docker image on pull request merged

## 0.0.3 (2021-07-30)

* Support for Python 3 through GraalVM
* improved data structuring
* bug fixes

## 0.0.2 (2021-06-28)

* Added JSON support, Named topology and name store supported

## 0.0.1 (2021-04-30)

* First alpha release 
