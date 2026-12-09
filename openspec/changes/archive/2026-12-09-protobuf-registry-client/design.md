## Context

The Apicurio and Confluent Protobuf serdes create their own registry clients from the serde configuration. The serde wraps each error in its own exception, and `DataObjectSerde` wraps it again in a `DataException`. `ErrorHandling` could not tell a problem of the registry from a problem of the record.

## Goals / Non-Goals

**Goals:**

- Stop KSML when the registry can not be reached, because skipping records does not help then.
- Let the error handler decide when the record itself is wrong.
- Show the registry, the subject or id, and the cause in the first line of the error.

**Non-Goals:**

- Avro and JSON Schema notations.
- The `writerSchemaCheck: warn` setting.
- A KSML setting for the timeout.

## Decisions

- **A guard around the registry client.** `RegistryCallGuard` runs each call of the registry client with a limit of 10 seconds and turns the error into `SchemaRegistryUnreachableException` or `RecordSchemaException`. The serde keeps its own client, so all its settings (auth, TLS, proxy, naming strategy) stay as they are. Alternative: build a new client in KSML. Rejected, because it would have to copy every setting of the serde.
- **Where the limit sits.** The guard limits the whole call, retries included, for both clients. The Confluent client also gets HTTP read and connect timeouts of 10 seconds when the configuration has none, so its requests end too. After the time limit the HTTP request of the client may go on in the background. KSML stops on the error, so this does not matter in the runner.
- **The exception is not wrapped again.** `DataObjectSerde` rethrows `SchemaRegistryUnreachableException` as it is, so its message is the first line of the error.
- **`ErrorHandling` checks first.** The consume, process and produce paths check for an unreachable registry before they ask the handler, and stop. A `RecordSchemaException` goes to the handler.

## Risks / Trade-offs

- A registry that is slow but works (more than 10 seconds per call) now stops KSML. This is rare, and the error says what happened.
