## ADDED Requirements

### Requirement: A schema registry that can not be reached stops KSML
A Protobuf notation SHALL call its schema registry with the settings of its serde: the URL, the authentication, TLS and mTLS, the proxy and the subject naming strategy. Each call SHALL end after 10 seconds, retries of the registry client included. When a Confluent notation sets `http.read.timeout.ms` or `http.connect.timeout.ms` above 10000, the call SHALL end after the larger value. A read SHALL NOT call the registry. A timeout, HTTP 401, HTTP 403, HTTP 5xx, a TLS error or a network error SHALL mean that the registry can not be reached: KSML SHALL stop, also when the error handler is set to `continueOnFail`. HTTP 404 for the schema id that a write uses (Confluent `use.schema.id`), and a record header that KSML can not read, SHALL be an error of the record, and KSML SHALL follow the error handler. The first line of the error SHALL name the registry, the subject or the schema id, and the cause. Avro and JSON Schema notations SHALL keep their behavior.

#### Scenario: Wrong password
- **WHEN** a Protobuf notation writes a record and the registry answers HTTP 401
- **THEN** KSML stops, also with `errorHandling.produce` set to `continueOnFail`, and the first line of the error names the registry URL, the subject, `HTTP 401` and the notation whose settings to check

#### Scenario: Certificate that KSML does not trust
- **WHEN** the registry has a TLS certificate that is not in the trust store of the notation
- **THEN** KSML stops, and the first line of the error says that the registry refused the TLS connection

#### Scenario: Registry does not answer
- **WHEN** the registry does not answer a call within 10 seconds
- **THEN** KSML stops, and the first line of the error says that the registry did not answer within 10 seconds

#### Scenario: Unknown schema id
- **WHEN** a write with the Confluent Protobuf serde and `use.schema.id` names a schema id that the registry does not know (HTTP 404)
- **THEN** KSML follows `errorHandling.produce`, because the schema of the record is not in the registry

#### Scenario: Read with the registry down
- **WHEN** KSML reads a Protobuf record while the registry can not be reached
- **THEN** KSML reads the record with the local schema, because a read does not call the registry

## MODIFIED Requirements

### Requirement: Protobuf errors are counted and follow error handling
KSML SHALL count each Protobuf record that it can not read or write in the counter `ksml_protobuf_errors_total`, with the labels `topic`, `direction` (`read` or `write`) and `reason` (`header`, `parse`, `value`, `extra-field` or `registry`). The `topic` label SHALL be `none` when the result of a Python function fails its check. After a read error KSML SHALL follow `errorHandling.consume`, and after a write error `errorHandling.produce`, except when the schema registry can not be reached: then KSML stops.

#### Scenario: Record without a header
- **WHEN** a stream gets a record without the magic byte
- **THEN** the counter goes up with `direction` `read` and `reason` `header`, and KSML follows `errorHandling.consume`

#### Scenario: Extra field on write
- **WHEN** a write fails on a field that the message does not have
- **THEN** the counter goes up with `direction` `write` and `reason` `extra-field`, and KSML follows `errorHandling.produce`
