## Context

In KSML 1.x a Protobuf record goes through the registry deserializer, which fetches the writer schema by its id, and then through `ProtobufDataObjectMapper` and the file element mappers. On write the same steps run in the other direction, and `ConvertUtil` first changes values to the type that the schema asks for. Internal topics use the same serde as user topics, so each repartition and changelog topic gets a subject in the registry, and the bytes of a key depend on the schema id that the registry gave.

The behaviour of this change is decided in the KSML Protobuf design of the product team. This file only names the choices in the code.

## Goals / Non-Goals

**Goals:**

- One mapper between a Protobuf message and KSML data, driven by the descriptor of the stream.
- No registry call on read, and no registry call at all for internal topics and state stores.
- Data that does not fit the message fails, with the notation, the message and the field path in the error.
- A definition that would lose records in a join, without an error, stops at startup.

**Non-Goals:**

- Keeping fields that the `.proto` of the stream does not know. A later change adds this.
- The Confluent wire format for `apicurio_protobuf`, `extraFields: drop` and `writerSchemaCheck: warn`. The settings exist, and a value that is not built yet stops KSML at startup.
- The check of the writer schema of a record against the schema of the stream. The descriptor id is written in internal values now, so that the format does not change again when the check arrives.
- A `confluent_protobuf` notation type in the runner. The Confluent module has the header reader, but the runner does not offer the type, as in 1.x.
- `uint64` values above the largest signed 64-bit number.
- Reading the Protobuf state of KSML 1.x.

## Decisions

- **Parse `.proto` files with Wire, and work with protobuf-java descriptors after that.** `ProtoFileParser` loads the file with Wire's `SchemaLoader` and turns it into a `FileDescriptor`. No Wire type leaves this class. It adds back what Wire's encoder leaves out (`reserved`, an explicit `json_name`, `bytes` defaults), so the descriptor equals the one of `protoc`. Alternative: call `protoc`. Rejected, because the image would need a native tool for each platform.
- **One descriptor and one schema per message.** `ProtobufSchemaLookup` parses each file once per notation entry and maps each message once, so a message named in two ways gets the same descriptor. The KSML schema is made from the descriptor by `ProtobufDescriptorSchemaMapper`. Alternative: keep the file element mappers. Rejected, because two models of the same schema were the cause of several 1.x bugs.
- **Read the record header in KSML.** `ApicurioProtobufHeaderReader` and `ConfluentProtobufHeaderReader` read the header and give the position of the message, and `ProtobufSerde` parses the message once with the descriptor of the stream. Alternative: keep the registry deserializer. Rejected, because it calls the registry and parses with the writer schema, which can differ from the type of the stream.
- **Write through the registry serializer.** `ProtobufMessageMapper` builds the message, and the serializer of the registry writes the header. So schema registration and the id handling stay as they are.
- **No type conversion before a Protobuf write.** `ProtobufMessageMapper` checks each value against its field. Two kinds of text are allowed, because JSON holds these values as text: base64 for a `bytes` field, and `NaN`, `Infinity` and `-Infinity` for a `float` or `double` field. Alternative: keep `ConvertUtil`. Rejected, because it turned wrong data into other wrong data without an error.
- **Each member of a `oneof` is a field of its own.** This is the shape of the descriptor and of Protobuf JSON. Alternative: keep one field with the name of the `oneof`, as in 1.x. Rejected, because two members of the same type can not be told apart that way.
- **A header of KSML itself on internal topics.** `ProtobufInternalHeader` writes the marker byte `02`, and for a value the 8-byte descriptor id of `ProtobufDescriptorIds`. The bytes `02` to `07` can never start a Protobuf message, so the reader accepts all of them and a later format can use another one. A key has no id, so its bytes change only when the key message changes. `ProtobufSerde` asks `InternalTopicNames` for each call, because Kafka Streams can use one serde for a user topic and for an internal topic.
- **Key checks at build time.** `ProtobufKeyChecks` follows for each stream and table whether its Protobuf key bytes come from a source topic or from KSML, and the join operations ask it. Alternative: fail at the first record that does not join. Rejected, because a missed join gives no error at all.
- **Errors are counted through `NotationMetrics`.** The data modules do not know the metrics registry of the runner, so the runner gives an implementation to the notation context.

## Risks / Trade-offs

- [An application with Protobuf state of KSML 1.x loses it without an error when the key is Protobuf] → The migration guide says to reset the application. A startup check for this state is a separate change.
- [Python code that worked in 1.x now fails on extra fields, on value types or on a `oneof` name] → Each error names the message and the field, and the `oneof` error names the members. The migration guide has a section for each case.
- [A producer that puts the schema id in a Kafka header can no longer be read] → The error says what KSML expects, and the migration guide names the producer settings.
- [The key checks stop a topology that worked by luck in 1.x] → Each error names the join or the function, the table and the way out.
- [The descriptor id is written but not checked yet] → It costs 8 bytes for each internal value, and it saves a second format change.
