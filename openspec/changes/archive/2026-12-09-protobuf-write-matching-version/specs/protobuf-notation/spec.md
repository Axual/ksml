## ADDED Requirements

### Requirement: A topic that KSML does not own gets the id of the matching version
When a Protobuf notation may not register schemas, KSML SHALL write the schema id of a version that the owner of the subject registered. For `apicurio_protobuf` this SHALL apply when `apicurio.registry.auto-register` is false and neither `apicurio.registry.find-latest: true` nor `apicurio.registry.artifact.version` is set. For `confluent_protobuf` this SHALL apply when `auto.register.schemas` is false and none of `use.latest.version`, `use.schema.id`, `use.schema.guid` and `use.latest.with.metadata` is set. KSML SHALL read the versions of the subject at startup, or at the first record of a topic that a topic name extractor gives, and SHALL take the newest version whose message has the same shape as the local message: the same field numbers, exact types, labels, presence, `oneof` membership, enum numbers, map types, names and syntax, for the message and every type it reaches. Comments, layout, the order of nested types and options other than `packed` and `map_entry` SHALL NOT count. KSML SHALL skip versions that it can not parse, disabled versions, and versions for which the registry answers HTTP 404, also when the 404 is for a schema that the version imports. Other registry errors SHALL NOT be skipped. When no version matches, KSML SHALL stop at startup with an error that names the topic, the subject and the first difference. KSML SHALL NOT register a schema into the subject. The Apicurio notation SHALL write with its schema check off and with one serializer per topic. The Confluent notation SHALL first look the schema up with `normalize.schemas: true`, SHALL compare the shapes when the registry answers `40403`, and SHALL write with `use.schema.id` and `normalize.schemas: false`. The Confluent notation SHALL use the subject of the Confluent serializer, in the context that `context.name.strategy` gives, and SHALL write with the registered schema of the matching version and its references, so that it does not look up imported files by their text.

#### Scenario: Owner registered another text of the same message
- **WHEN** the owner registered the message with other comments, options and layout, and KSML writes the value of a record to the topic
- **THEN** the record carries the id of that version, and the Apicurio or Confluent deserializer of the owner and KSML's own reader read it

#### Scenario: Owner adds a field
- **WHEN** the owner registers a new version with one more field, and KSML starts again
- **THEN** KSML keeps writing the id of the version that has the shape of its local message

#### Scenario: No matching version
- **WHEN** no registered version has the shape of the local message, for example because field 2 has another type
- **THEN** KSML stops at startup, and the error names the topic, the subject and the field that differs

#### Scenario: Topic from a topic name extractor
- **WHEN** a `toTopicNameExtractor` step writes to a topic that KSML does not own
- **THEN** KSML finds the matching version at the first record of that topic, and follows `errorHandling.produce` when no version matches, and asks the registry again 30 seconds later

#### Scenario: Confluent subject in a context
- **WHEN** `context.name.strategy` puts the subjects of a Confluent notation in a context, and the owner registered the message in that context
- **THEN** KSML writes the id of the matching version in that context

#### Scenario: Imported file with another text
- **WHEN** the local `.proto` file imports another file, and the owner registered that file as a reference under another subject and with other comments
- **THEN** KSML writes the id of the matching version, and the Confluent deserializer of the owner reads the record
