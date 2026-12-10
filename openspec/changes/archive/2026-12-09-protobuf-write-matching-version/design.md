## Context

`Notation.serde()` gets no topic name, and a registry holds the owner's text of a schema, a text that a serializer printed, or a normalized text. An equal text or an equal `FileDescriptorProto` never matched in the tests of the design; a compare of the shape matched in all nine ways of registering that were tried.

## Goals / Non-Goals

**Goals:**

- Write the id of the version that the bytes were written with, also after the owner adds a version.
- Stop at startup, not at the first record, when no version matches a topic that KSML knows at startup.

**Non-Goals:**

- Topics that KSML owns (auto-registration on): the serializer still registers.
- Avro and JSON Schema notations.

## Decisions

- **A check at startup.** `Notation.checkWrite(type, isKey, topic)` is a new default method that does nothing. `ProtobufNotation` finds the matching version there. `to` and the producers call it with the topic name on the cluster; a topic name extractor gives no topic, so the match happens at its first record.
- **The pin lives in the notation.** `ProtobufVersionPinner` keeps one pin per topic and key or value, and one serializer per subject and version. The Apicurio and Confluent modules give the version list, the lookup and the serializer settings.
- **Shape, not text.** `ProtobufShapeMatch` compares the message and every type it reaches. The newest match wins, so a version that the owner registers later with the same shape is taken after a restart.
- **Apicurio check off.** KSML's own match is stricter, and the Apicurio check compares in the wrong direction for a producer with an older schema.

## Risks / Trade-offs

- The owner registers a version with another shape and removes the matching one: KSML stops at the next start. The error says which field differs.
- The Apicurio lookup of a message searches only the main file of a version, not its references.
