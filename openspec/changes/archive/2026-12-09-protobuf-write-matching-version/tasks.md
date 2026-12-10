## 1. Match

- [x] 1.1 Add `ProtobufShapeMatch` that names the first difference between two messages
- [x] 1.2 Add `ProtobufVersionPinner` that finds the newest matching version, per topic, and stops when none matches

## 2. Registries

- [x] 2.1 Apicurio: list the versions, skip disabled ones, and write with the explicit version and the schema check off
- [x] 2.2 Confluent: look up with `normalize.schemas: true`, fall back to the match on `40403`, write with `use.schema.id`

## 3. Startup

- [x] 3.1 Add `Notation.checkWrite` and call it from `to` and the producers with the resolved topic name
- [x] 3.2 Pin at the first record of a topic from a topic name extractor

## 4. Tests and docs

- [x] 4.1 Unit tests for the match, the pinners, the serde, the operations and the producer
- [x] 4.2 `ProtobufWriteMatchingVersionIT` with Apicurio and Confluent, before and after the owner adds a field
- [x] 4.3 Describe the behaviour in `docs/reference/configuration-reference.md`, `docs/migration-to-2.0.0.md` and `docs/release-notes.md`
