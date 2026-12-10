## 1. Index

- [x] 1.1 Add `ProtobufMessageIndex`, built once per schema directory, with the two-step lookup
- [x] 1.2 Follow links, skip hidden names, read each real file once, skip link loops
- [x] 1.3 Read `.desc` descriptor sets, and stop for a group, an `edition` line or a descriptor set with an Edition

## 2. Lookup and writes

- [x] 2.1 Use the index in `ProtobufSchemaLookup`, and allow nested messages for reads
- [x] 2.2 Name the file that the subject must hold when a written message comes from an imported file

## 3. Tests and docs

- [x] 3.1 Unit tests for the index (with the ConfigMap link layout), the lookup and the Confluent pinner
- [x] 3.2 Describe the rules in `docs/reference/data-and-formats-reference.md`, `docs/migration-to-2.0.0.md` and `docs/release-notes.md`
