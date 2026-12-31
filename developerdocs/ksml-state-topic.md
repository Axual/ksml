# The state topic of KSML

Every application has one compacted topic, `<application.id>-ksml-state`, which KSML creates on its first start that passes the startup checks with
2.0.0 or later (AXPD-13074). It holds records about the application that KSML must keep between starts, such as the
markers of migrations. The Protobuf descriptors of AXPD-12992 are not in it: they have their own topic,
`<application.id>-ksml-descriptors`.

The code is in `ksml-runner`: `KafkaStateTopic` (create, policy check, read, write) and `StateRecords` (the keys and
their values).

## Rules

These rules let a later release read the records of an earlier one, and the other way around.

### Keys

- Each feature owns a key prefix, and never writes or deletes the keys of another prefix: `migration/` for migration
  markers, `ksml/` for records about the application itself.
- A migration marker is named after the migration, not after the release, because one release can bring several
  migrations.
- Every key is in the list below, with its owner and meaning. A new key is added to the list in the same PR.
- The list says for each key whether it must survive an application reset. The reset tool doesn't delete the topic,
  so a key that must not survive needs its own cleanup.

### Values

- Each value is JSON with a format version (`"version"`), the KSML version that wrote it (`"ksml"`) and the time
  (`"time"`, ISO-8601 in UTC, in seconds).
- A release reads only the keys it knows, and ignores the other keys. So a key that a later release adds never stops
  an earlier one; stopping a downgrade is the job of `ksml/min-level`.
- For a key it knows, a release that finds a value it can't read stops with a message that names the topic, the key
  and an example of a valid value, and doesn't overwrite the record. This covers a format version it doesn't know, a
  value that is not JSON (for example after a typo in a marker written by hand) and a value without `version`.
- A tombstone counts as no record.
- Records are written with `acks=all`. The topic has 1 partition, so the last record of a key wins.

### Later migrations

- A later migration writes its own marker under `migration/`, and skips its checks when it finds it. A new
  application passes the checks on its first start and gets the marker, so no record of the version that created the
  application is needed.
- There is no `ksml/created-with` record on purpose: KSML creates the topic again when someone deletes it, so such a
  record could name a later version than the one that created the application, and a later migration would then skip
  its checks and lose data.

## Keys

| Key | Owner | Written by | Meaning | Survives a reset |
| --- | --- | --- | --- | --- |
| `migration/2.0-repartition` | Migration checks (AXPD-13074) | 2.0.0, as the last startup step, once all startup checks passed. The team can write it by hand, see the guide "Upgrading to 2.0.0". | The migration from 1.x is done: later starts skip C3, the changelog part of C1 and C2 on the repartition topics with moved steps. Value: `{"version": 1, "ksml": "2.0.0", "time": "2026-12-18T10:00:00Z"}`. | Yes. A reset doesn't make 1.x state come back. To upgrade again after going back to 1.x, reset the application and delete the local state. |
| `ksml/min-level` | KSML | No release yet. A later release raises the level only when it writes data that earlier releases can't read, and says so in its upgrade guide. | The lowest level of KSML that may run the application. Each release has a constant with the highest level it supports (2.0.0: 1). No record means level 1. A release stops when the level is higher than its own. Value: `{"version": 1, "level": 2, "ksml": "2.4.0", "time": "…"}`. | Yes |
