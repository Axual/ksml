## Context

The registry format that KSML 1.x wrote starts with the byte `00` (the magic byte) or `01`. The header that KSML 2.0 writes on internal topics starts with a marker byte from `02` to `07`. So the first byte of a Protobuf key or value says which version wrote it.

`KafkaStreamsRunner` already runs checks between the build of the topology and the start of Kafka Streams: the length of internal topic names, and the store state of KSML 1.x. This check runs right after them.

## Goals / Non-Goals

**Goals:**

- Stop before Kafka Streams starts, so no old state is lost and no record is processed.
- Name every topic with old data in one error, so the user does not fix them one by one.
- Never keep a healthy application from starting because the check itself has a problem.

**Non-Goals:**

- Reading or converting the state of KSML 1.x.
- A setting to turn the check off. After a reset the check finds nothing.
- Stores without a changelog topic (`logging: false`), the subscription topics of foreign key joins, the shared store of a `leftJoin` or `outerJoin` between two streams, and the buffer of `suppress`. The migration guide names these.
- Local state directories. A reset must delete them, and the changelog topic gives the same answer.

## Decisions

- **Read the topics, not the local stores.** The changelog topic exists on every instance and needs no open RocksDB store. Alternative: open the local stores. Rejected, because a new pod has no local state and the check would find nothing.
- **The topology gives the list of topics.** `ProtobufInternalTopics` collects, while the topology is built, each repartition and changelog topic with a Protobuf key or value, and which side is Protobuf. Only that side is checked, because the other side can start with any byte. Alternative: list all topics of the application id on the broker. Rejected, because the types are not known there.
- **Stop at the first record with Protobuf bytes.** One record is enough: an application never has both formats in one topic unless it was only partly reset. Records without Protobuf bytes, such as tombstones, are skipped, at most 100 for each topic.
- **A time limit of 5 seconds for each topic, and a warning when the check fails.** A topic that can not be read (no rights, a broker problem, a timeout) gives a warning and the start goes on. Alternative: stop when the check can not finish. Rejected, because Kafka Streams gives a clearer error for the same problem, and the check must not be a new reason to fail.
- **The restore consumer of Kafka Streams, with `assign`.** It has the client settings of the application and no consumer group, so the check commits nothing and leaves no group behind.

## Risks / Trade-offs

- [The check misses old state in the places it does not read] → The migration guide still says to reset the application, and names these places.
- [A topic with more than 100 tombstones at its start is not checked further] → The other topics of the application usually hold old data too, and one finding is enough to stop.
- [The check adds time to each start] → It runs only for topics with Protobuf data, reads one record for each in the normal case, and has a limit of 5 seconds for each topic.
