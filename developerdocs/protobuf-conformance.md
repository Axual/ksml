# Protobuf conformance tests

The Protobuf conformance suite checks how KSML handles Protobuf data, for the notation types
`apicurio_protobuf` and `confluent_protobuf`. For each Protobuf feature (scalars, enums, `oneof`,
maps, imports, well-known types and so on) and for each kind of schema change, a case checks three
things:

- what the Python function sees;
- the bytes that KSML writes, decoded with the descriptors that `protoc` made;
- the schema that KSML registers, read back by the registry's own consumer.

Each case runs three times: with `apicurio_protobuf`, with `apicurio_protobuf` and `wireFormat: confluent`,
and with `confluent_protobuf`. A case that sets no own result for `wireFormat: confluent` expects the result of
`apicurio_protobuf`. Apicurio's own Java deserializer reads the message indexes of `wireFormat: confluent` but
does not use them (Apicurio 3.3), so the suite reads these records with `IndexReadingApicurioDeserializer`.

Some cases describe behaviour that `main` does not have yet. Such a case has a gap marker with the
ticket that will fix it, so the suite stays green and still notices a fix or an unplanned change.

The code is in `ksml/src/test/java/io/axual/ksml/data/notation/protobuf/conformance/`, and the
`.proto` files are in `ksml/src/test/resources/protobuf-conformance/`, one folder per schema set.

| Test class | What it checks |
|---|---|
| `ProtobufConformanceTest` | The feature cases and the schema-change cases, listed in `ConformanceCases` |
| `ProtobufPipelineConformanceTest` | Cases that need a whole pipeline: internal topics, joins, the writer schema check |
| `ProtobufSchemaPrintingGoldenTest` | The registered schema text and the record bytes, against golden files |
| `ConformanceDescriptorsTest` | Each `descriptor.pb.base64` is newer than its `.proto` files |

## How to run it

The tests need a GraalVM JDK. On another JDK they are skipped, not failed, so check the Skipped count.

```bash
mvn test -pl ksml -am -Dtest='Protobuf*ConformanceTest,ProtobufSchemaPrintingGoldenTest,ConformanceDescriptorsTest' -Dsurefire.failIfNoSpecifiedTests=false
```

## Rule 1: remove a gap marker when its case passes

A case with a gap names the ticket that fixes it, and holds what `main` does today. The tickets are
constants in `ConformanceCases`:

| Constant | Ticket | What the ticket adds |
|---|---|---|
| `UINT64` | AXPD-12714 | `uint64` and `fixed64` values above 2^63 - 1 are positive numbers in Python |
| `SCHEMA_FROM_SUBJECT` | AXPD-12725 | The schema is loaded from the registry when no schema name is given |
| `REGISTERED_OPTIONS` | AXPD-13015 | The registered schema keeps custom options and `extend` blocks |

A gap case checks two things: the design check must fail, and the check of today's behaviour must
pass. So two messages can show up:

- `<ticket>: case passes now, remove the marker`: your change made the case work. Remove the
  `gap(...)` call in the same pull request, and remove the constant when no case uses it any more.
- `behaviour of main changed (marker <ticket>)`: the case still does not work as designed, but it
  now fails in another way. Read the differences in the message. If the new behaviour is right,
  update the `today` part of the gap.

A case without a gap that fails says `not as the design says`. That is a bug, or a design change
that needs a decision.

## Rule 2: update the golden files when a library changes them

`ProtobufSchemaPrintingGoldenTest` compares the registered schema text and the bytes around a record
with `printing/golden-<notation type>.txt`. Wire and the Apicurio and Confluent serdes produce this
output, so a library update can change it. Dependabot puts these libraries in one group,
`schema-serdes` in `.github/dependabot.yaml`, so one pull request shows the change.

When the change is expected, write the new golden files from the repository root:

```bash
mvn test -pl ksml -am -Dtest=ProtobufSchemaPrintingGoldenTest -Dprotobuf.golden.update=true -Dsurefire.failIfNoSpecifiedTests=false
```

The run writes the files and does not compare them. Review the diff with `git diff`, then run the
test again without the property: now it compares against the new files.

## Rule 3: make the descriptors again after a `.proto` change

The suite decodes the KSML output with the `descriptor.pb.base64` file of each schema set. After you
change, add or remove a `.proto` file, run this script (it needs `protoc`) and commit the result:

```bash
ksml/src/test/resources/protobuf-conformance/generate-descriptors.sh
```

Each descriptor file starts with a hash of its `.proto` files. `ConformanceDescriptorsTest` fails
with "Run generate-descriptors.sh." when the hash does not match.
