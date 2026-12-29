## ADDED Requirements

### Requirement: The startup steps run in a fixed order
Before Kafka Streams starts, KSML SHALL run the startup steps in this order. Step 1: all checks that can stop the start, in this order: C3, C1, C2, the check of KSML 1.x local state, and the Protobuf 1.x check. Step 2: the descriptor check of the Protobuf state. Step 3: the steps that change state: delete the window state that the local check restores, write the local marker `.ksml-store-format`, and as the last step write the marker in Kafka. KSML SHALL put the problems of step 1 into one message, and SHALL NOT run step 2 or step 3 when step 1 found a problem. A stop in step 1 or step 2 SHALL change nothing. The message SHALL start with `KSML 1.x left state or records that this version would lose. Nothing was changed.`, followed by `Fix these and start again, see the guide 'Upgrading to 2.0.0':` and one line per problem. When a problem needs a reset of the application, the message SHALL instead say `The application needs a reset: do that first, ...`, and the problems that need a reset SHALL come first.

#### Scenario: Problems of several checks
- **WHEN** a moved store has records in its changelog, and an unused repartition topic has records after the committed offset
- **THEN** KSML stops with one message that names both, and changes nothing

#### Scenario: A reset comes first
- **WHEN** a changelog holds Protobuf data of KSML 1.x, and a repartition topic with moved steps has records after the committed offset
- **THEN** the message says that the application needs a reset first, and the line of the Protobuf check comes before the line of the lag

#### Scenario: A later check stops
- **WHEN** C1, C2 and C3 pass, and the check of KSML 1.x local state stops
- **THEN** KSML writes no marker in Kafka, no local marker, and deletes no window state

#### Scenario: All checks pass
- **WHEN** all checks of step 1 and the descriptor check pass
- **THEN** KSML changes the local state, writes the marker in Kafka, and then Kafka Streams starts

### Requirement: All startup checks share one deadline
All startup checks SHALL share one deadline, and each check SHALL get the time that is left. The deadline SHALL end the limit after the JVM started, but at least 30 seconds after the checks started. The limit SHALL be the runner setting `ksml.startupChecksTimeoutSeconds`, 90 seconds by default; a value that is not more than 0 SHALL stop with a config error. The deadline SHALL cover the topic listing, the state topic (create, config check and read), C3 with its wait, C1, C2, the Protobuf 1.x check and the descriptor check. A check other than the Protobuf 1.x check SHALL stop the start when the deadline ends.

#### Scenario: Slow start before the checks
- **WHEN** the JVM, the Python context and the topology build take 40 seconds
- **THEN** the checks share the 50 seconds that are left

#### Scenario: Start before the checks is longer than the limit
- **WHEN** the JVM, the Python context and the topology build take 95 seconds
- **THEN** the checks share 30 seconds

#### Scenario: Limit set by the setting
- **WHEN** `ksml.startupChecksTimeoutSeconds` is 200, and the start before the checks takes 40 seconds
- **THEN** the checks share the 160 seconds that are left

#### Scenario: Deadline ends during C2
- **WHEN** C2 can't read a topic to the end before the deadline
- **THEN** KSML stops, and the message names the topic

### Requirement: KSML keeps its own records in a state topic
Every application SHALL have the compacted topic `<application.id>-ksml-state`. When the topic listing doesn't show it, KSML SHALL create it before the checks of step 1, with 1 partition, the replication factor and the `topic.` settings that Kafka Streams uses for its internal topics, and `cleanup.policy=compact`. When the create fails because the topic exists, KSML SHALL handle it as an existing topic. When the create fails otherwise, KSML SHALL stop with an error that names the topic. On every start KSML SHALL check that the topic has exactly `cleanup.policy=compact`, and SHALL stop with an error that names the topic and the policy when it has another one, also `compact,delete`. When KSML can't read the configs of the topic, for example without the DescribeConfigs right or with the admin client of an Axual topic pattern, it SHALL log a warning that names the topic and says to check `cleanup.policy=compact` by hand, and go on. KSML SHALL read the topic with `read_committed`, and stop with an error that names the topic when it can't read it. KSML SHALL write its records with `acks=all`, and SHALL wait for the ack for at most 10 seconds or the time that is left of the shared deadline, whichever is longer. The send SHALL block for at most 10 seconds more, for the metadata of the topic, and the producer SHALL close without a wait for records that got no ack.

#### Scenario: First start
- **WHEN** an application without stores and internal topics starts for the first time on this version
- **THEN** KSML creates `<application.id>-ksml-state` with 1 partition and `cleanup.policy=compact`

#### Scenario: Another pod created the topic
- **WHEN** the create fails because another pod created the topic at the same time
- **THEN** KSML checks the policy of the topic and goes on

#### Scenario: Wrong policy
- **WHEN** the state topic has `cleanup.policy=compact,delete`
- **THEN** KSML stops with an error that names the topic and asks for `cleanup.policy=compact`

#### Scenario: Configs that can't be read
- **WHEN** KSML runs with `axual.topic.pattern`, so the admin client can't describe the configs of the topic
- **THEN** KSML logs a warning that names the topic, and goes on

### Requirement: The records of the state topic are read by known keys
KSML SHALL read the whole state topic and keep the last value of each key. A tombstone SHALL count as no record. KSML SHALL ignore the keys that it doesn't know. The value of a key that KSML knows SHALL be a JSON object with an integer `version`. When the value is not valid JSON, has no `version`, or has a format version that KSML doesn't know, KSML SHALL stop with an error that names the topic and the key, SHALL give an example of a valid value for the marker, and SHALL NOT overwrite the record. When the key `ksml/min-level` has a `level` above 1, KSML SHALL stop with `This application was changed by KSML <version> in a way that this version can't handle ... Use KSML <version> or later.` This version SHALL NOT write `ksml/min-level`.

#### Scenario: Unknown key
- **WHEN** the state topic has a record with the key `ksml/created-with`
- **THEN** KSML ignores it

#### Scenario: Marker with a typo
- **WHEN** the marker was written by hand with a value that is not valid JSON
- **THEN** KSML stops with an error that names the topic, the key `migration/2.0-repartition` and an example value, and doesn't overwrite the record

#### Scenario: Later format version
- **WHEN** the marker has `"version": 2`
- **THEN** KSML stops and doesn't overwrite the record

#### Scenario: Downgrade
- **WHEN** the record `ksml/min-level` has the value `{"version": 1, "level": 2, "ksml": "2.4.0", "time": "2027-03-01T10:00:00Z"}`
- **THEN** KSML stops with an error that says to use KSML 2.4.0 or later

### Requirement: KSML writes the marker of the migration after a good first start
When the state topic has no marker, KSML SHALL write the record with the key `migration/2.0-repartition` and the value `{"version":1,"ksml":"<version>","time":"<ISO time>"}` as the last startup step, after all checks passed, on the first start on this version of every application. A failed write SHALL stop the start. When the state topic has the marker, KSML SHALL skip C3, the changelog part of C1, and C2 on the repartition topics with moved steps. C2 on unused topics SHALL run on every start, with or without the marker. With the marker, when other instances are in the consumer group, KSML SHALL NOT read the unused topics: the instances of the older 2.x version in a rolling upgrade can still use them. It SHALL log a warning that names these topics instead, and says that records left there are lost and that their lag should be 0 before they are deleted. With `group.instance.id`, a member whose id is the id of this instance, with or without the `-<thread>` suffix of Kafka Streams, SHALL NOT count. Without `group.instance.id`, when the group has more members than `num.stream.threads` of this instance, other instances run, and KSML SHALL NOT wait. Otherwise it SHALL wait for the group to become empty as C3 does, but keep 20 seconds of the shared deadline for the lag read and the checks after it, and count the members that are left. When KSML can't describe the group, it SHALL run C2 on them. The local file part of C1 SHALL follow the local marker, not the marker in Kafka.

#### Scenario: New application
- **WHEN** a new application starts on this version
- **THEN** the checks pass, and KSML writes the marker

#### Scenario: Second start
- **WHEN** the application starts again on a new pod with an empty state directory, while other instances of it run
- **THEN** KSML finds the marker, skips C3, the changelog part of C1 and C2 on the repartition topics with moved steps, and doesn't write the marker again

#### Scenario: Unused topic after the migration
- **WHEN** the state topic has the marker, the consumer group has no members, and an unused repartition topic has records after the committed offset
- **THEN** KSML stops on C2

#### Scenario: Unused topic in a rolling upgrade of 2.x
- **WHEN** the state topic has the marker, another instance is in the consumer group, and an unused repartition topic has records after the committed offset
- **THEN** KSML logs a warning that names the topic, doesn't read it, and starts

#### Scenario: Unused topic after a restart of the only instance
- **WHEN** the state topic has the marker, the only member of the consumer group has the `group.instance.id` of this instance, and an unused repartition topic has records after the committed offset
- **THEN** KSML stops on C2

### Requirement: KSML writes the marker again when 2.0 already ran
When the state topic has no marker, but the consumer group has committed offsets on a topic that only this version names (a repartition or foreign-key join topic that KSML named for a step without a `name:`), KSML SHALL log a warning that names these topics, SHALL skip the checks that the marker skips, and SHALL write the marker again.

#### Scenario: Lost state topic
- **WHEN** the state topic was deleted, and the group has committed offsets on `<application.id>-myapp_main_groupBy-repartition`
- **THEN** KSML logs a warning, skips C3, the changelog part of C1 and C2 on the repartition topics with moved steps, and writes the marker

#### Scenario: Offsets of KSML 1.x
- **WHEN** the group has committed offsets only on topics that KSML 1.x named
- **THEN** KSML runs the checks

### Requirement: C3 stops while KSML 1.x still runs
Without the marker, KSML SHALL describe the consumer group `<application.id>`. When that fails because the group is not a consumer group or doesn't exist, KSML SHALL describe it as a streams group. The group SHALL count as empty when the answer has no members, when both calls say that the group doesn't exist, or when the streams group call fails because the broker has no streams groups (`UnsupportedVersionException`). Another error SHALL stop with `KSML could not describe the consumer group '<application.id>' ...`. While the group has members, KSML SHALL check it every 2 seconds, for at most `session.timeout.ms` plus 5 seconds, and at most the time that is left of the shared deadline less 5 seconds that it keeps for the later checks. On each check KSML SHALL read the marker again; when another instance wrote it, the migration is done, and KSML SHALL skip C3, the changelog part of C1 and C2 on the repartition topics with moved steps, and go on without a stop. When the group still has members after the wait, the problem SHALL be `The consumer group '<application.id>' still has members after <n> seconds, so KSML 1.x still runs. Stop all KSML 1.x instances ...`, and SHALL say how to scale the StatefulSet of the Helm chart to 0 replicas, wait until the group is empty, and then run `helm upgrade`. With an Axual topic pattern, KSML SHALL resolve the group id for both calls.

#### Scenario: KSML 1.x still runs
- **WHEN** a KSML 1.x instance is still a member of the group after the wait
- **THEN** KSML stops, and the message names the group, the seconds that it waited, and the steps with the Helm chart

#### Scenario: New application on a broker without streams groups
- **WHEN** the group doesn't exist, and the broker has no streams groups (Kafka 4.0, or streams groups off)
- **THEN** C3 counts the group as empty and goes on

#### Scenario: Static member of a stopped pod
- **WHEN** a stopped KSML 1.x instance with `group.instance.id` stays a member until its session times out within the wait
- **THEN** KSML waits until the group is empty and goes on without a stop

#### Scenario: Another pod migrated the application
- **WHEN** several 2.0 pods start at the same time, and one writes the marker while this pod waits on the group
- **THEN** this pod finds the marker on its next check and goes on without a stop

#### Scenario: Streams group
- **WHEN** the group uses `group.protocol=streams`, and describing it as a consumer group fails with "not a consumer group"
- **THEN** KSML checks the members of the streams group

### Requirement: When C3 stops, the reads of C1 and C2 are skipped
When C3 finds members after the wait, KSML SHALL skip the reads of the changelogs of C1 and the reads of C2. When there are topics at risk, KSML SHALL add the line `Before you stop KSML 1.x, stop the producers and wait until these topics have no lag: <topics>.`, which names them without reading them. KSML SHALL still run the local file part of C1, the check of KSML 1.x local state and the Protobuf 1.x check.

#### Scenario: Topics to drain
- **WHEN** a KSML 1.x pod still runs, and the repartition topic `myapp-user_total-repartition` has moved steps
- **THEN** the message has the line of C3 and a line that asks to drain `myapp-user_total-repartition` before KSML 1.x stops, and has no advice to delete a changelog

### Requirement: KSML reads the marker again before a stop on Kafka state
Before KSML stops on C3, C1, or C2 on a repartition topic with moved steps, it SHALL read the marker again. When another instance wrote it during the checks, KSML SHALL stop with `Another instance migrated the application during the checks. Start again.` and no other advice. Otherwise the message SHALL end with a way out: when the application already ran on 2.0, did not run 1.x since, and only lost its state topic, write the marker by hand to the state topic, named by its full name in the cluster, and start again.

#### Scenario: Marker written during the checks
- **WHEN** C1 finds records in the changelog of a moved store, and another pod wrote the marker during the checks
- **THEN** KSML stops with "Another instance migrated the application during the checks. Start again."

#### Scenario: Way out with an Axual topic pattern
- **WHEN** C1 stops, and `axual.topic.pattern` gives the state topic the name `tenant-env-myapp-ksml-state` in the cluster
- **THEN** the message ends with the advice to write the marker by hand to `tenant-env-myapp-ksml-state`

### Requirement: KSML finds the steps and stores that moved behind a repartition topic
With `merge.repartition.topics`, KSML SHALL place each repartition topic with the rule of Kafka Streams: from the step that repartitions, look back to the nearest step that Kafka Streams sees as a key change or a value change; after a key change the topic goes right after it, otherwise right before the step that repartitions. KSML SHALL place the topic once with the key and value changes that KSML 1.x showed to Kafka Streams, and once with those of this version. A step SHALL have moved when it is in front of the topic in one version and behind it in the other. A store SHALL have moved when its step moved. A repartition topic SHALL have moved steps when a moved step reads it in this version or wrote to it in 1.x. Without `merge.repartition.topics` nothing SHALL move. When a `merge` or a `punctuate` is between the key change and the step that repartitions, KSML SHALL NOT place the topic, and SHALL log a warning that names the steps, the stores and the topics that the checks don't cover.

#### Scenario: Key operation before a store
- **WHEN** a pipeline has `transformKey`, then `filter`, then `transformValue` with store `s`, then `groupByKey`, with `topology.optimization: all`
- **THEN** `filter` and `s` moved behind the repartition topic

#### Scenario: Nothing moved
- **WHEN** a pipeline has `convertKey`, then a step with a store, then `groupByKey`
- **THEN** nothing moved

#### Scenario: Merge
- **WHEN** a `merge` is between a `transformKey` and a `groupByKey`
- **THEN** KSML logs a warning that names the steps, stores and topics of that pipeline

### Requirement: C1 stops on KSML 1.x state of a moved store
Without the marker, KSML SHALL read the changelog `<application.id>-<store>-changelog` of each moved store from the beginning, with `read_committed`, and SHALL stop when it finds a record with a value. Tombstones and transaction markers SHALL NOT stop it. The problem SHALL name the store, the topic and the step, and SHALL say to delete the topic to start the store empty, or to reset the application to rebuild it. Until the state directory has the local marker, KSML SHALL also stop when a moved store has local files, also when the marker in Kafka exists.

#### Scenario: Changelog with values
- **WHEN** the changelog of the moved store `running_total` has records with values
- **THEN** KSML stops, and the problem names the store, the topic and the step, and the two ways out

#### Scenario: Only tombstones
- **WHEN** the changelog of a moved store holds only tombstones
- **THEN** C1 passes

#### Scenario: Old volume
- **WHEN** the marker in Kafka exists, and a pod gets its old KSML 1.x volume with local files of a moved store and without the local marker
- **THEN** KSML stops, and the problem says to delete the folders of the store under the state directory, or to reset

### Requirement: C2 stops on records that this version would not read
The topics at risk SHALL be the unused topics and, without the marker, the repartition topics with moved steps. An unused topic SHALL be a repartition or subscription topic whose name starts with `<application.id>-<namespace>_` for a namespace of the topology, or is `<application.id>-KSTREAM-REPARTITION-<n>-repartition`, and that the topology doesn't read. KSML SHALL read each topic at risk from the committed offset of the group, or from the first offset of the partition when Kafka removed the records before the committed offset, with `read_committed`, up to the end offset, and SHALL stop when it finds a record. When Kafka removed records after the committed offset, KSML SHALL log a warning that names the topic, and the lag SHALL count only the records that are left. When the group has no committed offsets at all and an unused topic has records, KSML SHALL stop, and say to start KSML 1.x once so it commits again, or to reset. When the group has offsets for other partitions but not for a partition of a topic at risk, KSML SHALL log a warning that names the partition and SHALL NOT stop.

#### Scenario: Lag in a repartition topic with moved steps
- **WHEN** a repartition topic with moved steps has records after the committed offset
- **THEN** KSML stops, and the problem names the topic, the lag and the partitions, and says to drain the lag with KSML 1.x

#### Scenario: Lag in an unused topic
- **WHEN** the topic `myapp-myapp_by_region-repartition` has records after the committed offset, and no step reads it
- **THEN** KSML stops, and the problem also says to delete the topic when a step or pipeline was renamed in 2.x

#### Scenario: Records removed by retention
- **WHEN** Kafka removed the records of a topic at risk up to after the committed offset
- **THEN** KSML reads from the first offset, warns about the removed records, and stops only for the records that are left

#### Scenario: Only transaction markers
- **WHEN** a topic at risk has only transaction markers or aborted records after the committed offset
- **THEN** C2 passes

#### Scenario: Offsets expired
- **WHEN** the group has no committed offsets at all, and an unused topic has records
- **THEN** KSML stops

#### Scenario: Partition without offset
- **WHEN** the group has committed offsets, but none for partition 2 of a topic at risk
- **THEN** KSML logs a warning that names the partition and goes on

### Requirement: A read of C1 or C2 that can't finish stops the start
When a read of C1 or C2 stays at a transaction that is still open, KSML SHALL stop with a problem that the topic `has a transaction of KSML 1.x that is still open`, and SHALL say to wait `transaction.timeout.ms` with its configured value and start again. When a read makes no progress for 10 seconds, reaches the end of the shared deadline, or fails, KSML SHALL stop with a problem that names the topic, and SHALL name the ways out: raise `ksml.startupChecksTimeoutSeconds` and the startup probe together for a large topic, and, when the team is sure that no 1.x state is left, write the marker by hand for a changelog or a repartition topic with moved steps, or delete an unused topic.

#### Scenario: Open transaction
- **WHEN** a repartition topic with moved steps has an open transaction of a KSML 1.x producer that crashed
- **THEN** KSML stops and asks to wait `transaction.timeout.ms` and start again

#### Scenario: Large changelog
- **WHEN** the changelog of a moved store can't be read to the end before the deadline
- **THEN** KSML stops, and the problem names the topic, `ksml.startupChecksTimeoutSeconds`, `startupProbe.failureThreshold` and the marker by hand

### Requirement: No runner setting skips the migration checks
KSML SHALL NOT have a setting that skips C1, C2 or C3. `allowUnusedKsml1State` SHALL NOT skip them.

#### Scenario: allowUnusedKsml1State
- **WHEN** this version starts for the first time with `allowUnusedKsml1State: true`, and a repartition topic with moved steps has records after the committed offset
- **THEN** KSML stops on C2
