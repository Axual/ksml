## MODIFIED Requirements

### Requirement: Changelog topics of KSML 1.x stores that no step uses stop the first start
On the first start of a topology with stores, KSML SHALL stop before Kafka Streams starts when the topic listing (see "Internal topics that no step uses give a warning on every start") has a topic `<application.id>-<store>-changelog` of a store with a KSML 1.x name (as in the requirements above, or the buffer store `<namespace>_pipelines_<pipeline>_via_step<n>_suppress-store` of a `suppress` without a `name:`) that the topology doesn't have. These topics hold the 1.x state when the state directory is empty. The names that KSML 1.x gave after the step SHALL only match with a namespace of the topology at the start. When KSML can't list the topics, it SHALL stop with `Could not list the topics of the cluster: <reason>`, and `allowUnusedKsml1State` SHALL NOT let the start go on.

#### Scenario: Empty state directory with a 1.x changelog topic
- **WHEN** this version starts for the first time on an empty state directory, a `count` that had no store in KSML 1.x still has none, and the topic `<application.id>-KSTREAM-AGGREGATE-STATE-STORE-0000000001-changelog` exists
- **THEN** KSML stops, and the error names the store and the topic, and asks to set `store: { name: KSTREAM-AGGREGATE-STATE-STORE-0000000001, type: ... }` on the step to keep the data, or `allowUnusedKsml1State: true` to start the store empty

#### Scenario: Store pinned to the name of the 1.x changelog topic
- **WHEN** this version starts for the first time on an empty state directory, and the `count` sets `store: { name: KSTREAM-AGGREGATE-STATE-STORE-0000000001, type: keyValue }`
- **THEN** the start goes on, and Kafka Streams restores the store from the changelog topic

#### Scenario: Buffer store of a 1.x suppress
- **WHEN** this version starts for the first time on an empty state directory, a `suppress` at step 4 of pipeline `windowed` has no `name:`, and the topic `<application.id>-myapp_pipelines_windowed_via_step4_suppress-store-changelog` exists
- **THEN** KSML stops, and the error asks to set `name: pipelines_windowed_via_step4_suppress` on the suppress step to keep the data, or `allowUnusedKsml1State: true` to start it empty

#### Scenario: 1.x names of another application
- **WHEN** this version of application `orders` starts for the first time, and the topic `orders-v2-myapp_step2-subscription-store-changelog` of application `orders-v2` exists
- **THEN** the start goes on, because `v2-myapp_step2-subscription-store` doesn't start with a namespace of the topology, and KSML warns about the topic as below

#### Scenario: Topics can't be listed
- **WHEN** this version starts for the first time, the topology has stores, and listing the topics fails, for example after a timeout
- **THEN** KSML stops with `Could not list the topics of the cluster: <reason>`, and the error doesn't name `allowUnusedKsml1State`

#### Scenario: Topics can't be listed with allowUnusedKsml1State
- **WHEN** this version starts for the first time with `allowUnusedKsml1State: true`, and listing the topics fails
- **THEN** KSML stops

### Requirement: Internal topics that no step uses give a warning on every start
On every start of every application, also one without stores or internal topics, and also after the first start, KSML SHALL list the topics of the cluster before the startup checks, within the shared deadline of the startup checks (see the `migration-checks` specification). When KSML can't list the topics, it SHALL stop with `Could not list the topics of the cluster: <reason>`. On every start that the check doesn't stop, KSML SHALL log one warning that names every topic that starts with `<application.id>-`, ends with `-changelog`, `-repartition`, `-subscription-registration-topic` or `-subscription-response-topic`, and that the topology doesn't create. Until the state topic has the marker of the migration, an unused repartition or subscription topic with records after the committed offset of the group SHALL stop the start (C2 of the `migration-checks` specification). Otherwise it SHALL only give this warning.

#### Scenario: 1.x repartition and subscription topics
- **WHEN** this version starts, and the topics `<application.id>-myapp_step2-repartition` and `<application.id>-myapp_step4-subscription-registration-topic` of KSML 1.x exist without records after the committed offset
- **THEN** the start goes on, and KSML warns that no step uses them

#### Scenario: 1.x repartition topic with records
- **WHEN** this version starts, and the topic `<application.id>-myapp_step2-repartition` of KSML 1.x has records after the committed offset of the group
- **THEN** KSML stops, and the error names the topic and its lag

#### Scenario: Renamed pipeline
- **WHEN** this version starts after the first start, and the pipeline of a `reduce` without a store was renamed from `reduced` to `reduced2`
- **THEN** the start goes on, and KSML warns that no step uses `<application.id>-myapp_reduced_reduce-changelog`

#### Scenario: Topics can't be listed after the first start
- **WHEN** this version starts after the first start, and listing the topics fails
- **THEN** KSML stops with `Could not list the topics of the cluster: <reason>`

#### Scenario: Application without stores
- **WHEN** an application without stores and internal topics starts
- **THEN** KSML lists the topics

### Requirement: Too long internal topic names stop the start
Before Kafka Streams starts, the runner SHALL check that every internal topic name, with the application id, the Kafka Streams suffix and the prefix of the configured Axual topic pattern, has at most 249 characters. The state topic `<application.id>-ksml-state` SHALL be part of this check for every application. When a name is longer, the runner SHALL stop with an error that names the full topic name and its origin: the pipeline and the step, or the state topic of KSML. KSML SHALL NOT shorten or hash generated names.

#### Scenario: Name too long with the Axual topic prefix
- **WHEN** `axual.topic.pattern` adds a prefix, and a foreign-key join's subscription registration topic with that prefix is longer than 249 characters
- **THEN** the runner stops before Kafka Streams starts, with an error that names the pipeline, the step and the full topic name

#### Scenario: State topic name too long
- **WHEN** an application without internal topics has an application id that makes `<application.id>-ksml-state` with the prefix longer than 249 characters
- **THEN** the runner stops before Kafka Streams starts, with an error that names the full topic name and the state topic of KSML

#### Scenario: Names that fit
- **WHEN** every internal topic name with the prefix has at most 249 characters
- **THEN** the runner starts, and the names are not shortened
