## MODIFIED Requirements

### Requirement: A Protobuf type names a message of a local schema
A Protobuf key or value type SHALL name a message, not a file. At startup KSML SHALL read all `.proto` files and `.desc` descriptor sets of the schema directory and its sub-folders once, following symbolic links, skipping files and folders whose name starts with a dot, reading each real file once, and skipping a link loop with a warning. An `import` path SHALL start at the schema directory. KSML SHALL find the message in two steps: first the name as a full name that is not also the end of another full name, then the name as the end of exactly one full name, cut at a dot. A name with a leading dot SHALL be a full name only. A nested message SHALL be found like any other message. Messages of the package `google.protobuf` SHALL NOT be found by a name. KSML SHALL stop at startup, with an error that says so, when a Protobuf type has no message name, when the name fits more than one message (the error lists each message with its file and proposes a longer name), when the name is only the name of a file, and when two files declare the same full name. A `.proto` file that does not parse SHALL be left out with a warning, and a name that is not the full name of a read message SHALL then stop KSML. A proto2 group or an `edition` line in a `.proto` file, and a descriptor set with an Edition, SHALL stop KSML with an error that names the file. A descriptor set SHALL win over a `.proto` file with the same path.

#### Scenario: Type with a message name
- **WHEN** a stream has `valueType: protobuf:shop.SensorData` and a file of the schema directory declares the message `SensorData` in `package shop;`
- **THEN** KSML reads and writes the values of the stream with that message

#### Scenario: Short name
- **WHEN** a stream has `valueType: protobuf:Order`, and only `shop.Order` ends with `Order`
- **THEN** KSML uses `shop.Order`

#### Scenario: Ambiguous name
- **WHEN** a stream has `valueType: protobuf:Order`, and `anything.proto` declares `shop.Order` and `order_v2.proto` declares `shop.v2.Order`
- **THEN** KSML stops at startup with `Protobuf schema 'Order' is ambiguous: shop.Order (anything.proto), shop.v2.Order (order_v2.proto). Use a longer name, for example 'shop.Order' or 'v2.Order'.`

#### Scenario: File name
- **WHEN** a stream has `valueType: protobuf:order_v2` and no message has that name
- **THEN** KSML stops at startup with an error that says `order_v2` is the name of a file

#### Scenario: ConfigMap mount
- **WHEN** the schema directory is a Kubernetes ConfigMap mount, with the files in a hidden folder and links to them
- **THEN** KSML reads each file once and finds its messages

#### Scenario: Type without a message name
- **WHEN** a stream has `valueType: protobuf`
- **THEN** KSML stops at startup with an error that says the notation has no Protobuf message for the value type, and to name a message from a `.proto` file in the schema directory
