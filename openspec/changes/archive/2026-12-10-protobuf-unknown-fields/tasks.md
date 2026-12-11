## 1. Unknown fields

- [x] 1.1 Keep unknown fields in `@unknown`, name the message in `@descriptor`, and strip both for other targets
- [x] 1.2 Write the unknown fields back for the same message
- [x] 1.3 Warn and count when a Python function drops them

## 2. Writer schema check

- [x] 2.1 Compare the producer's message with the local message
- [x] 2.2 Check each schema id once, with `fail` and `warn`, and count differences and newer schemas

## 3. Tests and docs

- [x] 3.1 Unit tests, and remove the gap markers of the conformance suite
- [x] 3.2 Describe the behaviour in the reference, the metrics, the migration guide and the release notes
