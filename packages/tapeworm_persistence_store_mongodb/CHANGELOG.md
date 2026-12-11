# tapeworm_persistence_store_mongodb

## 4.0.0

### Major Changes

- 00d4861: Upgrade the MongoDB driver to 7.10.0. Applications that pass a `Db` to the persistence store or dispatcher SDK must upgrade their own `mongodb` dependency to v7 when upgrading the package. A v6 client cannot serialize the store's commit tokens, and the dispatcher cannot decode timestamps or binary UUIDs from a v6 client. The dispatcher CLI creates its own client, so CLI users do not need to supply one.

  If your dispatcher checkpoint store uses EJSON, read and write checkpoints with `BSON.EJSON` from the same `mongodb` v7 installation as the dispatcher. Existing EJSON checkpoints do not need to be rewritten. The built-in `MongoResumeTokenStore`, used by the CLI, needs no codec change.

## 3.1.0

### Minor Changes

- 855c605: Convert monorepo to TypeScript with full type definitions

  - Convert all packages from JavaScript to TypeScript with complete type annotations
  - Add shared type system (IBaseEvent, ICommit, ISnapshot, IPersistencePartition)
  - Migrate all test suites to vitest
  - Add CJS backward-compatibility shims to preserve existing require() API
  - Fix \_partitions initialization bug and indexeddb loadSnapshot error handler

### Patch Changes

- Upgrade packages to fix vulnerabilities.
- 9e6d52f: Add MongoDB-to-RabbitMQ commit dispatcher with oplog-based change stream tailing.

  MongoDB store: adds UUID v7 .token field to persisted commits for dispatcher resume fallback.
  Dispatcher: new package providing at-least-once delivery of tapeworm commits to a RabbitMQ fanout exchange, with two-level resume strategy (change stream token + UUID v7 .token cursor).

- Updated dependencies
- Updated dependencies [855c605]
  - tapeworm@0.6.0
