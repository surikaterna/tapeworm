---
"tapeworm_dispatcher_mdb_rmq": major
"tapeworm_persistence_store_mongodb": major
---

Upgrade the MongoDB driver to 7.10.0. Applications that pass a `Db` to the persistence store or dispatcher SDK must upgrade their own `mongodb` dependency to v7 when upgrading the package. A v6 client cannot serialize the store's commit tokens, and the dispatcher cannot decode timestamps or binary UUIDs from a v6 client. The dispatcher CLI creates its own client, so CLI users do not need to supply one.

If your dispatcher checkpoint store uses EJSON, read and write checkpoints with `BSON.EJSON` from the same `mongodb` v7 installation as the dispatcher. Existing EJSON checkpoints do not need to be rewritten. The built-in `MongoResumeTokenStore`, used by the CLI, needs no codec change.
