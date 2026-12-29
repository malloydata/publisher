---
"@malloy-publisher/server": patch
---

An extract's table is read, extended and copied only where it was built

When a storage destination gets another files path, store (an S3 endpoint or an Azure account), catalog database, metadata schema or `destinationSchema`, a table built before the edit is no longer looked for at the new place. Its target reports `awaiting_build`, and its queries answer the retryable 503 `STORED_TABLE_UNAVAILABLE` until another build, also where the new place's catalog lists a table of the same name. An incremental build does not add rows to it, and a chained extract does not copy it. Before, all three could go to another table, or to files that are not there. A new address of the catalog's server is no such move while a files path is set: Publisher checks that the catalog there holds the same build, and reads on.

Each build now records in its commit where it wrote its files, as a digest. Publisher keeps in its store where the tables of each published version are, without a credential, so a move made while the server was down is seen as well. A table that an earlier release built records nothing: if you moved its destination before this release bound it, run a full rebuild (`reseed`) of the extracts stored there. See [docs/extracts.md](docs/extracts.md).
