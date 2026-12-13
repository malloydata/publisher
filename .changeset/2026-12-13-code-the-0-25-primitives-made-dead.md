---
"@malloy-publisher/server": minor
"@malloy-publisher/sdk": minor
"@malloy-publisher/cli": minor
---

Code the 0.25 primitives made dead is deleted, with three removals a client can notice

**[breaking] `ManifestEntry.error` is removed.** It was deprecated in 0.0.247 for one cycle. A run no longer writes a failed or refused source into `entries`: the source has no entry, and is reported only in `BuildManifest.failures`. An entry carrying `error` that a run before 0.25.0 stored in `publisher.db` is dropped when the run is read back, so it is never served or reused as a fresh table. A standalone `manifestLocation` file hand-exported from a run before 0.25.0 that still carries `error` entries is no longer filtered when it is bound. **What to do:** read a source's failure from `failures`, and export such a file again from a 0.25.0 run.

**[breaking] An extract's manifest entry is read by `destination` alone.** 0.19.0 renamed its `storageDestinationName` to `destination` and promised the old name would stop being read in the next release. An entry that names its place only as `storageDestinationName` is no longer bound: its readers answer `409 SOURCE_REFUSED` with `load-table-unbuilt`. **What to do:** send `destination`.

**[breaking] A standalone table built before 0.14 is no longer moved to its readable name.** A table named `<source>__p<8 hex>`, or a persisted query's `<package>__<file>__<query>_query__p<8 hex>`, keeps its name and is rebuilt in place; nothing is renamed or reclaimed, and there is no supported move to the readable name. **What to do:** nothing. Do not drop such a table by hand: the source then answers live until a forced build, and that build recreates the table under its old name.

Also in this change:

- An extract that declares a window and no `freshness.max=`, or whose host tightened its max, reads `awaiting_build` in `serveVerdicts` and the materialization summary once past its bound, as its readers are answered (`409 SOURCE_REFUSED`, `load-table-expired`). Before, it read `serves`.
- A stored table several sources share is held to the strictest of their declarations when the manifest binds: the smallest `freshness.max=` and `refuse` over `live`, as a standalone run already stamped it.
- The stored-read drift trigger recognizes a missing table or column on every dialect the input re-check does (MySQL, SQL Server, Databricks and Trino included).
- A `BuildInstructions.ledger` entry with an empty or non-string `storageDestinationName` answers `400 BUILD_INSTRUCTIONS_INVALID`, as any value of that retired field does, where it was dropped as malformed.
- A `PATCH` of a versioned package that echoes a non-empty `storageServeBindings` answers `400`; an empty list is still ignored.
- The SDK and CLI no longer read the `SCHEDULER` and `ON_DEMAND` trigger spellings servers before 0.15 wrote; the SDK no longer marks a measure with the retired `#(preaggregate)` or `#@ preaggregate` as a rollup.
- Unchanged on the wire: an extract that cannot answer still answers `409 SOURCE_REFUSED` with the same finding codes, `extract` and `detail.legacyReason`, now as the one `SourceRefusedError`.
