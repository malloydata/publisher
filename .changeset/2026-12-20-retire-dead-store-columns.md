---
"@malloy-publisher/server": minor
---

Four unused `publisher.db` columns are retired, ahead of their drop in 0.30.0

**[storage] Retired columns.** `packages.metadata`, `packages.manifest_path`,
`version_contracts.contracts_malloy` and `version_contracts.captured_at` held nothing any release
read: package metadata was always NULL, a package's `manifest_path` always `''` (a version's own
`manifest_path` is unaffected), a contract's `contracts.malloy` text is regenerated from the stored
contract on every read, and its capture time is inside it. 0.29.0 no longer reads or writes them,
except that `packages.manifest_path`, which is NOT NULL, is still written `''` while the store has
it. No API field changes.

**What to do.** Nothing.

**Rollback.** The columns stay in `publisher.db`, so 0.28.x opens the store and reads what it read
before. 0.29.0's schema check accepts a store without them (`RETIRED_COLUMNS`), and a package
insert leaves out `manifest_path` once it is gone, so 0.29.x is a rollback target once 0.30.0 drops
them ([#2851](https://github.com/malloydata/publisher/issues/2851)).
