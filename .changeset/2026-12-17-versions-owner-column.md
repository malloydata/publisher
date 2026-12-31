---
"@malloy-publisher/server": patch
---

The store records who controls each version, in a new `versions.owner` column

**[new] Migration 0029, compatible with the release before.** Every version row gains an `owner`: `host:legacy` for a version a host bound to a manifest or built with an instructed run (what `host_owned` says today), `standalone` for every other. Existing rows are filled from `host_owned`, and from the manifest where `host_owned` was never filled. `host_owned` is still written beside it, so a rollback to 0.26.x opens the store and reads the same answer. A version that 0.26.x inserts after a rollback has no `owner`, and one it adopts sets `host_owned` beside `standalone`; this release reads both from `host_owned`, and corrects the `owner` at the version's next manifest write. On `/api/v0` nothing else changes: a host's bind or instructed run still adopts the version, now as `host:legacy`. **What to do:** nothing. See [docs/upgrading-to-0.27.md](docs/upgrading-to-0.27.md#3-operators).
