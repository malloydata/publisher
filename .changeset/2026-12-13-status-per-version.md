---
"@malloy-publisher/server": minor
---

`/status` says why each version is not loaded, and which version a load or a failure is of

**Why a version is not loaded.** A published version's entry with `loaded: false` now carries `notLoadedReason` (`not_requested`, `memory_unloaded`, `load_failed`, `bind_failed` or `archived`) and `notLoadedMessage`, and `GET …/packages/{packageName}/status` carries the same. A version whose load fails (its files missing, a model that no longer compiles, `VERSION_LOAD_REFUSED`, a load that ran out of time) used to read exactly like one held and not loaded yet; it now reads `load_failed`, with the error. `not_requested` and `memory_unloaded` load on the next request; after `load_failed` or `bind_failed` the last attempt failed, a request (sent with backoff) tries again, and the reason clears when one succeeds; `archived` does not load. A failure that may pass on its own (memory back-pressure, a transient database error, a timeout, a fetch that is backed off) records nothing.

**[breaking] A version's `status.loading` is its own.** Publishing or loading one version no longer marks every other version of the package `loading`. A version reports `loading` for a load of itself (its publish included, once the publish has named it) or of the whole package. A package without versions is unchanged.

**[breaking] A version's rebind or bind failure is its own `loadErrors` entry, with `versionId`.** It used to be merged into the package's one stale entry, naming the version only in the message, and dropped once the version's copy was gone. It is now one entry per version, and it stays, without `stale`, after the version stops serving, until the version loads or binds again.

**Where the list may be incomplete.** `versionsUnread` names an environment whose version rows have not been read since it started, or a package whose rows' last re-read failed: a version missing from `environments` there is unknown, not deleted. An entry that throws while it is built is listed with `describeError` instead of being left out.

**Who is affected:** a host that reads `status.loading` on a version entry, or joins `loadErrors` to versions by parsing `message`. **What to do:** read `loading` per version, and `loadErrors[].versionId`. See [docs/package-versions.md](https://github.com/malloydata/publisher/blob/main/docs/package-versions.md).
