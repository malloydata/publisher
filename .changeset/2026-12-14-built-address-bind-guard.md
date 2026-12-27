---
"@malloy-publisher/server": patch
---

A stored table binds only under the address it was built at

**[fix] A manifest entry filed under another content address than the one its table was built at is no longer served.** Malloy substitutes a stored table by its address alone, and a bind checked an entry's address against the build plan, its connection and its columns, but not which address its table was built at. A host that filed the table built for a source's pre-edit definition (after a filter edit, with the same columns) under the source's new address had its old rows served as current, by the stored source and by a `#@ persist` query's leg alike. From 0.26.0:

- Every build writes `builtAddress` on its manifest entry: the content address (`sourceEntityId`) the table was built at. A stored source's, a persisted view's or query's and a rollup's entry carry it. An extract's entry does not: its generation is already matched to its address by `extract.address`.
- Every bind (a run's commit, a manifest bind, a reload, a restart) declines an entry whose `builtAddress` is not its `sourceEntityId`. The source is unbound and follows its declared fallback (live, or `409 SOURCE_REFUSED` under `freshness.fallback=refuse`), the decline is logged, and it is counted on `publisher_served_copy_bind_total` with the new decline reason `address_moved`.
- A build reads no upstream filed under another address either. A `referenceManifest` entry whose `builtAddress` (echoed from the upstream's entry) is not its `sourceEntityId` neither seeds the run's builds nor is carried onto its manifest, and neither the bound manifest nor this worker's store stands in for it; it is logged with reason `address_moved`, and a build that reads it fails as one whose upstream is missing. A bound manifest entry whose `builtAddress` is not its key never seeds a build. A `builtAddress` on a reference that is not a string (or `null`) is a 400.
- An entry or reference without `builtAddress`, written before 0.26.0, behaves as before.

**What to do:** a host that stores and echoes manifest entries keeps `builtAddress` as written and echoes it unchanged, on its entries and on the references it sends a build, and never files an entry under another `sourceEntityId`. See [docs/materialization.md](https://github.com/malloydata/publisher/blob/main/docs/materialization.md#the-column-contract-and-what-a-bind-checks) and [docs/upgrading-to-0.26.md](https://github.com/malloydata/publisher/blob/main/docs/upgrading-to-0.26.md).
