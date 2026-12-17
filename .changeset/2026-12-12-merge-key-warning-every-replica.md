---
"@malloy-publisher/server": patch
---

An incremental merge-key warning shows on every replica and survives a restart

**What you will notice:** the `incremental-merge-key-not-unique` package warning, which names an incremental source whose `merge_key=` is not unique, now shows on every replica that serves the package version, and after a restart. It was held in the memory of the server that ran the build, so with several replicas it appeared on only some reads, and a restart cleared it. It is now read from the bound manifest's `mergeKeyNotUnique`: a run that does not build the source carries the field, and a run whose check finds the key held clears it. The warning's code, wording and shape are unchanged. `incremental-check-failed` is still held in the building server's memory.

**What to do:** nothing. A host that stores and serves manifests keeps `mergeKeyNotUnique` and `lateRows` exactly as Publisher wrote them, or the warning is absent wherever it binds them. In the v1 spec neither is read-only, so a v1 external manifest carries both. See [docs/materialization.md](https://github.com/malloydata/publisher/blob/main/docs/materialization.md).
