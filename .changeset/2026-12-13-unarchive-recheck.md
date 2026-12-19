---
"@malloy-publisher/server": patch
---

An unarchived version no longer binds an extract generation a host dropped while it was archived

A destination drop (`drop-storage-materialized-table`) does not count an archived version's runs as holders, so a host may drop a generation one of them names. When the version was unarchived before its archive's background reclaim ran, it kept those runs and bound the dropped table. An unarchive now checks each table the version's runs name in a storage destination first: one that is gone is treated as not built here, so an extract on it answers 409 `SOURCE_REFUSED` (`load-table-unbuilt`) and a stored table follows its fallback, until a build replaces it. See [docs/extracts.md](https://github.com/malloydata/publisher/blob/main/docs/extracts.md).
