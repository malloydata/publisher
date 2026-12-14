---
"@malloy-publisher/server": patch
---

The two guarded table drops decide alike

`drop-materialized-table` and `drop-storage-materialized-table` now run one set of guards. Two answers change:

- **`drop-storage-materialized-table` answers a retried drop of a failed build's table 204, not 404.** A run that failed before it committed records the tables it was writing, not a manifest entry. That record now proves the table is the package's here too, as it already did on `drop-materialized-table`, so a retry after the table is gone answers 204. A table no run record names still answers 404 `TABLE_NOT_FOUND`.
- **Either route refuses `TABLE_IN_USE` while a loaded copy is bound to the table in either kind**, a database binding (a host's manifest) or a storage destination binding (an extract generation). Each route used to check one kind. These are the same bound names every reclaim keeps.

The rule that an archived or deleted version's runs do not hold a storage-destination table is unchanged. See the routes in [api-doc.yaml](https://github.com/malloydata/publisher/blob/main/api-doc.yaml).
