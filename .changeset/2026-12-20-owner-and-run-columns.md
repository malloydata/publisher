---
"@malloy-publisher/server": patch
---

A version's owner and a run's control fields are read from their own `publisher.db` columns

**[storage] Owner and run columns.** 0.29.0 reads who owns a version from `versions.owner` alone,
and a run's `trigger`, `mode` and `scope` from their `materializations` columns. It no longer reads
`versions.host_owned` or the copies of those fields inside a run's `metadata`, though it still
writes both, so 0.28.x, which reads them, still serves a store 0.29.0 wrote. On its first boot,
the `owner_and_run_columns` migration gives an owner to any version a release before 0.27.0 left
without one, as 0.28.x read it, and fills a run's empty control column from its metadata. Nothing
to do: rollback to 0.28.x keeps working. 0.30.0 stops writing the old copies, and a later release
drops `host_owned` ([#2852](https://github.com/malloydata/publisher/issues/2852)).
