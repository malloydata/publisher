---
"@malloy-publisher/server": patch
---

A stored incremental table refuses a NULL merge key, and rebuilds on any column type change

- **A NULL merge key fails the build.** A stored incremental table (`refresh="incremental"` with `merge_key=`) whose new rows hold a NULL in a merge key now fails its build, as an extract's does; before, the rows merged as if NULL were a value. The failure has the code `incremental-merge-key-null` and is not retryable: nothing is written: the stored table is left as it was, and the source answers live until a build succeeds. **What to do:** filter NULL keys out of the source, or choose a merge key that is never NULL.
- **Any column type change rebuilds in full.** On Postgres and DuckDB, a source column that changes type in any way (narrowed, or text to date) now rebuilds the table at the source's types on its next refresh, as an extract does; before, only a widening did, and other changes merged values into the old type. The log reason is `shape_mismatch`. Expect one full rebuild; nothing else to do.
