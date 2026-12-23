---
"@malloy-publisher/server": patch
---

A delete never drops a table a later release's ingest filled

A later release can record tables it filled from an outside API, whose rows may exist nowhere else. After a rollback to this release, deleting or archiving a version, or deleting its package, now leaves such a table in place and finishes. Only the table and its rows are kept, so if you no longer need them, drop it with the admin API's `DELETE /api/v0/catalogs/{catalog}/schemas/{schema}/tables/{table}`.
