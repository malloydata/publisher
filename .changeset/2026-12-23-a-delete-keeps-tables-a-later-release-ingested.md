---
"@malloy-publisher/server": patch
---

A delete never drops a table a later release's ingest filled

A later release can record tables it filled from an outside API, whose rows may exist nowhere else. After a rollback to this release, deleting or archiving a version, or deleting its package, now leaves such a table in place and finishes. Drop it yourself if you no longer need its rows.
