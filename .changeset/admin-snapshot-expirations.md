---
"@malloy-publisher/server": patch
---

The admin API gains `POST /api/v0/catalogs/{catalogName}/snapshot-expirations`, which takes exactly one of `olderThan` or `snapshotIds` (1 to 1000) and answers `{snapshotsExpired, expired, kept, filesDeleted}`. A list expires tagged snapshots too, so the storage a dropped extract generation held can be freed: a dropped table's files go once no surviving snapshot falls in that table's lifetime (created up to dropped), whoever committed it. It keeps the latest and every snapshot this server holds, in `kept`, and expires nothing when a holder cannot be read (`409 SNAPSHOT_HOLDERS_UNREADABLE`). `DELETE …/snapshots?olderThan=` still works, is deprecated, and answers the same body.
