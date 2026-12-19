---
"@malloy-publisher/server": patch
---

A table a reclaim could not drop keeps a record naming it when its version id is published again

When a publish reuses a deleted version's id, the deleted version's tables are reclaimed first. A table whose drop failed, or whose ownership mark could not be read, was then left in the warehouse with no record naming it. Its run is now kept, naming only that table, beside the new version, which never serves it: the version's next archive or delete tries the drop again. The warning that names such a table reads `Keeping a table a reclaim would drop: its ownership could not be read, so it stays owed`, or `Reclaiming a version left tables it could not drop; they are tried again` for a failed drop.
