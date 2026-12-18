---
"@malloy-publisher/server": minor
---

BREAKING: a materialization delete refuses `dropTables=false` too; send no `dropTables`

**`dropTables=false` on `DELETE …/packages/{pkg}/materializations/{id}`, deprecated since 0.15.0 and accepted and ignored since, is removed.** A delete that sends `dropTables` in any value is now a 400 that deletes nothing, as `dropTables=true` and a malformed value already were; the message's fix is to omit it. A delete is record-only, as it has been since 0.15.0, so a delete without the parameter changes nothing. The `drop_tables_false` counter label goes with it. **What to do:** omit `dropTables`. See `docs/upgrading-to-0.27.md`.
