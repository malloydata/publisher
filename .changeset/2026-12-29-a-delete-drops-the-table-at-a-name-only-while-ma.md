---
"@malloy-publisher/server": patch
---

A delete drops the table at an author's `name=` only while it carries the package's mark

**[fix] Deleting or archiving keeps a table at an author's `name=` unless it is marked as the package's.** Publisher marks each table it builds in a database with a comment that names the package and the table's place. Deleting a package, a version or an environment, and archiving a version, drop the table at a `name=` only when that mark is on it and names the place it is in. Any other table there is kept and logged (`guard: "not_marked"`), and the delete still succeeds. So is a backup copy a crash left beside a name that is gone, unless it carries the package's mark. If the mark cannot be read, the table is kept and the delete answers 503 `DELETE_INCOMPLETE`, to be sent again. Tables Publisher named itself are dropped as before.

**What to do:** nothing in most cases. A table at a `name=` stays behind after a delete when it was last built before 0.16.0 (or before 0.13.0 under its source's plain name), when its comment was edited or removed, when it was renamed, moved or restored, or when it is on Presto, which has no such comment. Drop such a table in the database once nothing needs it; the log names it. This closes [#3205](https://github.com/malloydata/publisher/issues/3205). See [Whose table it is](https://github.com/malloydata/publisher/blob/main/docs/materialization.md#whose-table-it-is).
