---
"@malloy-publisher/server": minor
---

A stored table says which build wrote it

**[breaking]** Every stored table's ownership mark (its comment, or a BigQuery table's description) now carries the build that wrote it: `build=<address, 12 characters>:<generation>`, with `:r` for a full rebuild of an incremental table. It is written on the staging table before the swap, so the swap's rename carries it, and with the mark after every build, a delta included. Publisher reads it to tell a re-sent instruction from a new build, and a delta's boundary from a table rebuilt since. **Rolling back:** 0.27.x reads a mark that carries a stamp as no mark, so a table at an author's `name=` is then this package's only by its run records, and a caller's drop cannot prove the table is the package's. 0.28.0 is a release you do not roll back from (a cold rebuild); see `docs/upgrading-to-0.28.md`.
