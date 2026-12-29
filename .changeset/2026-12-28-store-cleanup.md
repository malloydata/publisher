---
"@malloy-publisher/server": minor
---

The store loses its unused tables and columns, and 0.31.3 is the oldest release to roll back to

The first start of 0.32.0 drops from Publisher's store six tables and five columns that nothing reads
any more. Nothing you created is lost: environments, connections, packages, versions, contracts and runs
are kept as they are.

**[breaking] A rollback goes only to 0.31.3 or later.** Upgrade every server to 0.31.3 before you start
0.32.0, and back up the store. After that start, only 0.31.3 and later open the store. 0.31.0 to
0.31.2 refuse it with `PUBLISHER_STORE_SCHEMA_MISMATCH`, and 0.30.x and older with `PUBLISHER_STORE_TOO_NEW`.
