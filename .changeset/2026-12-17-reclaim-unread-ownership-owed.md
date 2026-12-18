---
"@malloy-publisher/server": patch
---

A reclaim that cannot read a table's ownership mark keeps the table owed instead of dropping it

A version's reclaim (an archive, a version or package delete) reads each table's ownership mark before it drops the table, so it never drops a table another package has built and marked since. When that read was refused or failed (a session broker turning the read away, a transient warehouse error), 0.26.x read it as "no other mark" and dropped the table. Now the table is left, and owed: its run stays, naming it, and the reclaim tries it again after the package's next build commits and at the next startup. The same holds for a table whose drop failed, which 0.26.x named in a warning and then forgot, leaving it in the warehouse with no record naming it.

A build's ownership mark is no longer written when the read of where the table is failed: 0.26.x wrote a mark naming no location, which replaced a mark that named it and proves nothing to a caller's drop. The table stays this package's by its run's records. See [docs/upgrading-to-0.27.md](../docs/upgrading-to-0.27.md#3-operators).
