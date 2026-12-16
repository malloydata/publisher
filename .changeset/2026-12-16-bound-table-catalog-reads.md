---
"@malloy-publisher/server": patch
---

A stored table on a managed connection with extracts binds and serves from storage again, instead of answering live

- **A bind reads a database-tier table's columns on the connection it was built on.** On a managed connection whose package declares extracts, the bind read through the package's extract-bound view of the connection, whose statements are held to the model's scope and refused Publisher's own catalog reads. Every such table read `catalog_query_failed` and answered live, silently, as it has since 0.17.2. The upstream-schema and target-container reads move to the same connection.
- **The served copy reads it where the package's SQL can.** Its queries run on the package's extract-bound view, on the storage destination's session, which reads only tables named in full, so the bind names each such table at the destination's name for it (`<destination>.main.<table>`, or its own schema), the move the view already makes of a `.table()` path. What the view admits is unchanged: a bare name, another schema, or another package's extract is still refused. A table the destination has no name for answers live (`database-table-unreadable`, `unparseable`).
- **A failed catalog read says why.** The bind's log and the "Gave up reading bound tables again" warning carry the read's redacted error and whether this server's session broker turned it away, and the `database-table-unreadable` warning quotes the error's first line.
- **A read that failed for a reason of its own is read again once, not ten times.** Only a transient failure, a timeout, or one the session broker turned away takes every retry.
