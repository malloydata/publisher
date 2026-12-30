---
"@malloy-publisher/server": patch
---

A stored table that a run takes from the bound manifest keeps its column contract

When a host built a package in several runs, a later run that took a table from the bound manifest
wrote the table's entry without its `contract`. A server that bound the new manifest then answered
every query of that table live. The entry now keeps its `contract`, so the table is served. It also
keeps its `builtFrom`, so a later standalone run rebuilds the table when the run's manifest shows that a stored table it was built from has been rebuilt.

The key checks that passed are left out of that `contract`, because the table may have been rebuilt
since the manifest was bound. So for a table with an `inline=` join to many rows, two things stay as
they were: a query that counts or sums through the join answers live, and an extension over the
table is still refused in a later run, unless the run's reference gives the table's `contract` or
the server's own run history holds the check. Build the table and its extension in one run, or send
the table's `contract` in the reference.
