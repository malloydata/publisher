---
"@malloy-publisher/server": minor
---

A publish refuses a `.sql()` text with an output column that has no name

**[breaking]** Publisher finds each output column of a `.sql()` text again by its name. A new publish is now refused with 424 `INPUTS_REFUSED` (`load-sql-refused`) when an output column is an expression for which the database gives no name, or not the one the model reads. An example is `COUNT(*)` with no `AS` on SQL Server. The message names the source, its file and the column's position.

**What to do.** Add `AS <name>` to the expression in the SQL text, and publish a new version. A version that is already published keeps answering.
