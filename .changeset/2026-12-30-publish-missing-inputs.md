---
"@malloy-publisher/server": patch
---

A publish lists the inputs that it could not read

The answer to a publish that could not read some of the package's inputs has the list `missingInputs`: for each input its `connectionName`, its `handle` and a `reason` (`table_unreadable`, `sql_refused` or `not_finished`). It is the list that the version's contract route already answers. A connection that could not be opened is in both lists now, with the handle `connection:`, and an input whose database was not reached has the reason `not_finished`. So a host no longer has to ask that route, or to read the text of a warning, to learn which tables are in the way. The list is absent when every input was read, and it is not on a dry run, a reload or a read of the package. A strict publish is refused as before.
