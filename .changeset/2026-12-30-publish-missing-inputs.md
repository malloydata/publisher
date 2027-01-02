---
"@malloy-publisher/server": patch
---

A publish lists the inputs that it could not read

The answer to a publish that could not read some of the package's inputs has the list `missingInputs`: for each input its `connectionName`, its `handle` and a `reason` (`table_unreadable`, `sql_refused` or `not_finished`). It is the list that the version's contract route already answers, so a host no longer has to ask that route, or to read the text of a warning, to learn which tables are in the way. The list is absent when every input was read, and it is not on a dry run, a reload or a read of the package. A strict publish is refused as before.

Three answers change for a reader that has them already:

- The contract route's list, and the new one, name a connection that could not be opened, or is no longer configured: `handle` is `connection:` and `reason` is `not_finished`. Before, the contract route's list was empty for it. The entry can stay after the connection has opened, until a capture that reads more is taken: when its database then refuses what the version reads, the list goes on naming the connection. The warning `load-contract-absent` comes with such a publish too, and a reload with `strict=true` names the connection in its findings.
- In the contract route's list, an input whose database was not reached has the reason `not_finished`. It was `table_unreadable` for a table and `sql_refused` for an SQL text.
- For the same input, the finding of a reload with `strict=true` has the code `load-check-incomplete`. It was `load-table-missing` for a table and `load-sql-refused` for an SQL text. The status, the `reason` of the answer and the finding's severity are as before, and so is what a query answers.
