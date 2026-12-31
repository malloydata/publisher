---
"@malloy-publisher/server": patch
---

A publish that a database's login rejection refuses says so once for the connection

- When a database rejects a connection's login, a publish is refused with one finding for that connection: that it could not sign in, how many inputs were not read, to check the connection's credentials, and what the database said. The same finding is what the package's read answers and what `/status` lists in `loadErrors` for a package that did not load for it, and what a reload answers for inputs that it newly cannot read. Before, each table and SQL text read through the connection had its own finding, which said to restore the table or change the text. The answer is still 424 `INPUTS_REFUSED`, and the finding keeps the code of the first input it stands for (`load-table-missing` or `load-sql-refused`). An input of that connection that failed for another reason keeps its own finding.
- A rejected login is read off the start of the database's message only. A failed check of a published version's input no longer says that the login was refused because the SQL it quotes holds words such as `token` and `expired`.

The compile routes (scope `package` and `file`) and a watched environment's recompile are unchanged: they still give the database's words for each problem.
