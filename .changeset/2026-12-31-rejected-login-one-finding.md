---
"@malloy-publisher/server": patch
---

A publish that a database's login rejection refuses says so once for the connection

- When a database rejects a connection's login, a publish is refused with one finding for that connection: that it could not sign in, how many inputs were not read, to check the connection's credentials, and what the database said. The same finding is what the package's read answers and what `/status` lists in `loadErrors` for a package that did not load for it. A reload that newly cannot read its inputs answers it too and says to reload, and the `error` of a run that goes without a file says it for that file's inputs and says to run again. Before, each table and SQL text read through the connection had its own finding, which said to restore the table or change the text. The answer is still 424 `INPUTS_REFUSED`, and the finding keeps the code of the first input it stands for. For a publish and a reload that is always `load-sql-refused` when an SQL text is among them, else `load-table-missing`; in a run's `error` it is that of the first input in the file, so either of the two. An input of that connection that failed for another reason keeps its own finding.
- A rejected login is read off the start of the database's message only, as Postgres, MySQL and SQL Server word it; other databases' words are recognized where they match and otherwise keep the findings they had. A failed check of a published version's input no longer says that the login was refused because the SQL it quotes holds words such as `token` and `expired`.

The compile routes (scope `package` and `file`) and the first load of a watched environment's package are unchanged: they still give the database's words for each problem.
