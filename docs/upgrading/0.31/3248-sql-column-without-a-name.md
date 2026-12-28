---
section: authors
breaking: yes
situation: A `.sql()` text with an output column that is an expression with no name of its own, so that the database's description of the text has no name for it, or not the one the model reads. An example is `COUNT(*)` with no `AS` on SQL Server
before: the version is published
after: a new publish is refused with 424 `INPUTS_REFUSED` (`load-sql-refused`). The message names the source, its file and the position of each such column. A version already published on 0.30.x keeps answering, and so does one that is placed with `strict=false`: `/status` reports `load-sql-column-unnamed` with the position of the column. Where it has no stored contract and the database's name for a column is not the one the model reads, its contract stays incomplete, so each server reads its databases again after a start. The server does not wait for that before it is ready
action: add `AS <name>` to each such expression in the text, and publish a new version
check: Before the upgrade, run 0.31.0's `--check --config <file>` and look for `load-sql-refused`. After it, call `GET /api/v0/environments/{env}/packages/{pkg}/versions/{versionId}/contract` for each version once it has answered a query. A 404 whose `missingInputs` has an entry with `handle` `sql:` and `reason` `sql_refused` is such a version, or one whose SQL the database refuses; look for `.sql(` on the connection it names.
---
