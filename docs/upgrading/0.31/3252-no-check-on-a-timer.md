---
section: operators
breaking: yes
situation: You rely on Publisher finding a dropped or retyped column in a table that no query reads, or set `inputs.recheckSweepSeconds`
before: a refused version was checked again on a timer, and with `inputs.recheckSweepSeconds` set every loaded version was
after: no timer starts a check, and the setting does nothing but log a warning. A table is checked while queries or builds use it. On a database other than DuckDB and Postgres, the age of the last check starts none either, so there a table is checked beside the first query after a load or an edit of its connection, before each step of a build, and on request
action: remove the setting. To hear of a change in time on those databases, or in a table that nobody queries, call `POST …/versions/{v}/checks` with `{"mode":"refused"}` on a cadence of your own; it can start a warehouse
---
