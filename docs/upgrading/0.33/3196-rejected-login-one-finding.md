---
section: clients
breaking: no
situation: A publish or a reload that is refused (424 `INPUTS_REFUSED`), or a run that goes without a file, because the database rejected a connection's login
before: one finding for each table and SQL text read through the connection, with the code `load-table-missing` or `load-sql-refused`, saying to restore the table or to change the text. A run's `error` said the same of each input of the file
after: one finding for the connection, `Connection <name> could not sign in to its database, which rejected its login.` Its `why` says how many inputs were not read, to check the connection's credentials and then to publish again, to reload the package or to run again, and what the database said. Its `cause` is `connection`, its `detail` names the connection and no table, and its code is that of the first input it stands for: for a publish and a reload always `load-sql-refused` when an SQL text is among them, else `load-table-missing`. A run's `error` says it once for the file, with the code of the first input in the file, so either of the two. An input of the connection that failed for another reason keeps its own finding
action: a host that counted the findings, or read a table from each one's `detail`, gets one for the connection. Correct the connection's credentials, then publish again, reload the package or run again, as the finding says
---
