---
section: clients
breaking: no
situation: A publish or a reload that is refused (424 `INPUTS_REFUSED`) because the database rejected a connection's login
before: one finding for each table and SQL text read through the connection, with the code `load-table-missing` or `load-sql-refused`, saying to restore the table or to change the text
after: one finding for the connection, `Connection <name> could not sign in to its database, which rejected its login.` Its `why` says how many inputs were not read, to check the connection's credentials, and what the database said. Its `cause` is `connection`, its `detail` names the connection and no table, and its code is that of the first input it stands for. An input of the connection that failed for another reason keeps its own finding
action: a host that counted the findings, or read a table from each one's `detail`, gets one for the connection. Correct the connection's credentials and publish again
---
