---
"@malloy-publisher/server": patch
---

An `#(extract)` is built only from the database that its table is named for

An extract's table is named for the database that its connection leads to. After an edit that led the connection to another database, the build plan kept the old name until the next query, check or reload of the version. A build in that time wrote the other database's rows into the table named for the first one, and ended as a success. A run beside the edit that was reported as failed could have written such rows too. After an edit that set the connection back, the plan could keep the other database's name until a restart.

Now no build writes one database's rows under the name of another:

- A run whose instructions name a table for the database before the edit is refused as it is created, with 409 `EXTRACT_ORIGIN_CHANGED`. No run starts, and Publisher makes the build plan again: read it, and instruct the address it names.
- A run that is building while the connection is edited to lead to another database fails, and writes none of that database's rows, also when the connection is set back before the run ends.
- A standalone or scheduled run makes the plan again itself, and then builds the table of the database that the connection leads to now.
- The plan follows a connection that is set back. An edit that keeps the database, such as a new password, changes nothing.

After a 409 `EXTRACT_ORIGIN_CHANGED`, a 400 `BUILD_INSTRUCTIONS_INVALID` for the same instructions once the plan is made again, or a run that failed with `extract-origin-changed`, a host reads the build plan again and instructs the address it names.

**What to do.** Publisher does not find rows that an earlier release wrote into the wrong table, and goes on answering from them. If a connection that an extract reads was ever edited to lead to another database, build that extract in full once, whether the builds beside the edit succeeded or failed: a standalone run with `reseed`, or a host's next generation as a full one. Then build in full each extract that reads that one. Do the same again when you later lead the connection back to a database that it led to before the upgrade. The next incremental run does not repair an incremental extract: the other database's rows stay in its table, and rows older than its watermark are never read. Until you upgrade, restart the server after each edit that leads such a connection to another database, or back, and before the next build.
