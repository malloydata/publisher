---
section: clients
breaking: no
situation: (0.32.7) A connection that an `#(extract)` reads is edited to lead to another database, and a build of the extract follows
before: a build before the next query, check or reload of the version writes the other database's rows into the table named for the first one, and ends as a success. After the connection is set back, the plan can keep the other database's name until a restart
after: a run whose instructions name the table for the database before the edit answers 409 `EXTRACT_ORIGIN_CHANGED`, starts nothing, and makes the build plan again; once that plan is made, the same instructions answer 400 `BUILD_INSTRUCTIONS_INVALID`. A run that is building while the connection is edited to lead to another database fails, and writes none of that database's rows. A standalone or scheduled run makes the plan again itself and builds the new name. The plan follows a connection that is set back
action: after a 409 `EXTRACT_ORIGIN_CHANGED` or that 400, read the build plan again and instruct the address it names. If a connection that an extract reads was ever edited to lead to another database, build that extract in full once, with `reseed` or as a host's full generation, then each extract that reads it, and again when you later lead the connection back to a database that it led to before the upgrade: Publisher does not find rows that were written into the wrong table, and the next incremental run does not repair them
check: List the connections that were ever edited to lead to another host, database or project, and the extracts that read them. Build each of those extracts in full once after the upgrade, and then each extract that reads one of them. This holds also for a connection that was set back since.
---
