---
"@malloy-publisher/server": patch
---

A build run no longer compiles the package on the main thread

A materialization run is planned from what the load saved, and a load worker compiles the rest, so the server answers queries while it plans. The tables are the same, with the same names and content addresses. If the worker exits or runs out of time, the run fails before it builds anything, keeps the tables built before, and can be started again.

A run now uses the columns and types of its load, also after the schema cache is cleared, so a column that was added or retyped moves an address at the next reload and not at the next run. After a retype, a source whose SQL no longer fits fails alone and the others are built, where the whole run failed. A package with no version still builds from its files as they are now. Where a table that a version reads is missing, a run still builds the others and lists the sources that read it as refused. It fails, and names the file and the table, if the version's contract does not hold that table's columns, or if the package has no version. A version that is served without a file that does not compile still has the tables of its other files built, and the run's log now names the file that it leaves out. Simulated builds are planned as before.
