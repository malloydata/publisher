---
"@malloy-publisher/server": patch
---

A build run no longer compiles the package on the main thread

A materialization run is planned from what the load saved, and a load worker compiles the rest, so the server answers queries while it plans. The tables keep their names and content addresses. One case is new: a stored table that reads another stored source, where an `#(extract)` is declared in the file of either one, was left out of the run with only a log line, and is now built. If the worker exits or runs out of time, the run fails before it builds anything, keeps the tables built before, and can be started again.

A run now uses the columns and types of its load, also after the schema cache is cleared. So where a package has no version, a column that was added or retyped moves an address at the next reload and not at the next run. A published version's types come from its input contract, as before. After a retype, a source whose SQL no longer fits fails alone and the others are built, where the whole run failed. A run of a published version no longer builds a model file that was edited by hand under `publisher_data/`: it builds what was published, or fails and says that the files changed. A package with no version still builds from its files as they are now. Where a table that a version reads is missing, a run still builds the others and lists the sources that read it as refused. It fails, and names the file and the table, if the version's contract does not hold that table's columns, or if the package has no version. A version that is served without a file that does not compile still has the tables of its other files built, and the run's log now names the file that it leaves out.
