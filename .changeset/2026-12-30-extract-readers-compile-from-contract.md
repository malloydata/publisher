---
"@malloy-publisher/server": patch
---

The columns of an extract's target come from the version's input contract, compiled by the load worker

A file that reads an extract compiles against the columns that the extract will write. Until now those came from what the main thread had compiled of the extract's query. The load worker that makes a version's saved models now compiles the query itself, over the inputs that the version's contract holds. The columns, the saved models and their keys are the same, and no version is compiled again after the upgrade.

The main thread does the same work as before: it still compiles an extract's query to check the extract at a load and to write the texts of the files that declare one. Where a contract is known to be only a part and lacks what an extract reads, the files that read the extract are refused with that reason.
