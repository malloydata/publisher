---
"@malloy-publisher/server": patch
---

The columns of an extract's target come from the version's input contract, compiled by the load worker

A file that reads an extract compiles against the columns that the extract will write. Until now the main thread compiled the extract's query to work them out. The load worker that makes a version's saved models now compiles it, over the inputs that the version's contract holds, so a start or a capture does less on the main thread for them. The columns, the saved models and their keys are the same, and no version is compiled again after the upgrade.

The main thread still compiles an extract's query to check the extract at a load and to write the texts of the files that declare one.
