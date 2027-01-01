---
"@malloy-publisher/server": patch
---

Stored tables answer for a version that also has an SQL text its database refuses

**[fix] The models over a version's stored tables are saved also when another file of the version has an SQL text that could not be read.** Before, a version that was accepted with such a file (a `connection.sql(...)` over a table that is gone, say) kept its other files, but their materialized sources answered live, and the log said that the key of a model file is not the key its save was made under. They now answer from their tables.

**[fix] A version whose compiled models were lost is compiled once, not at every restart.** Where the models were made again with other inputs than at the publish, for example after the default project of a BigQuery connection was changed, each later restart compiled the version again. Now the next restart finds what was made. A query that finds such a model gone answers 503 while the version is loaded again, and the next one answers.

**[fix] The models over a version's stored tables are saved also while a connection of one of its extracts does not open.** Before, with the origin away they could get other keys, and with the managed database away the job failed, so the sources answered live until a later bind. What was worked out for the extracts when the version was compiled is now in the version's file, and is taken from there. A start that has to compile a version with an extract does not open the extract's origin for it, where the version's contract has what the extract's query reads. Where it has not, the version is loaded once the origin opens.

**What to do:** nothing. A version that an earlier release compiled gets the first and the third fix when it is compiled again: publish a new version, or start once with `packageLoad.rebuildCompiledModels` on.
