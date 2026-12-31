---
"@malloy-publisher/server": patch
---

Stored tables answer for a version that also has an SQL text its database refuses

**[fix] The models over a version's stored tables are saved also when another file of the version has an SQL text that could not be read.** Before, a version that was accepted with such a file (a `connection.sql(...)` over a table that is gone, say) kept its other files, but their materialized sources answered live, and the log said that the key of a model file is not the key its save was made under. They now answer from their tables.

**[fix] A version whose compiled models were lost is compiled once, not at every restart.** Where the models were made again with other inputs than at the publish, for example after the default project of a BigQuery connection was changed, each later restart compiled the version again. Now the next restart finds what was made. A query that finds such a model gone answers 503 while the version is loaded again, and the next one answers.

**What to do:** nothing. A version that an earlier release compiled gets the first fix when it is compiled again: publish a new version, or start once with `packageLoad.rebuildCompiledModels` on.
