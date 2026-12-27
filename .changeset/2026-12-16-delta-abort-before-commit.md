---
"@malloy-publisher/server": patch
---

A cancelled run no longer commits an incremental delta it had not started

**[fix] A cancelled run no longer commits an incremental delta on Snowflake that it had not started.** A run cancelled, or its package deleted, while an incremental source's delta was being planned or probed went on to run the delta's script on Snowflake, which commits it and advances the source's boundary; on the other warehouses the script already checked the cancel first. Every warehouse now checks it right before the delta's script, as a full build does before its swap, so the run stops with the table and its recorded boundary unchanged and settles `CANCELLED`. A cancel that lands while a Snowflake delta's script is running still lets that script finish (docs/materialization.md, "Cancelling a run"). **What to do:** nothing.
