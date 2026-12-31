---
"@malloy-publisher/server": patch
---

A materialization run's `metadata.trigger`, `mode`, `scope` and `versionId` are answered from the run's own columns

The answers are the same as before. The copies in the stored metadata are still written, so 0.32.x answers the runs of this release after a rollback.
