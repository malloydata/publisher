---
"@malloy-publisher/server": minor
---

An older generation of a stored table is always refused

A build instruction whose `generation` is older than the build its table already holds now fails its source with `code: fence_stale`, whether or not the run sent `buildInstructions.fence`. Nothing is written and the source is not `retryable`. Until now a run without a fence wrote the older build over the newer one.

**What to do.** Send a generation that grows with each full build of a table. A host that restores its counter, from a backup for example, must raise it above the generation that the failure's `reason` names. The same generation sent again is still a repeat, and a table whose build stamp cannot be read refuses nothing. A server that runs its own builds needs no change.
