---
section: clients
breaking: yes
situation: A build instruction with no `fence` whose `generation` is older than the build its table holds
before: the older build is written over the newer one
after: the source fails with `code: fence_stale`, not `retryable`, and nothing is written; the same generation is still a repeat
action: Send a generation that grows with each full build. A host that restores its counter, or takes over a table a standalone run built, must raise it above the generation in the failure's `reason`
check: Check that your generations only grow for each stored table, also after a restore of the host's own database, and start above the build of a table that a standalone run built.
---
