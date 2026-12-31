---
"@malloy-publisher/server": patch
---

An interrupted run resumed at load keeps its resume mark when a reclaim runs at the same time

An interrupted run resumed at load no longer loses its resume mark (`resumedBy` or `resumeSkipped`) when a reclaim of swept runs runs at the same time.
