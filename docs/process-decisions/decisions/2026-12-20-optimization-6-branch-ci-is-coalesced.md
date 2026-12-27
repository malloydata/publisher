---
date: 2026-12-20
---

2026-12-20, optimization 6: branch CI is coalesced: one run per tip covers every merge since the
last run, a running run is never cancelled, and every merge is covered by a run. On red the
watcher bisects the covered merges (the one touching the failing spec first, then oldest first)
and starts the fix-forward window only once the culprit is named.
