---
"@malloy-publisher/server": patch
---

Eval skills: the history package publishes one model file, `index.malloy`

**[change] A history package now has an `index.malloy`, which publishes only the sources the history app and the eval scripts read, and every reader asks it.** A history package built before this has no such file, so reading a set from it (`pull_set.py`) and its app fail until it is rebuilt. What to do: build the package again with `history_model.py`, then publish it under a new version. The error for a missing `index.malloy` says so too.
