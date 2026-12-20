---
"@malloy-publisher/server": patch
---

A standalone build no longer reuses a generation after its source leaves the model and comes back

When a stored source was removed from a package and later added back unchanged, the next
standalone run no longer remembered the generations an earlier committed run had built at its
address, and could start again at generation 1. The run now mints past every generation a
committed run recorded there. Nothing to do.
