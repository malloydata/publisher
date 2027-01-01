---
"@malloy-publisher/server": patch
---

A package with many extracts no longer holds the main thread while its extracts are not planned yet

When the first plan of a package's extracts takes longer than a load waits for it (10 seconds), each read of the extracts' states planned the whole package again for every extract, so its cost grew with the square of their number. One read now plans the package twice for each connection its extracts go to, however many extracts it has. Each extract's state, and why it is refused, is as before.

**What to do:** nothing.
