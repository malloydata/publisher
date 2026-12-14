---
"@malloy-publisher/server": patch
---

A model that imports a gate whose given it renames no longer turns another source's missing-given 400 into a 403

**[fix] A query that leaves out a non-gate given answers that given's 400 again.** When a model imported a gated source and renamed the given its gate reads (`import { s, H is G } from 'a.malloy'`), the gate's declared name (`G`) joined the names Publisher treats as gate givens, though no caller can send it under this model. Every row-level-gated query of the model that failed to bind a given then answered the opaque 403 `ACCESS_DENIED`, even when the caller had sent every gate given and only left out a `where:` given, whose 400 names it. The gate givens are now read from the model's own given surface, once at load. A gate's own given left out still answers 403, and a caller that sends the off-surface name is still not refused an unknown given. **What to do:** nothing.
