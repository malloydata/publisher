---
"@malloy-publisher/server": minor
---

BREAKING: a bind moves both its tiers or neither

**[fix] A bind commits both tiers or neither.** A bind moves two tiers: the stored tables the models compile over, and the extract generations in a storage destination. Only a host manifest's bind put the stored tables back when its extract tier failed after them; a run's commit, a rebind from this server's store and a reload over the copy it replaces left the new stored tables serving beside the extracts from before, so a run reported not served (`step: "bind"`) was half served. A manifest clear whose extract tier failed reported the package live while its extracts stayed bound. Every bind now goes through one writer that puts the stored tables back when the extract tier fails, and a clear says live only once both tiers are. **Who is affected:** deployments whose storage destination fails a bind (a destination that cannot be read, say). **What to do:** nothing; the next run or rebind binds both tiers. See [docs/upgrading-to-0.27.md](docs/upgrading-to-0.27.md#3-operators).
