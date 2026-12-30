---
"@malloy-publisher/server": minor
---

An environment no longer has `syncs`

**[breaking] The environment field `syncs` is gone, and the stored syncs and their secrets are deleted at the first start.** No sync ever pulled a row. A server whose `publisher.config.json` carries `syncs` does not become ready, and a write that carries it, on an environment, a connection or a storage destination, answers 400. The admin API no longer refuses a write to a schema because a sync is named for it; a storage destination's schema is refused as before.

**What to do.** Remove `syncs` from the settings file and from every write. A rollback goes to 0.32.x with the same `store.secretsKey`, and does not bring the deleted syncs back. A sync written while 0.32.x runs is deleted when 0.33.0 opens the store again.
