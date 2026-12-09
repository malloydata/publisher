---
"@malloy-publisher/server": patch
---

Every reader of publisher.json reads it as the load does

**[fix] A published version that declares `"materialization": { "scope": "version" }` restores its own extract generations after a restart.** One reader of `publisher.json` was reading only the deprecated root-level `scope`, so such a version could compile against generations another version built until its bind replaced them.

**[fix] A publish whose `publisher.json` is not a JSON object (an array, a number, `null`) is refused as `MANIFEST_VERSION_INVALID` with the load's message**, instead of `MANIFEST_VERSION_MISSING`.
