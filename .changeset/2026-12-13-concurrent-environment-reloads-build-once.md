---
"@malloy-publisher/server": patch
---

Concurrent reloads of one environment build it once

**[fix] `GET …/environments/{env}?reload=true` sent several times at once rebuilt the environment once per request, at the same time.** Each request that waited on the environment's lock replaced it with a new one, so the waiters ran together: each re-read the config, synced the connections and built the environment, leaving the extra environments' connection pools behind. Every load and reload of one environment now queues on one lock, and a reload that arrives while one is in flight shares its answer. **What to do:** nothing.
