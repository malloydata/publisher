---
"@malloy-publisher/server": patch
---

A refusal warning says whether the refused table may be answered live

Every warning for a table Publisher refused to build (a `*-not-built` code, or `extract-refused`) now carries `neverLive`: `true` when its `freshness.fallback` is `refuse` (every extract), `false` when it may be answered live, and `null` when that is not known, because its freshness could not be resolved. So does the warning for a table a published version's plan keeps although no run can build it, because its target schema is missing, say. Before, the warning did not carry it, so a client that recorded the warning took an unknown for `false`. On a build plan, a `refusedSources` entry refused before its table was planned now carries `neverLive: true` too when its fallback is `refuse`.
