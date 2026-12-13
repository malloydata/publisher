---
"@malloy-publisher/server": patch
---

A compile check describes only the extracts it changes

**[fix] `compile_model`, and any what-if compile of edited text, no longer describes every hand-written or generated extract against its origin on each call.** An extract the text leaves as the load read it reuses the load's describe, so its origin is not asked again. An extract the text adds or changes is described, all at once, waiting on its origin at most 5 seconds, past which the check reports it as `extract-origin-unreachable`. Before, each call described every extract one after another, waiting up to 30 seconds on each. See [docs/extracts.md](https://github.com/malloydata/publisher/blob/main/docs/extracts.md).
