---
"@malloy-publisher/server": patch
---

A version deleted while it loads answers 404, not 500

A request that names a version not yet in memory loads it first. When the version was deleted during that load, the request could answer 500, because the load failed on files that had just been removed. It now answers 404 `VERSION_NOT_FOUND`, as any later request for that version does, and 410 when the version was archived. A request for `latest` is served the new `latest`. A load that fails for any other reason still reports its own error.
