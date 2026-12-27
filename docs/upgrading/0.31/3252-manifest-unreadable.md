---
section: operators
breaking: yes
situation: The build manifest that a version names (`manifestLocation`) cannot be read at a start or a reload, and the server has not bound it before
before: every source is answered live, but one with `freshness.fallback="refuse"` and an extract answer 409
after: a source with `freshness.fallback="refuse"`, an extract and an index query over a stored source answer 503 `PACKAGE_MANIFEST_UNAVAILABLE` with `Retry-After: 60`; every other source is answered live. The server reads the manifest again after 2 seconds, then less and less often, down to once a minute. A manifest that it bound before is used from its own record, and nothing is refused
action: retry the 503 after its `Retry-After`, and restore the manifest or the access to its storage
---
