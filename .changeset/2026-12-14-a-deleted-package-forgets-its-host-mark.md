---
"@malloy-publisher/server": patch
---

A deleted package forgets that a host owned its versions

Deleting a package now forgets, in memory, that a host bound or built its versions. Before, a version published again under the same id after the package was deleted still acted host-owned until the server restarted: it skipped this server's own run store and served live, and a local run of it was refused. It now starts as a new version does, standalone until a host binds it. The timed re-check of a version's refused inputs also starts its backoff afresh, rather than at the step the deleted version had reached.
