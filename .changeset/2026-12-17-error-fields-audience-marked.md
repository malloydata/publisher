---
"@malloy-publisher/server": patch
---

Every error-body field in the API specs now carries an explicit `x-audience` mark

Both `api-doc.yaml` (v0) and `api-doc.v1.yaml` mark every property an error response can carry, in `Error` and every object it reaches (v1's per-reason `details` components included): `[host, public]` for what a customer reads to understand or act on the error (`code`/`status`, `message`, `reason`, `requestId`, compile problems, the refusing `finding` and `extract`, a field path, and `capType`, which names the cap a too-large result hit: rows, bytes, or unserializable), and `host` for operational detail (the session `pool`, `unbuiltReason`, a query's resource `cause`, a finding's `id`, `phase`, `detectedAt`, operator `detail` and `why` (for a declared contract it is Malloy's own message, which can name a warehouse table), `heldBy`, a run's `currentStatus`). A spec check now fails on any error field left unmarked. **No wire change:** Publisher answers exactly what it did. **What to do:** a gateway or router that strips `x-audience: host` fields by reading the spec now strips the newly host-marked ones from what it passes to customers; check that is what you want. v0's `capType`, which an unreleased change had marked `host`, is public again. The Audience section of each spec says so.
