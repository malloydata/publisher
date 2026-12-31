---
"@malloy-publisher/server": patch
---

Version input checks, binding status and serving hardening (0.25.2)

**Who is affected:** servers with published versions under input contracts, hosts that push binding records or bind build manifests, and packages with `#(authorize)` gates or `#(rollup)` freshness fallbacks.

- **[fix] A standalone publish's captured contract commits with its version row.** A failed write or a crash after the publish could leave a version with no contract, and its next load captured the warehouse as it was then as the baseline, so drift since publish was not refused.
- **[fix] A host's refusal stands until a newer binding record heals it.** A load or re-check whose own check passed (an eviction's reload, say) healed a handle the host had refused, while the version still reported the generation that refused it. The timed re-check still follows only the server's own refusals.
- **[fix] A version whose contract store could not be read is re-checked on the timer.** It compiled unchecked until its next load; it is now loaded again, with the timer's backoff, until the store reads.
- **[fix] A package's binding status reports what serves.** A manifest bind whose extracts failed after its database tables bound now puts the tables before back; when it cannot, the bind is reported `bind_failed` (never live or bound) and is tried again after a transient failure. A version a host takes over is reported live only once it serves live.
- **[fix] A host's instructed run fails when the version's host-owned mark cannot be written,** rather than commit with the mark only in memory, which let a restart bind this server's own run-store tables for the host's version. A mark a manifest bind could not write is written again by the next bind.
- **[fix] Hardening of the model read under a lock.** Discovery under a lock applies to the whole `GET …/models/{path}` response, and a source locked with `#(authorize) false` is omitted with no `givens` too, as the docs describe.
- **[fix] Hardening of the join-bypass judgement.** The load's `join-bypass` warning judges hidden sources too. The security posture's gateway checklist names `includeHiddenFilesAndSources`: strip it, or allow it only for trusted callers.
- **[fix] A `#(rollup)`'s own `freshness.fallback="refuse"` is honoured on a store failure,** as `docs/materialization.md` states, and a rollup table a stored read finds missing is failed closed at once.

No setting, route or field is added. See [docs/upgrading-to-0.25.md](docs/upgrading-to-0.25.md#what-0250-and-0251-include).
