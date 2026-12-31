---
"@malloy-publisher/server": patch
---

A host can fence its runs with an epoch, so a worker it replaced cannot overwrite the new one's tables

A host that moves packages between workers can send `buildInstructions.fence`, an epoch it raises at each placement. It is opt-in: a run without one is unchanged, and nothing is recorded, written or echoed for it.

A fenced run is checked where a replaced worker could overwrite a newer one's work:

- **At create.** An epoch older than one a run of the package that this server still records carried answers **422 `FENCE_STALE`**. The refusal is permanent, not a 409: do not retry the same epoch.
- **At an extract's generation claim.** The check runs inside its DuckLake transaction, against the epochs its address's commits carry.
- **At an in-place write on Postgres or DuckDB**, meaning a delta or the swap of a full refresh onto the table's name. The check runs inside the write's transaction, against a `publisher_fences` table Publisher keeps in the table's schema.
- **On an older generation.** Under a fence, an instruction whose generation is older than its table's build is refused.

A write refused there fails its source with `code: fence_stale`, nothing written, not retryable. Stored tables on other warehouses have no epoch check at the write; they rely on a fresh generation per placement, and the older-generation check still applies. The run echoes its epoch in `metadata.fence`. A run with no echo was built by a server that ignored the field, so check the echo before committing a run's manifest.

The run store gains a nullable `host_fence` column (migration 0034), which 0.28.x still reads and writes past, so a rollback is safe. The API change is additive: an optional request field and a new `FENCE_STALE` reason. See [docs/host-integration.md](docs/host-integration.md#the-fence-an-epoch-per-placement).
