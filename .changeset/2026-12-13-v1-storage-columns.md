---
"@malloy-publisher/server": patch
---

The store keeps what the v1 API needs: a version's order and lineage, a run's control fields, and connections' settings with their secrets apart

**[new] Four migrations, each compatible with the release before.** Every version records a `seq` (its place in the package's order: a publish takes the highest plus one), its `origin`, the version it was made from and whether it is `pinned`; existing versions are numbered in the order they were made (0025, 0026). A run's `trigger`, `mode` and `scope` are columns, backfilled from its metadata, which still carries them (0027). Connections and storage destinations keep storage-owned `settings` with no secret inside, and their secrets in a new `secrets` table, written beside the `config` the release before reads (0028); a delete takes the secret with it. Secrets are stored as text until encryption arrives. Nothing reads the new columns yet, and v0 answers as before. **What to do:** nothing; a rollback to the release before opens the store.
