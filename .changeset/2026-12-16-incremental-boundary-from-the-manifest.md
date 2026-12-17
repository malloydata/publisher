---
"@malloy-publisher/server": minor
---

BREAKING: an incremental source's boundary comes from its committed manifest, and Publisher keeps no ledger of its own

**[breaking] A standalone run reads each `refresh="incremental"` source's boundary from the `ledger` on the newest manifest entry the package's runs committed for its table.** The per-process `incremental_ledger` in the catalog database is no longer read or written; it is left in place, dormant, for this release, so a rollback to 0.26.x finds it. The boundary is read through the same supersession as a run's other reads, so a table another `scope: "package"` version rebuilt since, with different SQL, rebuilds in full rather than taking a delta onto rows it did not write. A run whose delta committed to the table but whose manifest did not leaves the boundary where the last committed manifest put it, and the next delta reads that range again (a delta's range is idempotent). Every full rebuild stays staging and swap, so the served name holds the old table or the new one at every step. A host run that echoes `buildInstructions.ledger` is unchanged: the echo is the whole ledger, and omitting a table's entry forces it to reseed; one that echoes none now reads the `ledger` on the bound manifest's entries, where before it read the worker's own store alone, so it deltas from the manifest the host bound; a host whose bound entries carry `ledger: null` gives such a run no boundary, and each incremental source seeds on every run. **Who is affected:** standalone servers with incremental sources, and hosts that do not echo the ledger. **What to do:** a host that echoes no ledger binds manifests whose entries keep the `ledger` Publisher reported, or echoes `buildInstructions.ledger`; otherwise nothing: the first run after upgrading reads its boundary from the bound manifest, so nothing reseeds, except a source whose newest entry predates the `ledger` object (written before 0.17), which seeds once. The `reason` values `ledger_unreadable` and `ledger_unheld` are no longer counted. See [docs/upgrading-to-0.27.md](docs/upgrading-to-0.27.md#2-api-clients-and-hosts) and [docs/materialization.md](docs/materialization.md#where-the-boundary-comes-from).

## Upgrading

### API clients and hosts

| Situation | Before | After | What to do |
| --- | --- | --- | --- |
| A host run of a `refresh="incremental"` source with no `buildInstructions.ledger` | Read each boundary from the worker's own `incremental_ledger` store alone; the bound manifest's `ledger` was not read | **Breaking:** reads each boundary from the `ledger` on the bound manifest's entries; the worker keeps no store. A host that echoes nothing now deltas from the manifest it bound. A host whose bound entries carry `ledger: null` gives the run no boundary, so each incremental source seeds on every run. A bound entry with no `builtAt` is read as older than any full rebuild this server recorded (`reseededTables`), so it seeds while such a record stands | Echo `buildInstructions.ledger` ([supplying the ledger yourself](materialization.md#supplying-the-ledger-yourself)), or bind manifests whose entries keep the `ledger` and the `builtAt` Publisher reported, never `null` |
| A host run with `buildInstructions.ledger` | The whole ledger for the run | Unchanged: the whole ledger, never merged per table. Omitting a table's entry forces it to reseed, even when the bound manifest records a boundary for it | Nothing |

### Operators

| Situation | Before | After | What to do |
| --- | --- | --- | --- |
| A standalone run (no `buildInstructions`) of a `refresh="incremental"` source | Read its boundary from the per-process `incremental_ledger` in the catalog database | **Breaking:** reads it from the `ledger` on the newest manifest entry the package's runs committed for the table, through the same supersession as its other reads: a table another version rebuilt since, with different SQL, rebuilds in full rather than taking a delta | Nothing. The first run after upgrading reads the boundary from the newest committed manifest, so nothing reseeds; a source whose newest entry predates the `ledger` object (written before 0.17) seeds once |
| A run that committed its delta to the table and then failed before its manifest committed | Its boundary took force from the ledger | The boundary stays where the last committed manifest put it; the next delta reads that range again, which is safe because a delta's range is idempotent | Nothing |
| A full rebuild of an incremental table | Staging and swap; the local ledger's boundary was deleted before the rebuild started | Staging and swap, now load-bearing: the boundary in force through a rebuild is the last committed one, so the served name holds the old table or the new one at every step. Just before the swap the run records the rebuild on its own run record (`reseededTables`), so a run that swapped and then stopped before its manifest committed is followed by a full rebuild, never a delta from the older boundary | Nothing |
| The `incremental_ledger` table in the catalog database | Read and written by every incremental run; cleared when a package or version was deleted | Neither read nor written, and left in place, dormant, for this release so a server rolled back to 0.26.x finds it; a later release drops it | Nothing |
| Rolling back to 0.26.x after 0.27.0 ran incremental builds | — | Safe, but costlier: 0.26.x reads the dormant `incremental_ledger` as it left it, a boundary that lags every run 0.27.0 made. A lagging delta re-reads rows it already holds. Each incremental extension rebuilds in full once, since the ledger 0.26.x reads records none of the parent builds 0.27.0 made. On Snowflake, a merge table 0.27.0 reseeded over a repeated key can take one MERGE that rewrites rows below its range before 0.26.x's merge-key probe reseeds it | Before rolling back, plan for one full rebuild of each incremental extension; on Snowflake, check each `merge_key=` source for `mergeKeyNotUnique` on its newest entry and reseed it on 0.26.x first |

### Metrics

| Metric | After | What to do |
| --- | --- | --- |
| `publisher_materialization_incremental_step_total`, `reason` `ledger_unreadable` and `ledger_unheld` | Never counted (the ledger is retired, above); the values stay known for this release and are removed in 0.28.0 | Drop them from dashboards and alerts |

### Check before you upgrade

- **Hosts that echo no ledger.** Read the manifest you bind for each package with incremental
  sources. Entries whose `ledger` is `null` make every run seed from 0.27.0: keep the `ledger`
  Publisher reported, or echo `buildInstructions.ledger`.
- **Pre-0.17 incremental tables.** A source whose newest manifest entry carries no `ledger` object
  rebuilds once on its first run after the upgrade. To see which, read the package's bound manifest
  and look for incremental entries without `ledger`.
- **Rolling back.** Rolling back to 0.26.x is safe but costlier. 0.26.x reads the boundary 0.26.x
  last wrote, so each incremental extension rebuilds in full once. On Snowflake, find each
  `merge_key=` source whose newest manifest entry carries `mergeKeyNotUnique` and reseed it on
  0.26.x (`reseed: true`) before its next scheduled run: until then, its first MERGE can rewrite
  rows below its range.
