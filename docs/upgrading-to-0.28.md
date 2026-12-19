<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.28

0.28.0 is a breaking minor. This guide lists every change by who has to act:

1. [Package authors](#1-package-authors-models): what a model now builds, refuses or warns.
2. [API clients and hosts](#2-api-clients-and-hosts): statuses, request shapes and response fields.
3. [Operators](#3-operators): settings, startup, logs and metrics.
4. [Check before you upgrade](#4-check-before-you-upgrade): find what changes first.

The release notes on the [GitHub Release](https://github.com/malloydata/publisher/releases) carry
the full note for each change. Many rows below are deprecations that reached their `removeIn` in
the [deprecation register](deprecations.md), each counted by `publisher_deprecated_usage_total` on
0.27.x; the others are new contracts, such as a stored build's generation.

## 1. Package authors (models)

## 2. API clients and hosts

| Field                                                                                                                                                                        | 0.27.x                                                                                | 0.28.0                                                                                                                                                                                                                                                                      | What to do                                                                                                                                                                                                     |
| ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| A stored table's build instruction (`POST …/packages/{pkg}/materializations`) with no top-level `generation`                                                                 | Accepted from 0.27.2, optional; an entry without one was written                      | 400 `BUILD_INSTRUCTIONS_INVALID`, as an extract's without one is                                                                                                                                                                                                            | Send `generation` on every instruction: an integer of 1 or more, your number for this build, monotonic per the address the table is built at                                                                   |
| `generation` on the manifest entry a stored build writes                                                                                                                     | The instruction's, written back; none for an incremental refresh that applied nothing | The build that last wrote the table: a refresh that applied nothing, a carried and a reused entry keep the previous one; a delta is a new one. A standalone run mints its own, one past the largest its run store knows at the address                                      | Do not expect every instructed address to report the number you sent. A stored entry's generation names a build, not a table to roll back to: binding an older stored entry again reads the newer build's rows |
| Which build of a stored table the wire names: `builtFrom[]`, an extract's stored `extract.upstreams[]` entry, the serve verdict's `table`, the incremental ledger's `parent` | `builtAt`                                                                             | Also `generation` (written whenever the entry read names one); `builtAt` is optional on `ExtractUpstreamStoredTable`, and provenance only                                                                                                                                   | Compare builds by `(builtAddress, generation)`, never by `builtAt`; generations of different addresses are never compared                                                                                      |
| `generation` on a `referenceManifest` entry                                                                                                                                  | Accepted, carried, read for nothing                                                   | Carried onto the run's manifest, and named in the `builtFrom` of a build over it                                                                                                                                                                                            | Echo it on every reference whose entry carries one: one without it costs its readers a rebuild, never a wrong row                                                                                              |
| A bound stored table's manifest entry with no top-level `generation` (one written before 0.28.0)                                                                             | Valid                                                                                 | Still read, as a build of its own (never the same build as an entry that names one); counted (`stored_entry_without_generation`) and logged once per package and address (`deprecated-stored-entry-without-generation`). Refused in 0.29.0, with the stale-generation fence | Bind the entries 0.28.0 builds write, each with its generation, and keep `generation` on every stored entry you store and echo                                                                                 |

Two more host-facing changes, from the incremental history keyed by generation:

- **The ledger's history keys** (Publisher-owned, opaque) name builds by generation: `generation`,
  `seededGeneration` (was `seededBy`) and `advances[]` as `{ from, generation, start, startType }`;
  `parent` names the parent's `generation`. Store and echo the entry whole, as before. A ledger
  written by 0.27.x proves nothing, so each incremental extension rebuilds in full once after its
  parent next moves.
- **A run's write records** are one `writes` list in its metadata, in place of `writesTargets`
  (still read). A full rebuild is also still written to `reseededTables`, for a rollback to 0.27.x;
  0.28.0 reads it only from a run an earlier release recorded.
- **Generations are compared, never clocks or run ids.** A refresh that applied nothing keeps its
  generation, so its readers do not rebuild. A host taking over a package a standalone server
  built numbers its generations above the ones that server minted, or each host build is read as
  older than that server's last rebuild and rebuilds in full until its numbers pass it.

## 3. Operators

### Metrics

| Metric                                                                        | 0.28.0                                                       |
| ----------------------------------------------------------------------------- | ------------------------------------------------------------ |
| `publisher_deprecated_usage_total{feature="stored_entry_without_generation"}` | New: a bound stored entry that names no generation, per bind |

### Rolling back

A host that sends `generation` on stored instructions rolls back no further than 0.27.2: before it,
the field is a 400. Generations restart per address at 0.28.0, since every stored table is
re-addressed; never compare one across the upgrade.

A 0.27.x server does not read what 0.28.0 records in a run's `writes` list (it reads
`reseededTables` and `writesTargets`). Rollback to 0.27.2+ is safe for reseeded incremental tables:
0.28.0 still writes `reseededTables` beside each full rebuild it swaps in, before the swap, so a
0.27.x server reseeds such a table rather than appending onto it, even when the 0.28.0 run then
failed or was cancelled. 0.28.0 does not write `writesTargets`, and folds a record's
`writesTargets` into `writes` when it rewrites it, so expect the tables of a failed
`scope: "version"` run that 0.28.0 recorded to be left for you to drop. A ledger
0.27.x changes after the rollback holds `seededBy`, which 0.28.0 reads as proving nothing on the way
back up, so its extensions rebuild once.

## 4. Check before you upgrade

- Expect one full rebuild of each incremental extension after the upgrade, the first time its
  parent moves: its recorded history is keyed by run until then.

- Hosts: send `generation` on every stored build instruction before you upgrade (0.27.2 accepts it),
  and echo it on every `referenceManifest` entry.

- On 0.28.x, read `publisher_deprecated_usage_total{feature="stored_entry_without_generation"}`
  before 0.29.0: a label that is not zero names a host still binding a stored entry with no
  generation, which 0.29.0 refuses.
