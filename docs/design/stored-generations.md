<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Stored generations: a stored table's generation is its build (K-E)

> **Status: design, decided; 0.28.0 (PR-5) and the 0.28.x patches after it.** This is the design
> of K-E, row 4 of [binding unification](../binding-unification-design.md#the-six-rows): every
> build of a stored table commits a generation, as every build of an extract already does. The
> wire additions (W1–W6), the consolidations (C1–C5) and "one resolver, two policies" are the
> maintainer's decisions of 2026-12-18. The 0.27.2 early acceptance (#2754,
> `ce8ab800be`) and 0.28.0's required generation (#2770) are on `main`; the tables below name the release each later part waits for. Open questions are listed last and are not decided here.
>
> **IDs.** W1–W6 and C1–C5 are this page's; cite them elsewhere as K-E W1, K-E C2. "A2" means
> only binding unification's build-resolution step (build-run resolution joins the binding store);
> the version-row column for per-version file hashes is "D6-storage". Code is cited by function and file, never by line. A path that starts `domain/`,
> `run/`, `serve/` or names a file at the module root is under
> `packages/server/src/service/materialization/`.

## 1. The wire

A stored table's build instruction (`BuildInstruction`) and the manifest entry the build produces
(`ManifestEntry`) carry a top-level `generation`: an integer of 1 or more, minted by the host,
monotonic per built address. It is the same field an extract's instruction and entry already carry.
No new applied field is added for it; `appliedGeneration` is a different number (§2).

- **W1. The counter's scope is the address the table was built at.** For a stored entry that is
  its `builtAddress`, since an entry filed under one `sourceEntityId` may hold a table built at
  another; for an extract, its `extract.address`. Every comparison of generations pairs the
  generation with that address. Two generations of different addresses are never equal, and never
  ordered.
- **W2. An entry's generation is the build that last wrote its table.** A carry-forward, a reuse
  and an incremental refresh that applied nothing keep the entry's previous generation; a refresh
  that applied a delta is a new one, as it is for an extract. So the generation an instruction
  named may be absent from the manifest the run commits, and a host must not assume every
  instructed address reports the number it sent. If a no-op changed the generation, every reader
  that compares it (C1) would rebuild on every run.
- **W3. Where it appears.** Wherever the wire already names "which build" of a stored table, it
  names the generation, in the same breaking minor:
  - top-level on `BuildInstruction` and `ManifestEntry`;
  - `BuiltFromTable.generation`, the upstream build a table was built from;
  - `ExtractUpstreamStoredTable.generation`, required, with `builtAt` optional;
  - `ManifestReference.generation` (a `referenceManifest` entry), echoed by the host as it came;
  - the serve verdict's `table.generation` (`ServeVerdict.table`), the build the verdict judged;
  - the incremental ledger's `parent.generation`, which is opaque to hosts;
  - in v1, the path report's `servedBy`, which carries the table's `builtAddress` and `generation`
    beside its `tableId`. A `tableId` names a physical table, not a build, so a stored table's
    generations share one `tableId`, and A12's `tables.generation` is the build generation last
    written to the table (A52 and A12 as amended by #2730, 2026-12-18).

  `builtAt` stays on every entry as provenance, when a build finished; it is not an identity and
  not a freshness anchor. A host that does not echo `generation` on a reference costs a rebuild,
  never a wrong row.

- **W4. A non-newer generation may be refused.** A stored instruction whose generation is not newer
  than the newest Publisher has committed for its address may be refused. 0.28.0 does not check it;
  the fence is SD-D3, opt-in in 0.29.0 and unconditional in 0.32.0 (D2, decided 2026-12-20; [server domain](server-domain.md)). Stating it now makes that
  refusal part of the 0.28.0 contract rather than a new 400 later.
- **W5. Standalone minting.** With no host, Publisher mints a stored generation for its own runs as
  it does for an extract (`autoGeneration` in `domain/extract_generation.ts`): one more than the
  largest it knows for the address. In 0.28.0 "knows" is its run store's committed entries; C4
  (0.28.x) adds the run's write records, so a crashed build's number is never reused, and every
  run's manifest (0.28.3, #2830), so an address that left the newest manifest keeps its numbers.
  0.30.0 (#2831) adds two sources, because every one above goes with its run record, and a run
  DELETE, a version archive and a package delete remove records but never the tables they wrote,
  which keep the deleted build's stamp:
  - **The generation mark** (the store table `stored_generation_marks`): the highest generation
    any run of the package recorded at each address, raised in the transaction that writes the
    record naming it (the write records, then the manifest). No run, version or package delete
    touches it; an environment delete removes it. The minter reads the mark beside the run
    history, never instead of it, so a store whose marks are missing or behind (written by an
    older release) still mints past everything its records name.
  - **The table's stamp** (`build=<address>:<generation>`, where the dialect's marks are
    readable): a run reads the stamp of each table it is about to build, and one naming the same
    address at the minted generation or later is minted past. It covers what the marks cannot: a
    record deleted on a release without them, and a store restored from an older backup. Where
    no stamp can be read (a dialect without table ownership, a stamp that was never written, a
    table the catalog hides), the marks alone cover it. Marks start empty at the upgrade, so a
    record written before 0.30.0 and deleted after it is covered by the stamp alone.

  So a standalone number is never minted twice at an address while its mark or its table
  survives, and never below the stamp a fence (W4) compares with.

- **W6.** Binding unification's row 4 no longer says `appliedGeneration` shares a meaning with the
  build generation (fixed with this page).

**Versions.**

| Release                   | A stored instruction's `generation`                                                                                         | A stored entry without one                                                        | `extract.generation`                                         |
| ------------------------- | --------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------- | ------------------------------------------------------------ |
| 0.27.2 (on `main`, #2754) | Accepted, optional; written back on the entry as it came; decides nothing; no monotonicity check; standalone runs mint none | Valid                                                                             | Deprecated alias, warns                                      |
| 0.28.0 (PR-5)             | **Required**: an instruction without one is a 400 (`BUILD_INSTRUCTIONS_INVALID`)                                            | Accepted: a pre-K-E entry, treated as a different build from any that carries one | Removed: 400 (PR-4's B5), if Credible has stopped sending it |
| 0.29.0 to 0.31.x          | Required; a non-newer one refused only for a host that opts in to the fence (W4, SD-D3)                                     | Still accepted (question 1)                                                       | —                                                            |
| 0.32.0                    | Required; a non-newer one refused unconditionally (W4, D2 of the 0.29.0 plan)                                               | Refused from 1.0.0                                                                | —                                                            |

The 0.27.2 acceptance exists so a host can send the 0.28.0 shape before 0.28.0 requires it: it
accepts `generation` on five fields, `BuildInstruction`, `ManifestEntry`, `ManifestReference`,
`BuiltFromTable` and `ExtractUpstreamStoredTable`, and passes it through; nothing reads it. The
verdict's `table.generation` is output only and comes with 0.28.0, as does the ledger's
`parent.generation`. In 0.27.2 a refresh that applied nothing writes no generation on its entry; from 0.28.0 it
keeps the previous one (W2).

A pre-K-E entry is safe to accept because nothing old binds after 0.28.0: PR-3 (the address flip)
re-addresses every stored table, so every stored table 0.28.0 serves is rebuilt at a new address by
a build that writes a generation. "No generation means a different build" costs at most a rebuild,
which the flip already forces, so no code needs a `builtAt` fallback path.

The `extract.generation` alias removal is PR-4's (B5), not K-E's, and waits on Credible, whose
instruction still sends both fields. K-E does not depend on it: an extract already has the top-level
field. If Credible slips, K-E ships and the alias takes its second slip alone.

## 2. The two generations

Two numbers are called "generation" on the host wire. They answer different questions and are
never compared.

|            | Build generation                                                                | Serving generation                                                                                                                                                                                   |
| ---------- | ------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Names      | One build of one table: the build that last wrote it                            | One binding of one version: the set of entries it serves                                                                                                                                             |
| Scope      | Per built address (W1)                                                          | Per version                                                                                                                                                                                          |
| Minted by  | The host (Publisher, standalone, W5)                                            | The host                                                                                                                                                                                             |
| Carried on | `BuildInstruction.generation`, `ManifestEntry.generation` and the W3 references | v0: the binding record of `PUT …/inputs`, reported back as `appliedGeneration`. v1: `servingGeneration`, the same number widened to the whole serving descriptor (decided 2026-12-18; not on `main`) |
| Moves when | A build writes the table (W2)                                                   | The host binds the version again                                                                                                                                                                     |
| Ordered    | Within one address only                                                         | Within one version only                                                                                                                                                                              |

The layering: a version's serving generation selects a set of entries; each entry names its build
generation. A serving generation moving says nothing about any table's build, and a build
generation moving says nothing about what a version serves until the host binds that entry.

Other internal counters (a connection set's generation, the served-copy lane and cache counters)
are neither, and stay internal.

## 3. The physical write is unchanged

A stored build keeps writing as it does today: build into staging, then swap onto the table's
stable name. A stored table takes no `<address>__g<N>` name and no storage destination; it is built
in its source's own connection. Only the record changes: the entry the swap commits now names its
generation.

Why the name stays stable:

- A stored table may carry an author-chosen name (`name=`), which readers outside Publisher use.
- One table per address bounds what a stored table costs in its warehouse, and needs no retention
  rule and no superseded-generation reclaim; claims and the ownership mark stay keyed on the name.
- PR-3 already renames every stored table once in 0.28.0; a per-generation name would be a second
  scheme change in the same release.

What it means for rollback: **echoing an older entry rolls back only an extract.** An extract's full
generation is its own write-once table (an incremental one is read at its tagged snapshot), so a
host that binds an older extract entry again reads that generation's rows while its table is kept.
A stored table's older generation no longer exists: the swap replaced its rows. An older stored
entry names the same physical table, which now holds the newer build's rows, so binding it again is
not a rollback; getting older data back takes a rebuild.

In v1 a bind may decline a stored entry older than the newest bound for its `builtAddress` (#2730).
In v0, 0.28.0's bind orders nothing by generation and declines no such entry; the first ordering
check is SD-D3's fence in 0.29.0 (W4), opt-in there and unconditional in 0.32.0.

**The api-doc wording.** On `main`, v0's sentence that a host may bind an older generation again, "a
rollback to the last good table", by echoing its entry is on `ExtractManifestFields.generation`, the
deprecated alias PR-4 (B5) deletes, so it needs no PR-5 change; PR-5's text for the top-level
`ManifestEntry.generation` must not carry it over to stored entries. v1's `ManifestEntry.generation`
is already reworded in #2730 to say the rollback holds for an extract only.

## 4. Consolidations

Stored tables already have a per-build identity, spelled three ways: `builtAt` compared as "which
build" (`buildFound` in `binding_lifecycle.ts`, keyed `` `${physicalTableName}@${builtAt}` ``), run
ids in the incremental ledger (`advancedBy`, `seededBy`, `advances[]`), and a clock comparison for
"which build came later" (`reseededAfter` in `domain/serving_line.ts`). K-E's generation replaces
all three with one ordered identity, `(address, generation)`.

### In 0.28.0 (PR-5)

- **C2. One generation module and one instruction check.** `isGeneration`, `entryGeneration` (the
  top-level field only, once the alias is gone) and a `nextGeneration` minter move out of
  `domain/extract_generation.ts` into a shared `domain/generation.ts`. One instruction check serves
  both kinds: present, an integer of 1 or more. The `__g<N>` naming stays extract-only. A spec pins
  that a stored entry carrying a `generation` is never taken for an extract generation by reclaim
  (`supersededGenerations`) or by extract status.
- **C5. One handle shape.** The binding store's `HandleEntry` (`domain/binding.ts`) has a stored
  shape (`address`, one `entry`, `bindings`, `refusing`) and an extract shape (`address`,
  `entries[]`). It becomes one shape, `{kind, address, entries}`, each entry naming its generation;
  `kind` stays for the physical write and the per-mechanism outcome. A2 lands first in the same PR.
  The materialization README's "Build protocol and generations" row moves to "Shared concepts".
- **C1. Compare builds by `(address, generation)`, not `builtAt`, if it fits.** The sites that use
  `builtAt` as a build identity (`buildFound` and `boundDataIdentities` in `binding_lifecycle.ts`,
  `rebuildReaders` in `run/run_instructions.ts`, `withoutForeignBuild` in
  `run/manifest_committer.ts`, `priorBuiltAt` in `run/incremental_upstream.ts`, `builtBefore` in
  `domain/types.ts`, `builtFromOf` in `run/build_upstreams.ts`, the serve verdict's judged table)
  become generation equality on the built address. The wire half is W3 and is in PR-5 regardless;
  the internal swap rides PR-5 if it has room, and otherwise the first 0.28.x patch, which needs no
  fallback either, since every entry 0.28.0 writes carries a generation. It removes worker-clock
  dependence from build identity.

### In a 0.28.x patch

Neither is a host contract, and each needs only that 0.28.0's entries carry generations.

- **C3. The incremental ledger chains on generations.** "Reached from the generation I read by
  deltas alone" becomes `same builtAddress && generation >= seeded generation`, in place of the
  run-id chain walk, its contiguity check and the same-second boundary fallback. The ledger and its
  extension keys are opaque to hosts.
- **C4. One write record.** `reseededTables` and `writesTargets` become one record,
  `{table, connection, address, generation}`, written before the swap. The same-address reseed check
  compares generations instead of clocks, and the standalone minter (W5) reads these records.

Not consolidated, by design: superseded-generation and renamed-table reclaim (they follow from the
physical write, and from an address moving), table claims (two addresses may write one name), the
latest-move guard (`whileLatest`), freshness (`dataAsOf` for both mechanisms), and an extract's
`lastServed` fallback.

## 5. One resolver, two policies

The long-term plan: the serving path and a build run resolve a handle with one function,

```text
resolve(handle, facts, overlay, policy) -> Resolution
```

- **`facts`**: what is bound. Serving: the version's snapshot at the pin (the binding store). A
  host-instructed build: its `referenceManifest` and instructions (`seedFromReferences`), the
  version's bound manifest filling the gaps (`seedFromBoundManifest`, which skips a moved address),
  and thin references resolved from the run store (`resolveReferencesFromStore`), all in
  `run/manifest_committer.ts`. A standalone build: its run store's newest entries
  (`mostRecentEntries`, `newestIncrementalEntries`).
- **`overlay`**: this run's own built entries, which take precedence over `facts` for the addresses
  the run has built. Empty when serving.
- **`policy`**: where the two paths differ, and nowhere else.

|                              | Serving policy                                                                                                                                                                                            | Build policy                                                                                                                                                                                                                                                                                                                                                                                                                          |
| ---------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Freshness                    | The upstream's own bound, at query time                                                                                                                                                                   | The reader's window, at plan time. A self-instructed run rebuilds an input past it first (`rebuildStaleUpstreams` in `run/run_instructions.ts`: the narrowest window over a path; an unknown age counts as past). A host-instructed run adds no instruction: a rollup whose base is past the rollup's window, or of unknown age, builds from the warehouse instead of the base table (`baseFreshEnough` in `run/instructed_build.ts`) |
| Withdrawn and refusing marks | A withdrawn table is unbound and its source follows its declared fallback: live, or 409 under `refuse`; only a `refuse`-declared source gets a refusing mark (`refusingTables` in `binding_lifecycle.ts`) | Read the bound or referenced table regardless of the serving withdraw, behind the drift check: a moved upstream is refused at the pin (`upstream-moved`), and a schema change fails the build, not the read                                                                                                                                                                                                                           |
| Pin time                     | Each query's pin                                                                                                                                                                                          | Each build's pin: facts are seeded once at run start, and every source's build pins its upstreams (`pinBuild`, with the drift check `movedUpstreams`, in `run/source_build.ts`) over the facts plus the overlay built so far; that is why `overlay` is an argument                                                                                                                                                                    |

Today these live apart: serving resolution in the binding store at the pin (`domain/binding.ts`),
build resolution in `domain/build_resolution.ts` (`pinBuild`, `resolveUpstream`,
`UpstreamResolution`, which already calls itself the build-run half of the binding store) and
`run/build_upstreams.ts` (`manifestForCompiler`, `upstreamReuseFromManifest`,
`refuseUnprovenUpstreams`). The resolver starts from `domain/build_resolution.ts`. A2 in PR-5 is option (a): it keeps the build pin's compiler-manifest
filing and one upstream map keyed as store handles, which is the input the resolver takes, and
drops the store wiring that decided nothing.

It lands with PR-5 or in the first 0.28.x patch (the maintainer's decision allows either).
**Recommended: the first 0.28.x patch.** It changes no behaviour, so it needs no minor, and PR-5,
the last PR before the cut, stays small. Specs written first pin each policy to today's
behaviour, row by row of the table above, on both paths; the resolver lands when they pass
unchanged. From then on, changing a policy is a deliberate breaking change, made in a breaking minor
and named in its upgrade guide, never a side effect of a refactor.

## 6. Upgrade and rollback

- **Hosts treat 0.28.0 as "rebuild every generation".** The flip re-addresses every stored table and
  every one is rebuilt; nothing a host holds from 0.27.x binds as-is.
- **Generations restart per address at the flip.** A 0.28.0 address is new, so its generations start
  wherever the host's minter starts them. A host must not compare a generation across the upgrade:
  W1 already makes generations of different addresses unordered.
- **No contract-check tightening.** `load-contract-absent` stays a warning (`inputs/binding_check.ts`)
  in 0.28.0; a version loaded with no contract still loads.
- **Rolling back to 0.27.x** is a second cold rebuild, which is accepted (2026-12-17: no rollback
  hold, D13 and D14 not taken). A host that keeps sending `generation` on stored instructions must
  roll back no further than 0.27.2: before it, the field is a 400.
- **Builds are not release-gated** (addressing design D29, §4.1 and §4.3, on #2720). A host need not
  run builds only on 0.28 workers; its replan-after-upgrade pass rebuilds, once, what an old-release
  worker built during the roll. A host that reuses physical names across addresses must drain 0.27
  builds before any 0.28 build runs, or the leftover sweep may drop an in-flight 0.27 build's staging
  or backup table. A host that names tables from the address, as Credible's control plane does,
  builds each 0.28.0 table under a new name and is in the safe case. For an address-named host, until
  that replan a source built alternately by 0.27 and 0.28 workers has a 0.27 entry (with or without
  a generation, since a 0.27.2 worker writes back one the host sent) and a 0.28.0 entry, under
  different addresses and different tables. W1 never compares them, and a 0.28.0 bind declines the
  0.27 entry (`address_moved`), so the two never meet in one binding.

## 7. Decided questions

Decided by Kyle on 2026-12-18.

1. **When a generation-less stored entry stops being accepted.** v0 accepts one through 0.28.x and
   refuses it in 0.29.0, together with the W4 fence (a stored generation that is not newer is
   refused): the two are one rule, that every stored entry carries a generation and an older one is
   refused. Amended 2026-12-20 (D2 of the 0.29.0 plan): the W4 refusal is opt-in in 0.29.0 (the fence) and
   unconditional in 0.30.0. Amended 2026-12-22: the generation-less refusal ships in 0.30.0 too (row R3
   of the 0.30.0 plan); 0.29.x still accepts such an entry. Amended 2026-12-23: both move to 0.31.0, and 0.30.x behaves as 0.29.x. Amended 2026-12-27: the refusal of such an entry moves to 1.0.0. Amended 2026-12-28: the W4 refusal is unconditional in 0.32.0, and 0.31.x behaves as 0.29.x. 0.28.0 adds the deprecation-register entry `stored-entry-without-generation` (removed in 1.0.0) and an upgrade-guide row. The 0.28.0 flip rebuilds every stored table, so after a host's
   first full rebuild on 0.28.0 it holds none. v1 requires `(address, generation)` on every entry
   from its first release.
2. **The standalone minter's crash gap.** Accepted for 0.28.0. A build that swapped its table but
   crashed before committing leaves a number the next run mints again; no reader saw it, and
   standalone Publisher is a single replica. C4's write record closes it, expected through the
   run-durability workstream in 0.28.0 and at the latest in 0.28.x. It is not a release blocker.
   The same reuse after a run record is deleted (#2831, decided 2026-12-20) is closed in 0.30.0 by
   the generation mark and the stamp read (W5), and is a precondition of the unconditional fence
   (#2891).
3. **Ordering across addresses in C4.** A `name=` table's write record under another address counts
   as "rebuilt since" and forces a reseed. No clock comparison is kept anywhere. An address change
   means the definition changed, so an incremental table reseeds then anyway; the one cost, a stale
   failed record forcing reseeds until a successful build names the table, fails toward safety.
4. **#2717's R4 (runners before or after the v1 host slice).** Not a 0.28.0 question. #2641's signed
   manifest links stay through 0.28.0 whichever comes first. Their removal is tied to Credible's
   runners adopting the v1 serving `PUT`, tracked by a deprecation-register entry whose `waitsOn`
   names Credible.
