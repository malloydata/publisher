# The server's domain model, ownership, runtime state, seams and locks (design of record)

Status: design of record, revision 6 (2026-12-17), with the maintainer's decisions of 2026-12-15, 2026-12-16 and 2026-12-17, including his approval of SD-H4 and of §5.5's phase verdicts (SD-Q10, SD-Q11) and his decision of SD-N7 (SD-Q12).
**Most of it is planned, not built.** What is on `main` and what is only planned or decided is stated at the top of
each section; every claim about today's code was checked against `main` at `49ca31ee95`. Code is cited by function
name, never by line number. Paths are under `packages/server/src/service/` unless they start with `docs/`, `src/` or
`storage/`. No effort estimates. New public names are marked _(pending)_; internal names are listed in §6.

This document replaces four working designs that are not in the repository (host ownership, the runtime split,
locking, and the domain-model and locks plan). Nothing here depends on them, or on any unpushed branch, to be
checked: what it says about today's code can be read on `main`.

**ID conventions.** Every ID this document defines carries the prefix `SD-` (server domain), so none collides with
an ID of another design: v1's tracks and decisions in [publisher-v1.md](../publisher-v1.md) (its B1–B4, A6, A8,
D1–D4 and H0–H6), materialization v2's C-numbers, or the import-direction rule's R1–R14 in
`packages/server/eslint.config.mjs`. An ID without the prefix belongs to the document named beside it ("v1's B1",
"delta-planner D2", "addressing D15"). The groups: the maintainer's decisions SD-K-D1…SD-K-D5, SD-A6–SD-A8,
SD-B1–SD-B6, SD-C1–SD-C3, SD-D1–SD-D4 and SD-Q1–SD-Q13; the point fixes SD-F1–SD-F16 (no SD-F11) and SD-R1–SD-R3;
the structural phases SD-P0–SD-P9 (SD-P2b, SD-P4 and SD-P9 dropped, SD-Q11); the host-ownership contract phases SD-H1–SD-H6; open decisions carried from a
source, SD-HO-K*n* and SD-RS-D*n*, and new ones SD-N1–SD-N9; invariants SD-I1–SD-I22; today's locks SD-L0–SD-L9;
the claims SD-X1–SD-X4; the goldens SD-G1 and SD-G2; the marker step SD-M1; the events SD-E1, SD-E3 and SD-E6; and
the layering rules SD-R13–SD-R17, which §4.3 adds to the import-direction rule under its next free numbers, with SD-P1 (SD-Q13).
Binding unification's phase 1 is written BU-P1.

---

## 0. Summary

**What this is.** A plan to give the server's in-memory state one owner per piece: an object per environment,
package and version for its whole life, each holding its own lock, with the locks ranked by how deep the object sits
in the tree (environment above package above version above the package's tables). Today the same state is spread
over maps keyed by name, and its locks are per-name mutex maps taken in an order written in comments.

**What has already shipped, and what it bought.** The eighteen point fixes of §5.1, on today's locks, shipped in
0.26.0 and 0.26.1 but for one and a half: a recreated DuckDB connection no longer loses its data; a reload no longer undoes a PATCH; a reclaim no
longer decides on a stale view of other runs' tables; package locks fold case; a package delete takes every version's
lock first; an environment's writes all take its lock; `latest` moves under one lock; a caller's drop no longer waits
behind a build; and smaller ones. They carry almost all of the correctness value. What is left, planned for 0.27.0: an
environment delete that drops its tables and stops its runs, and moving `latest` aborting the old latest's build (the
second half of the `latest` fix). There is no known deadlock; most failures found were missing exclusion.

**What 0.27.0 would cost.** About fifteen pull requests (§5.4's planned rows), most of them behaviour-neutral refactors held by golden tests. The one with most reach would move the seventeen per-version maps on `Environment`
onto the version's object. Eleven change behaviour, each labelled, and those gate the 0.27.0 tag: refusing a case-variant package name; a direct versioned package delete that waits for its warehouse drops and fails if one fails; refusing a publish that changes `scope`; the two fixes left above; REST taking its query slot
after the model resolves; moving a version's slow load and fetch out of its lock; two owner-related changes; two
changes to when follow-on work runs; and one bind policy with an atomic apply.

**What it buys over the point fixes.** Not a fix for a known open bug: beyond the two left above, none. What it
buys is that the next fix has one place to go. A piece of state has one owner object, so a new race shows up as a
cross-object operation nobody named, not as a missing lock in one of several maps. A deleted object is marked dead
and never revived, which closes the class of delete-and-recreate bugs. The lock order is checked across the whole
test suite rather than by review. A version's runtime state lives in one object that a delete forgets whole.

**Each piece, and its analog on `main`.**

| Piece                                    | Analog on `main` today                                                                                          | What is new                                                                                                              |
| ---------------------------------------- | --------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------ |
| A package's tables and runs (`TableSet`) | `TableClaims`: the per-package table lock, write and drop claims; run metadata in the store                     | nothing: the TableSet object (SD-P4) is dropped; `TableClaims` stays until v1's `physical_tables` replaces it (§5.5)     |
| One active run per version or package    | the store's unique `active_key` and the single-active 409                                                       | nothing; v1 keeps `active_key` as its Slot                                                                               |
| Who owns a version (`owner`)             | `Environment.isHostOwned`'s three homes and the row's `hostOwned`; v1's `physical_tables.owner_slot` for tables | one declared, persisted owner, changed through v1's version `PATCH` (v1 only; SD-H4 approved 2026-12-16)                 |
| Follow-on work after a lock is released  | background hooks (archive, delete, plan refresh); v1's transactional outbox, planned                            | the same work as typed events: the interim, in-process form of v1's outbox, which replaces it (§3.2)                     |
| Layering                                 | the `publisher/import-direction` lint rule and `src/import_cycles.spec.ts`                                      | more rules and a layer order in that same lint rule; no second graph check (§4.3)                                        |
| Locks                                    | per-name mutex maps; one order check, `assertNoOwnedNameHeld`                                                   | each lock a field on its object, one acquisition module, a test-only check of the order across the suite                 |
| Object life                              | `PackageLifecycle` for an unversioned package's phase; `VersionCache` for a version's load cause                | one object per environment, package and version, with `creating`/`live`/`deleting`/`dead` and one create/delete protocol |

**What is genuinely new.** The create/delete protocol (a create that meets a deleting object waits for it; a dead
object is never revived); a closed list of named cross-object operations, with the rule that runs settle before
locks are taken; lock ranks by depth with a test-only assertion; a version's runtime state as one object with legal
moves; a declared version owner; and a package-level reclaim, so every environment and package delete drops what it built and fails closed.

**How it meets v1's storage.** [publisher-v1.md](../publisher-v1.md#principles) moves concurrency control into
storage (revisions, conditional transitions, leases, the unique `active_key`, `physical_tables`, a transactional
outbox) and keeps in-process locks only as an optimization. Until v1's track B1 lands, on a standalone server, these
locks are the correctness mechanism. §5.5 says, for each lock and invariant, what enforces it once B1 lands, and
which 0.27.0 phases are worth doing first. The maintainer approved its verdicts on 2026-12-16 (SD-Q11): the plan drops the lock-token threading (SD-P2b), the table-set object (SD-P4), the post-K-E claim move (SD-P9) and the files-lock fold, which v1's storage replaces, and v1's B1 enforces their invariants.

**How the point fixes trace to the model.** Between half and two thirds of the eighteen trace to a modelling cause
(no owner, a cross-object operation nobody named, or a lock keyed by a name rather than an identity); the rest have
none. §5.1's cause column is the count.

The registers (decisions, open questions) and the per-composite detail are in the appendices.

### What is on main and what is planned

**On main since 0.26.0** (tag `v0.26.0`), the point fixes on today's locks:

- #2598: one environment mutex per name (SD-L0), so concurrent reloads of one environment build it once.
- #2600: a deleted package forgets its host marks (the reason SD-F11 was removed).
- #2611: SD-F1, a deleted DuckDB connection's instance is retired and its files moved to `.retired/` (SD-I5).
- #2612: SD-F2, a reload reads the `manifestLocation` it keeps, and the package it reinstalls, under SD-L2.
- #2620: SD-F4 and SD-C3 (`deleteTable` refuses a destination schema's table; `adminSchema`), SD-F15 (the caller drop
  try-takes SD-L5 and refuses 409), and SD-F5 (the version reclaim and the owed reclaim decide under SD-L4 with drop claims and
  drop with SD-L4 released, through `TableClaims.withDropClaims`; both still hold the version lock, SD-L3, across
  their DROPs).

**On main for 0.26.1** (#2632, merged after `v0.26.0`): SD-F3, SD-F6, SD-F8, SD-F9(i), SD-F10, SD-F12, SD-F13, SD-F14, SD-F16, SD-R1, SD-R2 (pinned
by specs; no code change was needed) and SD-R3, plus follow-ups to #2611 and #2612. SD-F8 is built on today's per-name
map: create, PATCH and delete take SD-L0, now keyed by the folded name. The mutex fields of §2 are SD-P2a's.

**Drafted, not on `main`**: SD-P0's characterization specs, SD-P1's registry keys and package registry, and SD-A6 and SD-K-D5 on them. This
document describes them only as planned (§5.2).

**Planned for 0.27.0**: the structural phases SD-P1, SD-P1L, SD-P1b, SD-P2a, SD-P2c (without the files fold), SD-P3, SD-P5 (SD-E1 and SD-E6), SD-P6 (5a, 5b and 5c's in-memory half), SD-P7 and SD-P8, and the breaking changes SD-A6, SD-K-D5,
SD-F7 with SD-A7 and SD-N7, SD-F9(ii) and SD-B6, in the waves of §5.3. **Decided, not built, and later than 0.27.0** (§5.3 names each one's release): composite 1's lock release (0.27.x), the fence (SD-D3, 0.29.0), SD-H6 (0.29.0 if its dependencies have landed), and, in the first minor after v1's `/api/v1` ships, SD-K-D3's move of the binding to the VersionSlot (after v1's B3 as well), SD-H4 and SD-H5. SD-H3 is decided and v1-only (the `owner` field on v1's version `PATCH`, no v0 route): it ships in 0.27.0 only if v1's `/api/v1` routes have shipped and the host is ready, otherwise in the first minor after both. SD-B5 step 2, which was in the dropped SD-P9, needs v1's B1 plus addressing D15's warehouse identity: `physical_tables` alone is unique on the connection name, which misses two connections reaching one schema under different names.

So the model (§1), the ranks and acquisition point (§2), the composites and events (§3) and the module map (§4)
describe the target. IDs in this list are §5.1's. Where today's code already behaves as the target says, the section says so and names the PR.

---

## 1. The model

Status: decided (SD-K-D1, SD-K-D2), not built. On `main` the tree is implicit: `EnvironmentStore` holds environments by
name, each `Environment` holds its unversioned `Package` copies by name and one `VersionService` for its versions,
and the locks are maps keyed by name (§2.1's "Today" column). There is no `PackageNode`, `VersionSlot` or `TableSet` object
on `main`; SD-P1 (planned) adds `PackageNode`.

### 1.1 The tree (SD-K-D1)

```
Server root  (today's EnvironmentStore)                                 lock: server (5)
 ├─ registries: environments [name as spelled, SD-Q1], nameClaims [leafKey; TableLocation once v1's B1 and D15 land], duckdbFiles [real path]
 ├─ infrastructure leaves: Settings, Store (publisher.db), engine pools, content memos
 └─ Environment [name as spelled; field EnvironmentId]                  lock: environment (10)
     ├─ registry: packages [packageKeyOf: spelled until SD-A6]
     ├─ ConnectionSet                                                   lock: connections (20)
     │    ├─ Connection [name] ──► ConnectionHandle [generation]
     │    └─ Destination [name]
     └─ PackageNode [packageKeyOf]                                      lock: package (30)
          ├─ attributes: latest, scope, schedule, PackageLifecycle phase
          ├─ registry: version slots [version spelling key]; field: the unversioned version slot
          ├─ ExtractSet ──► Extract [address] ──► Generation [N]        claim SD-X3 (head row)
          ├─ TableSet  (one per package, every scope)                   lock: tableSet (50)
          │    ├─ StoredTable [TableLocation]; ownedBy: package | versionSlot
          │    └─ registry: runs [RunId] ──► Run                        claims SD-X1, SD-X2, SD-X4
          └─ VersionSlot [version spelling key | unversioned]            lock: versionSlot (40)
               ├─ record: row, files (immutable while the version slot lives), contract, owner
               ├─ runtime state, VersionPhase (§1.5)
               ├─ Binding (inner commit chain, unranked)
               ├─ Plan (inner refresh chain, unranked)
               └─ Copies: resident / beside / retired  (today's `Package` class)
```

Every node is one object for its whole life. A Copy is not an aggregate: it is a compiled value, swapped freely,
and immutable once the binding has moved to the VersionSlot (§1.5). The Server root is today's `EnvironmentStore`; no
rename is required. `PackageNode` is the package aggregate, distinct from the `Package` class (SD-A8).

**VersionSlot is not v1's Slot.** [publisher-v1.md](../publisher-v1.md#catalog-records) keeps the word **Slot**
(decided) for the unit that owns tables and holds one active run: the version under `scope: version`, the package
under `scope: package`, which is what `materialization_runs.active_key` encodes. This document's **VersionSlot** is
always one version (or an unversioned package's one copy), whatever the scope; it holds the version's row, files,
owner, binding and runtime state, not its tables. The two map as follows:

| `scope`   | v1's Slot (`active_key`) | Here                                                                                                                         |
| --------- | ------------------------ | ---------------------------------------------------------------------------------------------------------------------------- |
| `version` | `<package>@<version>`    | the VersionSlot; its runs and tables live in the package's TableSet, and the one-active-run claim (SD-X1) is per VersionSlot |
| `package` | `<package>`              | the PackageNode; its TableSet owns the tables and SD-X1 is per package. The package's VersionSlots still each hold a binding |
| none      | `<package>`              | the PackageNode's unversioned VersionSlot, with SD-X1 per package                                                            |

So SD-X1 is the in-process form of v1's unique `active_key`, and a StoredTable's `ownedBy: package | versionSlot` is
v1's `physical_tables.owner_slot` read through the same scope rule.

### 1.2 Identities, registries and object life (SD-K-D2)

Status: decided (SD-K-D2, amended by SD-Q1), not built. The key codecs named below (`registry_keys.ts`) are SD-P1's (planned);
`life`, dead marks and the create/delete protocol are SD-P2a's (0.27.0). On `main`, `Environment.bindVersions` builds a
new `VersionService` when the environment's row id changes, and an environment delete-and-add can leave two objects
over one directory.

- **One object per identity, for its whole life,** updated in place and never replaced. Replacement is a bug
  to remove: `bindVersions` swapping the `VersionService` when the row id changes, and an environment
  delete-and-add leaving two live objects over one directory.
- **Locks and per-aggregate state are fields on the object.** A lock lives as long as its aggregate, so there
  are no lock maps to prune and nothing to refcount.
- **The only maps are registries of children,** each a field of the parent, changed only under the parent's
  lock: `server.environments` by the name as spelled and `environment.packages` by `packageKeyOf` (spelled until SD-A6,
  then folded; SD-Q1, SD-Q2), `package.versionSlots` by the version's spelling
  key (`versionSpellingKey`, the canonical form of the version id), `tableSet.runs` by run id, and the root's
  `nameClaims` and `duckdbFiles`. Every other module-level `Map`, `Set` or `WeakMap` holding domain state moves onto
  its owner or is deleted; an allowlist of content memos, and the leaf-keyed `tableName` lock until SD-B5's second
  step, stay (shrink-only, SD-B1's lint).
- **Every aggregate carries `life: creating | live | deleting | dead`.** It is orthogonal to the load phases
  (`PackageLifecycle` on a PackageNode, `VersionPhase` on a VersionSlot, §1.5). A `creating` version slot is invisible to
  `/status`, as a publish's version is today (#2555 keeps the publish scope in `PackageLoadTracker`). A `deleting`
  object refuses new runs, writes and child creates (run start re-checks it, composite 8); its reads continue until
  its row goes, except an environment, whose lookups answer 404 from the start (SD-F7). `dead` is terminal.
- **Create:** under the parent's lock, check the registry, insert the new object as `creating`, and take the
  child's lock before releasing the parent's if the creation continues. **The registry entry is the
  reservation for its key**: it exists before any expensive work and stays until the delete finishes. Two creates
  of `Sales` and `sales` meet at one entry; a create meeting a `creating` entry gets today's "already exists"
  conflict. **A create meeting a `deleting` entry waits for it to die, then replaces it**, which is what today's
  key-based locks do (a publish waits on SD-L2 or SD-L3 behind a delete or a version reclaim); if the delete fails closed
  and the object returns to `live`, the waiter gets "already exists". The alternative, an immediate 409, is a
  public-contract change and is SD-N8.
- **Delete:** mark the child `deleting` under its own lock; **abort and settle its runs with no lock held** (a run
  takes `package` to compile, binds its own version slot at commit and writes run metadata under `tableSet`, so settling
  under those locks would block until the settle timeout, which is why `deletePackage` calls `abortPackageRuns` before
  it takes a lock); then take the child's locks, abort again without waiting (as `deletePackage` does today), reclaim through composite 6's
  protocol (no `tableSet` across DROPs), remove rows and files, mark `dead`, release; finally, under the parent's
  lock, remove the entry if it is still that dead object. The registry change is under the parent's lock; the
  teardown is not, because holding the parent across warehouse drops would serialize every sibling (SD-N1). A waiter
  that wakes on a dead object stops with `Gone` (today's 404). A dead object is never revived.
- **No identity change moves a hashed name.** Physical names, extract addresses, readable names and marks keep
  today's inputs. A golden guards every identity phase. An environment recreated under a deleted one's name does not
  inherit its tables, because the delete reclaims them and fails closed (SD-F7, SD-C2).

| Identity              | Shape                                                                           | Rule                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| --------------------- | ------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `EnvironmentKey`      | the name as spelled (`environmentKeyOf`, `registry_keys.ts`, SD-P1, pending)    | **Not folded in 0.27.0** (SD-Q1, amending SD-K-D2): config deliberately loads case-variant environments (`config.ts`, `warnOnCaseVariantEnvironments`), so folding would merge two served environments. A create of a case variant stays refused (`assertNoCaseVariantEnvironment`) and SD-L0 stays keyed by the folded name (SD-F8). Revisited with the 0.28.0 breaking set. `EnvironmentId` (the minted row id) is a field, used for the store. The name stays the input to every hashed name.                                                                                                                        |
| `PackageKey`          | (environment, `packageKeyOf(name)`)                                             | One codec, `packageKeyOf` (`registry_keys.ts`, SD-P1, pending). **SD-P1's codec keeps the name as spelled** (SD-Q2), so SD-P1 changes no behaviour (`Environment.packages`). SD-A6 switches the codec to the folded name when it adds the case-variant refusal: folded because the package folder folds on macOS and Windows; display keeps the case.                                                                                                                                                                                                                                                                   |
| `VersionSlotKey`      | (package, spelling key \| null)                                                 | One codec, `keyOf()`. The three string encodings in `Environment` go. `restoreFailedAt` (by content) and `publishedManifests` (by directory) keep their own dimension as `ContentKey` and `DirKey`.                                                                                                                                                                                                                                                                                                                                                                                                                     |
| `TableSetKey`         | `PackageKey`                                                                    | Package-wide for every `scope`, as SD-L4 is today (`TableClaims.withTableLock`, keyed by environment id and package): host runs can name another version's table, and `assertTablesFree`, `markSuperseded` and `MaterializationService.forgetUniquenessPassesLocked` read every run of the package. `scope` decides who owns and reclaims a table, not the exclusion.                                                                                                                                                                                                                                                   |
| `TableLocation`       | (warehouse identity, folded fully qualified name, as the warehouse resolves it) | A stored table's identity for ownership and the manifest map (SD-K-D4). Exact only once addressing D15's warehouse identity lands and the location is resolved, so **every claim (write SD-X4, drop, `name=`) keys by its leaf projection, `leafKey`, until both v1's B1 and addressing D15's warehouse identity land** (SD-B5 step 2; SD-P9 is dropped, and B1's `physical_tables` alone is unique on the connection name), as `TableClaims.assertTablesFree` does today: a finer key misses two connections reaching one schema under different names. No physical rename. The ledger key goes with delta-planner D2. |
| `RunId`, (address, N) | as today                                                                        | none                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |

### 1.3 Aggregates and invariants

Status: the aggregates are planned (SD-P1–SD-P8), except the TableSet: SD-P4, which would have built it, is dropped (SD-Q11), so its state and its `tableSet` lock stay in `TableClaims` (SD-L4) until v1's B1 replaces them with `physical_tables`, and the TableSet remains a term of the model only. Some invariants already hold on `main` through point fixes: SD-I5 (SD-F1,
#2611, 0.26.0); SD-I14's drop-claim half (SD-F5, #2620, 0.26.0); SD-I16 (SD-F3, #2632, 0.26.1); SD-I7's first half, `latest` moving
only under SD-L2 (SD-F9(i), #2632, 0.26.1); SD-I17's "an aborted run does not start a swap" (SD-R1, #2632, 0.26.1). SD-I3 and SD-I7's
abort (SD-F7, SD-F9(ii)) are planned for 0.27.0; SD-I8 is SD-K-D5 (0.27.0); SD-I10, SD-I11's owner check and SD-I13's owner rule need SD-H2
(SD-P3); SD-I19–SD-I20 are host-contract phases, built only if their gates are met.

| Aggregate                | Owns                                                                                                                                                                                                                                  | Invariants                                 |
| ------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------ |
| **Server root**          | the three registries; `failedEnvironments`; `server`                                                                                                                                                                                  | SD-I1                                      |
| **Environment**          | row, `EnvironmentId`, the package registry, status priming, `life`, `environment`                                                                                                                                                     | SD-I2, SD-I3                               |
| **ConnectionSet**        | rows, `apiConnections`, destinations, both Malloy configs, `connectionGeneration`, retired generations, the `*Authoritative` flags                                                                                                    | SD-I4, SD-I5                               |
| **ConnectionHandle**     | the per-handle facts held today in module-level side tables (the module-level maps keyed by a connection or its handle)                                                                                                               | dies with its generation, after it drains  |
| **PackageNode**          | `packages` row, version slot registry and unversioned version slot, `PackageLifecycle`, `latest`, `scope`, publish-in-flight state, schedule, ExtractSet, TableSet, `simulationCaches`, retrieval rows, `package`                     | SD-I6, SD-I7, SD-I8                        |
| **VersionSlot**          | version row and files, contract (the captured contract and recorded `contractLocation`, which #2556's `GET …/contract` reads), `owner`, runtime state and `VersionPhase` (§1.5), Binding, Plan, Copies, `versionSlot`                 | SD-I9–SD-I13                               |
| **TableSet**             | write claims (SD-X4) and drop claims, `writesTables`, `buildsInFlight`, the run registry with each run's in-memory state (on `RunLifecycle` and `MaterializationService`, where it stays: SD-P4 is dropped), run metadata, `tableSet` | SD-I14, SD-I15, SD-I16                     |
| **Run**                  | row, lease, abort controller, the host's fence epoch if SD-D3 is built                                                                                                                                                                | SD-I17                                     |
| **NameClaims** (root)    | one entry per location built under `name=` or a host name, keyed by `leafKey` until v1's B1 and addressing D15 land, then by `TableLocation`                                                                                          | SD-I18                                     |
| **Extract / Generation** | head row, generation tables, tags                                                                                                                                                                                                     | written once, monotone, one winner (SD-X3) |

**Invariants**

- **SD-I1** A registry changes only under its parent's lock.
- **SD-I2** Every environment write holds `environment`: PATCH, reload and delete. A create holds `server` to insert.
- **SD-I3** An environment delete leaves nothing: no row, directory, run or warehouse table it owns (SD-F7, SD-C2).
- **SD-I4** A connection edit is one swap to generation g+1, read and written under `connections`.
- **SD-I5** A deleted connection's DuckDB instance is retired at delete: its in-flight calls finish, no later connection
  joins it, a recreate waits for it to close and opens empty, and its files move to `.retired/`, removed at the
  drain's release or by the startup sweep, never later by name (SD-F1, #2611).
- **SD-I6** One phase per package name (`PackageLifecycle`).
- **SD-I7** `latest` names an unarchived version slot. It moves only under composite 7, and a move aborts the old latest's
  active `scope: package` auto run (SD-F9, SD-C2).
- **SD-I8** `scope` is one package attribute. A publish that changes it while another unarchived version exists is
  refused (SD-K-D5).
- **SD-I9** A version slot's files are immutable while it lives; its removal holds `versionSlot`.
- **SD-I10** A version slot has exactly one `owner`, persisted in `versions.owner`, changed only by a transition (§1.4.3),
  row first and strictly, under `versionSlot`.
- **SD-I11** A compile started under an owner, connection generation or binding record the version slot no longer holds never
  becomes active (the superseded-compile loop, `MAX_SUPERSEDED_COMPILES` in `environment.ts`, re-checked at
  install under `versionSlot`).
- **SD-I12** Retained verdicts apply only to the same content hash; a delete forgets everything, timers included.
- **SD-I13** The Binding has one writer, commits both tiers or neither, never binds the run store for a host-owned
  version slot, and a run's commit binds its own version slot before MANIFEST_FILE_READY.
- **SD-I14** One writer per stored table (SD-X4, keyed by `leafKey` until v1's B1 and addressing D15 land). A table is never claimed for writing while a
  drop of it is in flight (SD-F5).
- **SD-I15** The marker is never ahead of the contents.
- **SD-I16** Run metadata has two writers, and neither clobbers the other (SD-F3). Every write to another run's
  metadata holds `tableSet` (`TableClaims`' `claimTables`, `markSuperseded`, `markTablesGone` and `recordTargets`, and `MaterializationService.forgetUniquenessPassesLocked`, each re-reading the run under the lock). The settle (`RunLifecycle.runInBackground`) merges
  into the settling run's own record outside `tableSet`, as a conditional transition that applies only while that
  run is still active, so it never writes a committed run; a mark it could race (a superseded mark written while the
  run was `MANIFEST_ROWS_READY`) sits on a run that ends failed or cancelled, whose entries no load binds, and an
  active run's uniqueness passes are never relied on (`forgetUniquenessPassesLocked` documents this).
- **SD-I17** `VALID_TRANSITIONS`; SD-X1 one active run per version slot (or package); SD-X2 the lease; an aborted run does not start
  a swap (SD-R1).
- **SD-I18** Two packages never build one location at once.
- **SD-I19** A table a replica acknowledged retired is neither read nor newly bound there until withdrawn (only if SD-H5
  is built).
- **SD-I20** Only Publisher writes a marker; every carrier holds it verbatim; one codec reads it.
- **SD-I21** Copy-bound facts live exactly as long as today until the binding moves; version slot facts survive an eviction.
- **SD-I22** Only legal version slot moves (§1.5).

### 1.4 Ownership

Status: open (SD-HO-K1–SD-HO-K12, Appendix A.4), not built. On `main`, host ownership is the three homes ORed in `Environment.isHostOwned`, plus the row, that
§1.4.1 describes; nothing of SD-H1–SD-H6 has shipped. Every public name in this section is _(pending)_.

Three attributes answer three questions. They are kept apart, and reclaim joins them.

| Attribute | On          | Values                                                  | Decides                                                                                         |
| --------- | ----------- | ------------------------------------------------------- | ----------------------------------------------------------------------------------------------- |
| `owner`   | VersionSlot | `standalone` \| `host:<id>`                             | who controls the version: binding sources, which runs it accepts, the contract, input authority |
| `ownedBy` | StoredTable | `package` \| `versionSlot` (from the package's `scope`) | who reclaims the table                                                                          |
| `mode`    | Run         | `auto` \| `orchestrated`                                | who instructed the run, and so whose tables it named                                            |

Publisher reclaims a table only if the run that wrote it was `auto`, and only for a `standalone` version slot or a version slot
adopted after that run. Unversioned packages have no owner (no version row) and keep today's rules: a
`manifestLocation` on one is an external binding that refuses an auto run, and instructed runs stay accepted.

#### 1.4.1 The owner and its policy

```ts
// versions/version_owner.ts (pure)
type VersionOwner = { kind: "standalone" } | { kind: "host"; hostId: string }; // "legacy" for pre-existing marks
interface OwnerPolicy {
  bindingSources: ReadonlySet<
    "live" | "run_store" | "external_manifest" | "simulated"
  >;
  clearServes: "run_store_or_live" | "live";
  acceptsAutoRun: boolean;
  acceptsInstructedRun: boolean;
  capturesContract: boolean;
  inputAuthority: "local" | "host";
  reclaimer: "publisher" | "host";
}
function ownerPolicy(o: VersionOwner): OwnerPolicy;
```

|                             | `standalone`                                  | `host:<id>`                                         |
| --------------------------- | --------------------------------------------- | --------------------------------------------------- |
| binding sources             | run store, external manifest, live, simulated | external manifest, live                             |
| a clear serves              | run store, else live                          | live                                                |
| auto run, scheduler         | yes                                           | no (409, skipped)                                   |
| instructed run              | implicit adopt until SD-H4, then 409          | yes                                                 |
| contract                    | captured here                                 | the host's `contractLocation`                       |
| input authority             | local check and re-check timer                | a host refusal stands until a newer record heals it |
| reclaims what only it reads | Publisher                                     | the host                                            |

Every host-vs-standalone branch (today: three homes ORed in `Environment.isHostOwned`, the copy's `manifestLocation`, its materialization's host mark and the environment's `hostOwnedVersionKeys`; and the row's `hostOwned`, read on its own elsewhere, as `reclaimSupersededGenerations` does) asks
`ownerPolicy(versionSlot.owner)`. "An external manifest is bound" stays a separate binding-state question: sites that used
`manifestLocation` as an ownership proxy ask both explicitly. `manifest_path` stops implying an owner.

#### 1.4.2 Declaration (v1 only)

The owner is a v1 field and nothing about it lands on `/api/v0`, which v1 freezes
([publisher-v1.md, step 4](../publisher-v1.md#step-4-ship-apiv1): "Everything below lands on `/api/v1`, never on
v0"). In precedence order: the v1 publish body's `owner` _(pending)_; the v1 environment attribute
`defaultVersionOwner` _(pending)_, settable in `publisher.config.json` and at environment create; else `standalone`.
A re-publish of identical content never changes the owner; one naming a different owner answers
`409 VERSION_OWNER_CONFLICT` _(pending)_. There is no host-id header: a stale writer (an old control-plane
replica, a developer's curl) is stopped by `If-Match` on the version's `revision`, which every owner change
advances. The gateway decides who reaches the route; Publisher does not authenticate the host.

On v0 nothing changes: a version a host binds or instructs a run on is marked host-owned as today, and v0 keeps that
behaviour until it is removed at 1.0.0.

#### 1.4.3 Transitions (composite 9)

A transition is a write of the `owner` field on v1's `PATCH …/versions/{v}` _(pending)_, with `If-Match` on
`revision`, as [v1's decision A6](../publisher-v1.md#6-decisions) routes every state change of a version ("state
changes are fields"). No new route.

| Transition | `PATCH` body and preconditions                                                                                                                             | Effect                                                                                                                                    |
| ---------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------- |
| adopt      | `{owner: host:<id>}` (and optionally `manifestLocation`) on a `standalone` version; no active `auto` run (`409 VERSION_BUILDING`, _pending_); not archived | drop the run-store binding; go live or bind the body's `manifestLocation` in the same step; report live only after the recompile succeeds |
| release    | `{owner: standalone}`; no active instructed run                                                                                                            | the external binding stays; applied binding records drop; input authority returns local; one re-check                                     |
| transfer   | `{owner: host:<other>}` on a host-owned version                                                                                                            | nothing else moves                                                                                                                        |

**Amendment to v1, approved by the maintainer on 2026-12-16 (SD-Q10).** v1 decided that "a version a host has bound stays
host-owned": once a host binds a version with a `manifestLocation`, the server never binds its own runs' tables to
that version again ([publisher-v1.md, Materialization and serving (2026-11-17)](../publisher-v1.md#materialization-and-serving-2026-11-17)).
Step SD-H4 below reverses that on v1: ownership comes only from the declared `owner`, so a `manifestLocation` bound on a
`standalone` version is an external binding that leaves the owner alone, and a clear returns the version to its own
run store rather than to live. Until SD-H4, and on v0 always, a manifest bind that binds, or an instructed run, on a
`standalone` version adopts it as `host:legacy`, written by the transition under `versionSlot` and counted
(`version_owner_implicit_adopt_total`, _pending_). After SD-H4 (breaking, v1 only): a bind on a `standalone` version
leaves the owner alone, and an instructed run or a binding-record push to one answers `409 VERSION_NOT_HOST_OWNED`
_(pending)_. A version a host has bound need not stay host-owned, and [publisher-v1.md's decision](../publisher-v1.md#materialization-and-serving-2026-11-17) now states the amended rule.

#### 1.4.4 The marker

Hosts keep echoing the ledger in `buildInstructions.ledger` (delta-planner D2 as corrected); standalone reads its
marker from its bound manifest; one `DeltaMarker` and one codec per home read both. SD-M1 (additive): `LedgerEntry`
gains `v: 1` and `check` (sha256 of its canonical JSON without `check`) _(pending)_; an echoed entry whose `check`
fails keeps its core fields, drops its extension chain, and warns `ledger-entry-rewritten` _(pending)_ once per
lineage. The host's obligation is unchanged: store the entry whole and echo it.

#### 1.4.5 The retire handshake (on the shelf, SD-HO-K6)

Built only if a host shows that comparing `boundManifestDigest`, plus drop guard (a), is not enough for it. Then: `POST …/environments/{env}/retirements` (idempotent per `retirementId`; same id, other tables:
`409 RETIREMENT_CONFLICT`), `GET …/retirements/{id}` (`held` | `released`, `heldBy`), `DELETE` to withdraw
_(all pending)_. A table is `released` on a replica when, re-checked under the drop's locks: no loaded copy binds
it; no registered unarchived version's manifest names it; no committed run of a loaded version names it;
v1's grace, `materialization.reclaimGraceSeconds` (twice the longest query timeout, with a one-hour floor), has
passed since its last unbinding here, stamped by one writer `noteUnbound`, rather than a second grace rule of its
own; and no active run or extract build reads it. A bind that adds a held
table (judged against the version slot's persisted last-bound table set, never its URI), or names a released one, answers
`409 TABLE_RETIRED` _(pending)_. State lives in the local `publisher.db`; `/status` gains `bootId` _(pending)_,
and the host re-POSTs outstanding retirements to a replica whose `bootId` changed. Standalone reclaim keeps
conditions 1 and 3 only (SD-HO-K12).

### 1.5 The VersionSlot's runtime state and the binding

Status: planned. The VersionSlot's fields and `VersionPhase` are SD-P3 (0.27.0); the binding's one writer is SD-P6 5b/5c (0.27.0);
SD-K-D3's move of the binding to the VersionSlot is in the first minor after v1's `/api/v1` ships, once v1's B3 has landed. On `main` the per-version state is the `Environment`
maps listed below, and #2555's not-loaded cause lives in `VersionCache`.

**Fields.** Today's per-version maps in `Environment` (`versionBuilds`, `versionBuildWaiters`,
`pendingVersionReleases`, `hostOwnedVersionKeys`, `transientRetries`, `recheckPrevious`, `lastVerdicts`,
`appliedGenerations`, `compiledCopies`, `recheckByQuery`, `rechecks`, `queryRecheckAt`, `queryRecheckInterval`,
`refusedRechecks`, `refusedRecheckCarried`, `hostRefusals`, `bindRetryAttempts`) and `VersionCache`'s entry become
fields of the VersionSlot:

```ts
class VersionSlot {
  readonly key: VersionSlotKey;
  life: Life;
  owner: VersionOwner; // owner absent on the unversioned version slot
  contentHash?: string; // guards retained verdicts (SD-I12)
  phase?: VersionPhase; // absent on the unversioned version slot: PackageLifecycle owns it
  problems: VersionSlotProblems; // transient, degraded, unread, refusedReload, bindFailure (records)
  inputs: {
    appliedGeneration?;
    lastVerdicts?;
    hostRefusals?;
    queryRecheck?;
    refusedCarried?;
    recheck?;
  };
  retries: Map<RetryWork, TransientRetry>;
  timers: Disposables; // every timer this version slot owns
  builds: { inFlight: number; waiters: Array<() => void> };
  copies: {
    accepted?: WeakRef<Package>; // the copy a load accepted; not necessarily the resident one
    loadingBeside?: WeakRef<Package>;
    retired: Package[];
  };
  binding: Binding;
  plan: Plan;
  lock: Lock;
  apply(event: VersionSlotEvent, held: VersionSlotHeld): void; // the only mutator; checks LEGAL_FROM
  forget(held: VersionSlotHeld): void; // disposes timers; part of every delete
}
```

The resident copy is `VersionCache.peek`, never mirrored. Retention is unchanged (the memory governor's eviction
order depends on it). `apply` takes a `VersionSlotHeld`, so every move happens under `versionSlot`. Each of today's eight cleanup
paths maps to one named event that clears exactly today's subset (`recordDiscarded`, `inputsReset`,
`packageRetired`, `hostMarkCleared`, `delete`, `packageRemoved`), until SD-P3-B makes every delete forget everything.

**`VersionPhase`** mirrors #2555's not-loaded cause as data beside the phase, so the wire enum maps 1:1. Deletion
is `life`, not a phase.

```ts
type VersionPhase =
  | { kind: "registered"; cause: NotLoadedCause | null }
  | { kind: "loading"; superseded: number; prior: NotLoadedCause | null }
  | { kind: "serving" }; // archived is read from the row, never mirrored
```

| Event                                 | From → to (mirroring `versions/version_cache.ts` at the base)                                                                                                                                                                 |
| ------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `register`                            | a new VersionSlot object → registered(null); never a dead version slot (a republish is a new object)                                                                                                                          |
| `beginLoad`                           | registered → loading (the cause is kept and still reported during a retry)                                                                                                                                                    |
| `superseded`                          | loading → loading (+1)                                                                                                                                                                                                        |
| `loaded`                              | loading → serving (cause cleared); serving → serving (a load's copy replaces a placed one: mirrored, flagged, SD-RS-D17)                                                                                                      |
| `placed`                              | registered or loading → serving (the load stays in flight); serving → serving (no-op, newcomer released)                                                                                                                      |
| `loadFaulted(e)`                      | loading → registered(load_failed), only for a version fault not overtaken; serving → no-op                                                                                                                                    |
| `loadAborted`                         | loading → registered(prior), including a load overtaken by an evict; serving → no-op                                                                                                                                          |
| `evicted(cause?)`                     | serving → registered(cause, else the last recorded cause): a cause-less evict keeps a stale `load_failed`, as `VersionCache.evict` does, pinned by SD-G1; a failed rebind passes `bind_failed`; loading or registered → no-op |
| `detached(cause?)`                    | serving → registered, as `evicted`, but the copy moves to `copies.retired` for the build holding it (`VersionCache.detach`)                                                                                                   |
| `replaced`                            | serving → serving (the beside swap, `replaceIfGeneration`)                                                                                                                                                                    |
| `restoreNotLoaded(prior)`             | registered → registered(prior) after a rolled-back change, unless a newer non-`load_failed` cause was recorded since (`VersionCache.restoreNotLoaded`)                                                                        |
| `recordApplied(g)`, `recordDiscarded` | any → same                                                                                                                                                                                                                    |

A reload beside the served copy is not a phase event; `/status`'s `loading` and `loadingSince` keep coming from
`PackageLoadTracker`. `LEGAL_FROM` is strict under test, and production logs a violation (SD-N3). A version slot is `forget`-ed
when it dies, timers included.

**The binding belongs to the VersionSlot (SD-K-D3).** Today its facts are split three ways: per copy (`BindingLifecycle`),
per version in `Environment`, and in the row. Two copies of one version slot can disagree. In the target the VersionSlot's
Binding holds what is bound (database entries, extract generations, URI, digest, status, revision) with one
writer, and each Copy holds only the immutable `Snapshot` it compiled over, so a draining retired copy reads what
it pinned. Until the move (SD-P6), the per-copy binding facts (`boundManifests`, `storeBindingReads`,
`settledVersions`, `storeUnreadCopies`, the refused-recheck timer's copy) are mutable fields of the Copy, written
only under `versionSlot`; that transitional placement replaces today's three `WeakMap`/`WeakSet`s and keeps their
lifetime. The move needs 5c (PR A, #2540, has merged), ideally K-E (cost, not correctness), and keeps the commit's
own-version-slot bind before MANIFEST_FILE_READY (`ManifestCommitter.commit`, which loads the run's manifest through
`Environment.loadRunManifest`, and `ManifestCommitter.rebindOwnVersionIfMoved`, which rebinds through
`Environment.rebindVersionFromStore` once the run is MANIFEST_FILE_READY).

### 1.6 The run aggregate and the host contract

Status: the per-worker guarantees and the point fixes below are on `main` (SD-R1–SD-R3 since 0.26.1, #2632). SD-D4's
obligation is written in [host-integration.md](../host-integration.md#what-a-host-must-not-do). The fence (SD-D3) is decided, not built.

**Guaranteed per worker:** the lock hierarchy; SD-X1 and SD-X2 per store; a swap leaves the old table or the new one; one
extract build per address wins (SD-X3); the host-owned refusals; a package unload aborts its runs, bounded by
`settleWithinMs`. **Added by point fixes:** an aborted run does not start a swap, though an abort during the swap
can land (SD-R1); an abort cancels the warehouse job where the dialect allows (SD-R2); the single-active 409 names the
active run in `details.activeMaterializationId` and `details.activeVersion` (SD-R3, SD-D2).

**Standalone topology:** one process per store, one writer per warehouse table. Nothing detects or supports a
second standalone replica. Multi-replica coordination exists only where a host that runs several workers needs it.

**The host's obligations** (SD-D4): never have two workers write one stored table at once. The race is a host's
own: when a host moves a package to another worker, a run create it sent to the old worker can time out at the host
yet have been accepted, so two workers build one physical name. Publisher cannot see across workers; the host's
side of it is written in [host-integration.md](../host-integration.md#what-a-host-must-not-do).

**The narrowed fence (SD-D3, scope only):** `buildInstructions.fence` and `host_fence` _(when built)_, checked at an
extract generation claim (inside the DuckLake transaction), at in-place writes (deltas, in-place full refreshes at
the serving name; atomic only on Postgres and DuckDB), and on a stale commit or ledger advance (Publisher echoes the
epoch, the host refuses the stale one). Stored tables on BigQuery and Snowflake rely on the fresh generation. Built
after K-E, outside the flip release, and only with a host that will check the epoch.

---

## 2. Locks

Status: the ranks, names and the acquisition point are decided (SD-K-D1, SD-B1) and planned for SD-P2a (0.27.0). The "Today"
column of §2.1 is what is on `main` after 0.26.1's #2632: the locks are maps keyed by name, held in the order
environment (SD-L0) → connections (SD-L1) → package (SD-L2) → version (SD-L3) → version files (SD-L3′), then the package's table lock
(SD-L4) and the owned-name lock (SD-L5). On `main` that order is written in comments (`environment.ts`, at
`packageMutexes`) and in `service/materialization/run/README.md` ("Lock order"); one check enforces part of it:
`assertNoOwnedNameHeld` (`table_ownership.ts`), called by `TableClaims.withTableLock`, `withOwnedNameLock` and
`withOwnedNameLockOrRefuse`, throws under test and logs an error in production when one of them is taken while an
owned-name lock is held.

### 2.1 Ranks

Rank follows depth in the tree (SD-K-D1). Peers of one rank are taken in identity order.

| Rank | Lock               | Today                                                                                                                                                                                    | Lives on                                                                                                                                                     |
| ---- | ------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| 5    | `server`           | none (unlocked map)                                                                                                                                                                      | Server root; registry inserts and removals only                                                                                                              |
| 10   | `environment`      | SD-L0 (per-name map in `EnvironmentStore`, dropped when unused; load and reload since #2598, 0.26.0; create, PATCH and delete too, keyed by the folded name, since SD-F8, #2632, 0.26.1) | Environment                                                                                                                                                  |
| 20   | `connections`      | SD-L1                                                                                                                                                                                    | ConnectionSet                                                                                                                                                |
| 30   | `package`          | SD-L2 (map on `Environment`, keyed by the folded name since SD-F12, #2632, 0.26.1)                                                                                                       | PackageNode; directory, unversioned copy, version slot registry, `latest`                                                                                    |
| 40   | `versionSlot`      | SD-L3 (map on `VersionService`, folded package and the version's spelling key)                                                                                                           | VersionSlot                                                                                                                                                  |
| 45   | `versionSlotFiles` | SD-L3′ (map on `VersionService`, folded package and version folder)                                                                                                                      | VersionSlot; kept until SD-P2c moves the restore and `PUT …/manifest`'s load, compile and fetch out of `versionSlot`, then folded into `versionSlot` (SD-B2) |
| 47   | `packagePlacement` | `Environment.withPackagePlacement` (a map on `Environment`, folded name; #2345, 0.27.0): a new version's folder placement, and a package delete from moving the folder aside until its rows' delete settles | PackageNode; taken inside `versionSlotFiles` by a publish and inside `package` and every `versionSlot` by a delete; only `storeConn` is taken under it |
| 50   | `tableSet`         | SD-L4 (process `KeyedLock`, `envId\|package`)                                                                                                                                            | the package's TableSet; also the one writer of run metadata                                                                                                  |
| 60   | `tableName`        | SD-L5 (process `KeyedLock` by `leafKey`; a caller drop try-takes it and refuses 409 since SD-F15, #2620, 0.26.0)                                                                         | the root `nameClaims` entry; allowlisted waiting lock until SD-B5's second step                                                                              |
| 68   | `adminSchema`      | on `main` since 0.26.0 (SD-C3, #2620)                                                                                                                                                    | Postgres advisory lock per schema: `deleteSchema` exclusive, every table write shared; try-or-refuse 503 `LOAD_BUSY`                                         |
| 70   | `adminTable`       | catalog-admin advisory lock                                                                                                                                                              | Postgres; cross-process, try-or-refuse 503 `LOAD_BUSY`, keeps `maxWaitMs`                                                                                    |
| 85   | `themeStore`       | SD-L8                                                                                                                                                                                    | ThemeStore; takes `storeConn`                                                                                                                                |
| 93   | `duckdbInstance`   | SD-L9                                                                                                                                                                                    | the root `duckdbFiles` entry; reentrant by context                                                                                                           |
| 95   | `storeConn`        | SD-L6                                                                                                                                                                                    | Store; leaf                                                                                                                                                  |
| 96   | `statementGate`    | SD-L7                                                                                                                                                                                    | ConnectionHandle; leaf, reentrant by context                                                                                                                 |

Unranked: the claims SD-X1–SD-X4 and the root set-aside lock (try-or-refuse, never in the held set); the admission slots;
the Binding's `commitChain` and the Plan's `refreshChain` (short inner chains that take no lock; SD-B3 defers ranking
them).

### 2.2 One acquisition point, and its strength (SD-B1)

```ts
// service/locks/: the only module that imports async-mutex or builds a promise-chain lock
locks.with(free: Free, scopes: Scope[], fn: (held: Held<...>) => Promise<T>): Promise<T>;
locks.within(held: Held<...>, deeper: Scope[], fn: (held: Held<...>) => Promise<T>): Promise<T>;
locks.detach(fn: (free: Free) => Promise<void>): void;
```

- A scope names an aggregate object. `locks.with` sorts by rank then identity, takes each object's lock field, and
  re-checks each dead mark (and its ancestors'). Every composite declares its outer scopes up front.
- **`locks.within`** takes scopes strictly deeper than every held rank, for the length of its callback only, and
  hands back the extended token. It is the minimal form of the `held.extend` SD-B3 deferred, needed because composites
  5 and 6 hold `versionSlot` across DROPs while taking `tableSet` twice, briefly (SD-N6). Composite 6 also decides its
  `tableSet` work late: it reads keep set and claims, then locks and re-checks what it read.
- `locks.with`, `locks.within` and `locks.detach` hand out `Free` and `Held` tokens, but they are not threaded through every acquiring signature: SD-P2b, which would have done that and replaced the `_xxxLocked` convention, is dropped (SD-Q11). The `_xxxLocked` convention stays; the test-only held set below catches a wrong nest, and v1's B1 makes the order an optimization.
- `locks.detach` hands a fresh `Free` to background work: `runInBackground`, `trackBackgroundWork` and every `void`
  spawn go through it. Only adapters (routes, MCP, the scheduler tick, boot, timers) call `locks.root()`.
- **Lint:** only `service/locks/` touches mutexes; no module-level domain map outside a registry field (allowlist,
  shrink-only); no outer `Free` or `Held` captured inside a callback or stored in a field; no held token escapes.
- **Test-only assertion:** under `NODE_ENV=test`, an `AsyncLocalStorage` held set fails any acquire whose rank is not
  above every rank the context holds (a same-or-lower-rank nest, or a reentry); `locks.within`'s in-order nest
  passes. **Nothing new runs in production:** no setting, metric, mode, reentry grace or `LockReentryError`. The one
  order check on `main`, `assertNoOwnedNameHeld`, keeps its production log: it is the only production signal of a
  lock-order fault, so SD-B1 keeps it (logged, never thrown) rather than deleting it with the old checks.
- **Strength:** lint-strength. TypeScript has no affine types, so a captured outer `Free` type-checks; the capture
  rule catches the direct case and the test assertion catches nesting through any helper across the suite.

### 2.3 Rules

Status: the target rules. On `main`: rule 3's two named exceptions are still there (SD-P2c moves them). Rule 4
holds for the version reclaim and the owed reclaim since SD-F5 (#2620, 0.26.0): their DROPs run under the version lock
(SD-L3; SD-L2 then SD-L3 on the retry path, `retryVetoedReclaims` → `reclaimVersion`), with `tableSet` released by
`TableClaims.withDropClaims`. It does not hold for four other paths, which drop under every lock they hold: the rename reclaim (`reclaimRenamedTables`) and the superseded-generation reclaim (`reclaimSupersededGenerations`) decide and drop under the run lock (SD-L3 then SD-L4 for a version; SD-L2 alone, with no `tableSet`, for an unversioned package), the swept-run reclaim
(`reclaimSweptRunTables`) under SD-L2 then SD-L4, and the caller drop (`drop-materialized-table`) under SD-L2, SD-L4
and SD-L5. Rule 8 is what `deletePackage` and `reclaimVersion` already
do; the other entry points are listed under it. Rules 1, 2, 5 and 6 need
SD-P2a.

1. Every lock is a field on its aggregate, which is never replaced; its rank is the aggregate's depth.
2. A dead aggregate answers `Gone`; a delete marks dead while holding the lock and removes the entry afterwards.
3. Long work (compiles, builds, network fetches) runs outside `package` and `versionSlot`: fetch or compile outside,
   re-check inside, install only if still current. Two paths break this today and are moved in SD-P2c: a lazy load's
   restore under the files lock (inside the cache's single-flight, a different async context), and `PUT …/manifest`,
   which holds SD-L3 while it awaits a version load (that takes SD-L3′), compiles and fetches. The single-flight load runs from `locks.detach`, which also starts a fresh test-only held set.
4. Warehouse DROPs owed at publish or by a version reclaim stay under `versionSlot` (a dying package's own tables, composite
   6P, under `package`) (they must precede the new row
   clearing the records, `reclaimOwedNow` and `reclaimOwnedRuns` in `reclaimer.ts`), and are never under `tableSet`: drop claims are recorded and
   cleared under `tableSet` briefly, and run starts are refused for a location being dropped.
5. An effect on another aggregate is either inside a named composite (§3.1) or an after-release event (§3.2),
   labelled as a behaviour change wherever it moves work out of a lock.
6. Background work starts from `locks.detach` and holds no lock it did not take.
7. No identity change moves a hashed name.
8. **Runs settle before locks.** Every delete and every whole-version or whole-package reclaim (composites 1, 2, 5
   and 6, today's archive and delete hooks that SD-E3 would have replaced, and the version reclaim's retry, `retryVetoedReclaims`) aborts or waits out the target's
   runs or builds with no lock held (`abortPackageRuns`, `versionBuildsSettled`, as `deletePackage` and
   `reclaimVersion` do today), then takes its locks and, for a delete, aborts again without waiting. A run still
   active then fails a fail-closed reclaim rather than being skipped. The run-scoped reclaims (`reclaimRenamedTables`,
   `reclaimSupersededGenerations`, `reclaimSweptRunTables`) and the caller drop do not settle anything: they decide
   under the run lock and skip, or refuse 409, while a run of the package is active. They are reclaim entry points
   all the same, so closing the list of composites (SD-N1) must give each a composite or name it as an exception;
   until then rule 4 does not hold for them (status above).

---

## 3. Composites and events

Status: the composites and events are the target protocol (SD-P2a and SD-P5; closing the lists is open, SD-N1). Composite 8's one run-lock shape and SD-E3 were SD-P4's and SD-P5's and are dropped (SD-Q11): today's run locks and archive and delete hooks keep that work until v1's B1. Parts are
on `main` in today's locks: composite 2's "take every version's lock before removing anything" (SD-F13, #2632, 0.26.1);
composite 6's two-phase drop claims, keyed by `leafKey`, at both reclaim entry points (SD-F5, #2620, 0.26.0); composite 7
for `setLatest` and the versioned PATCH (SD-F9(i), #2632, 0.26.1). Composites 1 and 6P, composite 2's fail-closed mode
and SD-F9(ii)'s abort are planned for 0.27.0 (SD-F7, SD-A7, SD-N7, SD-C2); composite 9 is SD-P3's; the events are SD-P5's.

### 3.1 Named composites (the closed list, SD-N1)

| #   | Composite                                                               | Scopes, in order                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| --- | ----------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 1   | Environment delete                                                      | (a) environment: mark `deleting` (lookups 404), release. (b) no lock: settle every package's runs. (c) composite 2 per package, fail-closed, with its step (e) skipped. (d) environment: delete rows and directory, mark dead, release; then `server`: remove the entry                                                                                                                                                                                                            |
| 2   | Package delete                                                          | (a) package: mark `deleting`, drop the configured-publish retry, release. (b) no lock: abort and settle runs (`abortPackageRuns`, as `deletePackage` does), and, in fail-closed mode, wait out every version slot's builds (`versionBuildsSettled`); after (a) no run of the package starts. (c) package → version slot × all: abort again unwaited; mark every version slot `deleting`. (d) reclaim, by mode (notes). (e) environment: remove the entry, once the package is dead |
| 3   | Environment PATCH                                                       | environment → connections → package × affected                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| 4   | First publish                                                           | package → version slot                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| 5   | Owed-drop publish                                                       | version slot → within(tableSet) record drop claims → DROP under `versionSlot` → within(tableSet) clear                                                                                                                                                                                                                                                                                                                                                                             |
| 6   | Version reclaim                                                         | no lock: settle the version slot's builds (rule 8) → version slot → (a fail-closed package delete enters here instead, holding the version slot, with its builds already settled: Appendix B) → within(tableSet): read keep set and claims, record drop claims → DROP under `versionSlot` → within(tableSet): clear (in a `finally`)                                                                                                                                               |
| 6P  | Package reclaim _(new, for SD-C2 and SD-A7)_                            | package (held by composite 2, or taken by its detached pass) → within(tableSet): read claims, record drop claims → DROP under `package` → within(tableSet): clear                                                                                                                                                                                                                                                                                                                  |
| 7   | Move latest: `setLatest`, the versioned PATCH, the on-publish promotion | package (the on-publish promotion: its new version slot)                                                                                                                                                                                                                                                                                                                                                                                                                           |
| 8   | Run start _(today's run locks; the one shape was SD-P4's, dropped)_     | package (unversioned) or version slot → tableSet → SD-X1 claim                                                                                                                                                                                                                                                                                                                                                                                                                     |
| 9   | Owner transition and host bind                                          | version slot → tableSet                                                                                                                                                                                                                                                                                                                                                                                                                                                            |

Each composite's notes (what it re-checks, its failure mode, what it changes) are in [Appendix B](#appendix-b-composite-detail).

**Not composites.** A plain publish takes `package` briefly to insert the version slot (the create pattern), then works
under the new `versionSlot`. Contract capture, `reloadVersionInputs` and the re-check take SD-L2 then SD-L3 today; they move to
`versionSlot` alone only once composite 2 holds every version slot (SD-F13). The swept reclaim keeps `package` (SD-P4's single run shape is dropped), because its versioned-or-not choice reads `isVersioned`, which a first publish flips.

### 3.2 After-release events

Each carries typed identities (never a name, so a deleted environment is not resurrected) and starts from
`locks.detach`. An event whose aggregate is dead is dropped. (The `VersionSlotEvent`s of §1.5 are in-aggregate moves, not
these.)

| #                                                              | Event                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     | Replaces                                                             | Kind                                                                                    |
| -------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------- | --------------------------------------------------------------------------------------- |
| SD-E1                                                          | `connectionsChanged(env, g)`: each PackageNode compiles its refreshed plan outside `package` against (content, generation) and installs it under `package` only if the generation is still current, using the union of connections changed since the plan's generation                                                                                                                                                                                                                                                                                                                                                                                                                    | the unlocked plan refresh and the stale SD-L1 → SD-L2 comment        | behaviour change: the install takes `package`; the union is SD-F6's fix made structural |
| SD-E3 _(dropped, SD-Q11: today's hooks, below, keep its work)_ | `versionSlotArchived(versionSlot)`: settle (rule 8), then composite 6 on that live archived version slot. `versionSlotDeleted(package, key)`: (1) no lock: settle the version's builds; (2) `package`, briefly: if a live version slot holds the key (the id was published again, and its publish ran composite 5), stop; else insert a `deleting` tombstone VersionSlot for the key and take its lock; (3) composite 6 under the tombstone; (4) mark it dead and remove it under `package`. A republish meets the tombstone only during (3), the locked phase, and waits, as it waits on SD-L3 during today's reclaim; during the settle it proceeds and composite 5 covers it, as today | the archive and delete hooks' background reclaim that re-takes SD-L3 | neutral (the best-effort whole-package case is composite 2's labelled change)           |
| SD-E6                                                          | `latestMoved(pkg)` → the scheduler re-arms                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                | the scheduler reading `latest` unlocked                              | behaviour change (re-arm timing)                                                        |

**These events are the interim, in-process form of v1's transactional outbox.** [publisher-v1.md](../publisher-v1.md#principles)
(§3.5, principle 6) enqueues follow-on work in the same transaction as the commit that causes it and replays it
after a crash; its track B1 puts `bindings.changed` and `tables.superseded` there, and the reclaim worker runs from
it. B1's outbox replaces SD-E1 and SD-E3; this design builds no second mechanism beside it. Until then the events live
in memory and do not survive a crash, and what recovers today is a restart:

- **SD-E1** (a connection change refreshes plans): nothing is owed across a restart, because boot loads each
  environment from its current connections and compiles every package's plan afresh.
- **SD-E3** (reclaim after an archive or a delete): `Reclaimer.reclaimArchivedVersions`, run once at startup,
  finishes every archived or deleted version whose own auto-runs are still recorded, and `retryVetoedReclaims`
  tries again after a later commit of the package. A table a crash left behind is dropped then rather than leaked.
- **SD-E6** (the scheduler re-arms after `latest` moves): nothing is owed: the scheduler's tick reads the schedules
  again on every sweep, at boot included.

A run's commit keeps binding its own version slot, and rebinding the package's other loaded version slots, inside the commit: moving
that out would break MANIFEST_FILE_READY read-your-writes and open a window where a `scope: package` table is
swapped while another version slot's binding carries the old schema. The run abort stays inside composite 2.

---

## 4. Modules and seams

Status: planned, not built. None of the files or directories in §4.1 exist on `main` except those that exist today
(`environment.ts`, `environment_store.ts`, `environment_ports.ts`, `package/`, `versions/`, `materialization/`).
`registry_keys.ts` and `package_node.ts` are SD-P1's (planned); the layer moves are SD-P1L, the seams SD-P7.

### 4.1 Module map

```
service/
  locks/                     Lock type, locks.with/detach/root, Free/Held, the test-only held set (SD-R17)
  core/                      leaf utilities (SD-R13)
  environment_store.ts       the Server root: registries, server lock
  environment/               (directory name pending)
    environment.ts           Environment aggregate: composition, package/version loading; the facade
    package_node.ts          PackageNode: version slot registry, latest, scope, schedule, lifecycle, composites 2/4/7
    version_slot.ts                  VersionSlot, VersionSlotKey, VersionPhase, VersionSlotEvent, LEGAL_FROM; imports nothing in environment/
    inputs_coordinator.ts    contracts, binding records, re-checks, degraded status (reads/writes versionSlot.inputs)
    binding/
      binding_sources.ts     BindingSource → SourcedEntries (live, runStore, host, replaced, simulated)
      binding_coordinator.ts rebind(): one BindPolicy table, then prepare + commit
    connection_set.ts        ConnectionSet (connections lock), generations, retired generations
    plan_refresh_queue.ts    the SD-E1 queue: running count, retry, backoff, close
    package_workspace.ts     install, stage, swap, rollback, model-file and publisher.json writes, one assertWritable
    status_projection.ts     the per-environment /status slice and …/packages/{pkg}/status; holds no state
  environment_ports.ts       adapter-facing roles (EnvironmentView)
  package/                   the Copy (`Package` class) and its extracted siblings
  versions/                  version rows, files, version_owner.ts; no materialization rules
  materialization/
    run/table_claims.ts      TableClaims as today (SD-P4's TableSet is dropped): claims, drop claims, run metadata
    run/run_history.ts       readRunHistory (I/O), moved from versions/
    domain/serving_line.ts   newestServingEntries, newestIncrementalEntries, tableIdentity, scope rules (pure)
```

**Direction inside `environment/` (SD-R16):** `version_slot.ts` imports nothing in the directory; the coordinators import
`version_slot.ts` and port types, never each other; only `environment.ts` and `package_node.ts` compose them. Coordinators
hold no state of their own: they act on aggregate fields with held tokens.

### 4.2 Seams

- **Inputs (`InputsCoordinator`).** Owns contracts, binding records, re-checks (`recheckVersion`), the refused-recheck
  timer and degraded status, through `versionSlot.inputs`, `versionSlot.copies` and `versionSlot.problems`. A Copy gets one `InputsPort`
  at construction, replacing the pushed setters (`setInputVerdictsListener`, `setInputRecheck`). With SD-HO-K10,
  applied binding records persist with the version, and `versionSlot.inputs.appliedGeneration` mirrors the row.
- **Binding (`BindingSources` + `BindingCoordinator`).** The thirteen acquisition sites (`rebindServeBindingsFromLocalStore`,
  `rebindFromReplaced`, `simulateAndBind`, `reloadAllModelsForPackage`, `rebindVersionFromStore`, `bindStoreEntries`,
  `bindLocalStoreOrLive`, `markVersionHostOwned`, `bindVersionManifest`, `restoreBinding`, `loadRunManifest`,
  `rebindPackageFromStore`, `bindManifestUncounted`) call `rebind(versionSlot, source, reason)`. It applies one
  `BindPolicy[source.kind]` (transient-unread hold, unchanged skip, retry, restore on refusal, deadline), checks
  `ownerPolicy(versionSlot.owner).bindingSources`, then **prepare** (recompile without installing, `Package.prepareModels`)
  and **commit** (one facade call, `mz.commitBinding`, over PR A's `commitNow`). If prepare throws, nothing changes.
  `prepareModels` is transitional: BU-P1 (the pin emits the relation map) deletes it, and after K-E `commitBinding`
  is one store commit.
- **Connections (`ConnectionSet`).** Owns the connection state and `connections`. A change that forces reloads emits
  SD-E1 and never takes `package` itself; composite 3 is the one path that nests `connections` → `package`.
- **Plan refresh (`PlanRefreshQueue`).** Gets a `refresh(pkg)` port and a "dead?" predicate.
- **Installer (`PackageWorkspace`).** Owns the package-directory work under `package` and one `assertWritable`
  called at today's four points with today's refusal (not pushed into file primitives, which a version publish
  uses); merges the two `STAGING_DIR_NAME` constants.
- **Status (`StatusProjection`).** Reads `PackageLifecycle`, version slot phases and problems, and the binding status (only
  after 5c gives it one writer). Today's six problem registries become two readers.
- **Ports.** `VersionHost<P>` (31 methods, 22 optional) splits into required ports `VersionLoading`,
  `VersionBinding`, `VersionInputs`, `VersionEvents`, plus `VersionLocks` (SD-P2b's tokens, which would have replaced it, are dropped); tests pass a
  `none` instance. `PackageLookup.getEnvironment` returns an `EnvironmentView` of roles (`packages`, `writes`,
  `connections`, `versions`, `info`) covering the 37 methods adapters call. A `ServedPackage` view for the 15
  adapter imports of `Package` comes later (SD-RS-D10).

| Seam                                                                          | Owner                                                         |
| ----------------------------------------------------------------------------- | ------------------------------------------------------------- |
| Query-time decision, binding store, relation map                              | PR A (#2540)                                                  |
| How a build run resolves its upstreams                                        | A2                                                            |
| Generation = build for stored tables                                          | K-E                                                           |
| Where a serving version slot's entries come from, and which call applies them | this design, SD-P6 (5a, 5b)                                   |
| The atomic prepare/commit of one version slot's two tiers                     | this design, 5c, a facade method whose body PR A's store owns |
| `newestServingEntries`                                                        | this design, SD-P7 (moved to `domain/serving_line.ts`)        |

### 4.3 Layering

Status: planned, not built: SD-P1 lands SD-R13–SD-R17 as lint rules with their allowlist (SD-Q13); SD-P1L the layer
order and the moves; SD-P1b the `run/` moves that clear SD-R15's entries. Two checks on `main` already hold the
server's import graph, and this design adds no third:

- **The `publisher/import-direction` lint rule** (`IMPORT_DIRECTION_RULES` in `packages/server/eslint.config.mjs`,
  rules R1–R14 today). Each rule says which files may not import which; `IMPORT_DIRECTION_ALLOWLIST` (46 entries
  today, all materialization's) names today's violations, and `src/import_direction.spec.ts` fails when an entry is
  stale and when the tree has a violation the list does not name, so the list only shrinks. A rule can count
  type-only imports (`allowTypeImports: false`).
- **`src/import_cycles.spec.ts`**: no value-import cycle and no type-only back edge, each held by an exact,
  shrink-only allowlist, both empty today.

The layer order and SD-R13–SD-R17 extend the first. Each SD-R rule becomes one entry of `IMPORT_DIRECTION_RULES`
under the rule's next free number (R15 onward, since R13 and R14 are taken), with type-only imports counted
(SD-RS-D8). The layer order becomes one more entry, "a file never imports a layer above its own", and today's upward
edges become allowlist entries tagged with the phase that removes each, as the materialization entries are tagged
with their step. Cycles stay `import_cycles.spec.ts`'s. Earlier revisions of this design proposed a separate
`src/module_graph.spec.ts` with its own `UPWARD_EDGES` list and a pinned directory-level SCC size; that is dropped.
Its two SCC counts (52, then 41) came from two different, unchecked counts at different granularities, and `main`
measures no directory-level SCC, so this design cites neither. If a directory-level bound is wanted, it goes into
`import_cycles.spec.ts`.

The moves:

- `service/core/` takes the flat `service/*.ts` files that subdirectories import and that import only core,
  `materialization/domain`, `settings` and root leaves, plus those the cheap back edges free (`sessions/timeouts` and
  retrieval defaults into `settings/registry`; `LoadFinding` into `core/findings.ts`; `identity.ts` off
  `versions/version_service`; `http_retry.ts` to root; `duckdb_fatal.ts` to `storage/duckdb/`; `health.ts` injected;
  `unreturned_plan_findings` into `materialization/domain`). Appendix E groups the candidates for review.
- `versions/materialization_scope.ts` splits: pure rules to `materialization/domain/serving_line.ts` (taking a
  structural `RunRecord`), I/O to `materialization/run/run_history.ts`, `runStoreBindingResolverFor` exported from
  `materialization/index.ts`.
- **Rules** _(internal)_: SD-R13 `service/core` imports only core, `materialization/domain`, `settings` and root
  leaves, and reaches `storage` only through an interface (SD-Q7); SD-R14 adapters never import
  `service/environment/*` (start with the 8-file allowlist); SD-R15 `service/materialization/**` never imports
  `service/versions/**` (specs exempt, as the lint rule exempts them); SD-R16 as §4.1; SD-R17 only `service/locks/`
  imports a mutex.
- **The layer order**, top to bottom: adapters; `retrieval`; `service/environment` and the Server root; flat
  orchestrators; `service/package`; `package_load`; subdomains; the model layer (`service/model/`, SD-Q8); `service/core`
  with `materialization/domain`; `storage`; `settings`; root leaves (Appendix E).
- **The 46 allowlist entries stay with materialization-v2 steps 2m/2n/2o** (SD-RS-D13). A phase here removes one only
  if 2n's owner agrees.

This changes SD-P1 (and SD-P0, which it stacks on): the drafted `module_graph.spec.ts` comes out, and SD-P1 lands
SD-R13–SD-R17 as lint rules R15–R19 with today's violations allowlisted, ahead of Appendix E's review (SD-Q13). SD-P1L
adds the layer order as one more entry, with its allowlist, and makes the moves.

---

## 5. Phase plan

Status: the point fixes of §5.1 are on `main` except SD-F7 and SD-F9(ii); the structural phases of §5.2 are not.

No structural phase starts until the 0.26.0 batch (#2598, #2600) has merged. Each phase ships alone with a proof
(a fail-on-revert spec that pauses one side at the racing step through a test seam, or goldens unchanged). **N** =
behaviour-neutral, patch-eligible; **B** = behaviour or contract change, minor.

### 5.1 Point fixes (on today's locks)

| ID     | Bug and risk                                                                                                                                                                          | Cause                                                                                                                 | Fix                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        | Placement as planned, and status on `main`                                                                                                                                                                              |
| ------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| SD-F1  | DuckDB file timer deletes a recreated connection's database; **data loss**                                                                                                            | keyed by a name: the file timer acted on a path, not on the instance that held it                                     | #2611, **decided** (the maintainer re-approved this mechanism, replacing the approved rename-aside, which alone let a recreate join the open instance): at delete, under SD-L1, the delete retires the instance holding the file (its in-flight calls finish; no later connection joins it); a recreate of the same path waits for that instance to close (`LOCKED_REOPEN_WAIT_MS`), then opens empty; `<name>.duckdb` and `.wal` move to `<env>/.retired/<name>.duckdb-<uuid>/`, removed at the drain's release or by the startup sweep. Where the move fails on an open file (Windows), the reopen moves it first or answers a retryable 503 `duckdb_instance_replacing` | 0.26.0 (SD-C1). **On main since 0.26.0** (#2611; follow-ups in #2632)                                                                                                                                                   |
| SD-F2  | A reload undoes a PATCH of `manifestLocation`; **wrong answer**                                                                                                                       | no owner, arguably: `manifestLocation` had two writers, a PATCH and a reload, and the reload read it outside the lock | `installPackage` reads "keep the current `manifestLocation`" under SD-L2, and answers 404 under the same SD-L2 when the package is gone                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    | 0.26.0 if ready, else 0.26.1 (SD-C1). **On main since 0.26.0** (#2612; a follow-up in #2632)                                                                                                                            |
| SD-F3  | `forgetUniquenessPasses` erases a superseded mark; **wrong answer, narrow**                                                                                                           | no owner: run metadata had two writers, one outside the table lock                                                    | run it under SD-L4, re-reading each run; check `RunLifecycle`'s settle writer                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              | 0.26.1. **On main since 0.26.1** (#2632)                                                                                                                                                                                |
| SD-F5  | Version reclaim and owed reclaim decide on an unlocked snapshot of other runs' claims (both call `reclaimOwnedRuns`); **data loss, low likelihood**                                   | an unnamed cross-object operation: a version's reclaim read its package's claims unlocked                             | composite 6's two-phase drop claims, keyed by `leafKey`, at both entry points; SD-L4 not held across DROPs; a host run naming a pending drop gets a transient 409 (contract note)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          | 0.26.1. **On main since 0.26.0** (#2620; both entry points share `reclaimOwnedRuns`, which decides through `TableClaims.withDropClaims`)                                                                                |
| SD-F6  | Two quick connection edits leave a plan stale; **wrong answer**                                                                                                                       | an unnamed cross-object operation: a connection change refreshing packages' plans                                     | accumulate changed connections since the plan's generation at both sites: a load's settle check and `pumpPlanRefreshes`, both through `connectionsChangedSince`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            | 0.26.1. **On main since 0.26.1** (#2632)                                                                                                                                                                                |
| SD-F4  | `deleteTable` skips the destination refusal; `deleteSchema … CASCADE` can drop a late table                                                                                           | none of these: a missing check and a missing lock                                                                     | `deleteTable` (`catalog_admin.ts`) reuses `refuseDestinationSchema` (same code, as `deleteSchema`); `deleteSchema` takes `adminSchema` exclusive and every table write takes it shared (rank 68); held → 503 `LOAD_BUSY`                                                                                                                                                                                                                                                                                                                                                                                                                                                   | 0.26.x, guide line (SD-C3). **On main since 0.26.0** (#2620)                                                                                                                                                            |
| SD-F7  | Environment delete leaks warehouse tables and leaves runs running                                                                                                                     | an unnamed cross-object operation: an environment delete over its packages                                            | composite 1 with composite 2 per package in fail-closed mode (SD-A7 for unversioned); runs settle before locks (rule 8)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    | **0.27.0** (SD-C2). Not on main: planned on SD-P2a's delete protocol                                                                                                                                                    |
| SD-F8  | Environment PATCH or create races a delete; case-variant creates both pass                                                                                                            | keyed by a name: an environment lock keyed by an unfolded name, and no object for a deleting environment              | a mutex field per `Environment` (PATCH, reload, delete; a delete marks closed) and a registry mutex field on `EnvironmentStore` with a `pending` set of folded names (the future `server`); replaces #2598's per-name map, including `getEnvironment`'s cold-load path                                                                                                                                                                                                                                                                                                                                                                                                     | 0.26.x, after #2598. **On main since 0.26.1** (#2632), on today's per-name map keyed by the folded name, not as mutex fields (those are SD-P2a's)                                                                       |
| SD-F9  | `latest` TOCTOU; `setLatest` unlocked; a move during the old latest's package build                                                                                                   | no owner, arguably: `latest` was moved under three different locks                                                    | (i) `setLatest` and the versioned PATCH take SD-L2 alone (composite 7), as built in #2632; the on-publish promotion stays under the new version's SD-L3, through the store's conditional move (`VersionService.publishStagedVersion` takes SD-L2 only for a package's first versioned publish); run start re-checks `VERSION_NOT_LATEST`. (ii) any move aborts the old latest's active `scope: package` auto run                                                                                                                                                                                                                                                           | (i) 0.26.1 (#2632); (ii) **0.27.0** (SD-C2). (i) **On main since 0.26.1**; (ii) not on main                                                                                                                             |
| SD-F10 | Concurrent connection edits lose an update; duplicate check outside SD-L1                                                                                                             | none of these: a read and a check outside the lock                                                                    | read and check under SD-L1                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 | 0.26.x. **On main since 0.26.1** (#2632)                                                                                                                                                                                |
| SD-F12 | Package lock keys not case-folded; data loss on macOS/Windows dev                                                                                                                     | keyed by a name: unfolded package keys                                                                                | fold the package part of the SD-L2, SD-L3, SD-L3′ keys (interim; SD-P2a deletes the maps)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  | 0.26.x. **On main since 0.26.1** (#2632)                                                                                                                                                                                |
| SD-F13 | A package delete removes versions without their locks; the re-check holds SD-L2 needlessly                                                                                            | an unnamed cross-object operation: a package delete over its versions                                                 | `deletePackage` takes every version's SD-L3 under SD-L2 (composite 2, interim); then the re-check and contract capture take SD-L3 only                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     | 0.26.x. **On main since 0.26.1** (#2632)                                                                                                                                                                                |
| SD-F14 | An unversioned run's copy is retired under it                                                                                                                                         | no owner, arguably: nothing owned a copy's lifetime while a run built through it                                      | defer the retired copy's release while a run builds through it                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             | 0.26.x. **On main since 0.26.1** (#2632)                                                                                                                                                                                |
| SD-F15 | SD-L5 keyed by leaf; a caller drop waits on it holding SD-L2 + SD-L4                                                                                                                  | keyed by a name: a leaf, not a table's location                                                                       | keep `leafKey`; the drop try-takes SD-L5 and refuses 409 during a same-leaf build (contract note)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          | 0.26.x (SD-B5 step 1). **On main since 0.26.0** (#2620)                                                                                                                                                                 |
| SD-F16 | Housekeeping: `StaleRecheckError` 500s a joiner; manifest fetch not aborted; scheduler overlap; two untracked reclaim spawns; `unwatch` not joining `setupChain`; stale lock comments | none of these                                                                                                         | one commit each                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            | 0.26.x. **Partly on main since 0.26.1** (#2632: the re-check joiner, `unwatch`, the two reclaim spawns, the lock comments); a manifest read past its deadline aborts since #2603; the scheduler overlap is not verified |
| SD-R1  | No abort check before the swap                                                                                                                                                        | none of these                                                                                                         | `throwIfAborted` before `swapIntoPlace` (`database_build_strategy.ts`); #2632 added only this one. A check before an incremental delta's commit is not built                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               | 0.26.x (SD-D1). **On main since 0.26.1** (#2632)                                                                                                                                                                        |
| SD-R2  | Abort does not cancel the warehouse job everywhere                                                                                                                                    | none of these                                                                                                         | add BigQuery job cancel and Snowflake `SYSTEM$CANCEL_QUERY` where missing                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  | 0.26.x (SD-D1). **On main since 0.26.1** (#2632, a spec per driver: BigQuery and Snowflake already cancelled; no code change)                                                                                           |
| SD-R3  | The single-active 409 names the run only in prose                                                                                                                                     | none of these                                                                                                         | `details.activeMaterializationId`, `details.activeVersion` (v0); `activeRunId` (v1)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        | 0.26.x (SD-D1, SD-D2). **On main since 0.26.1** (#2632)                                                                                                                                                                 |

**The cause column, counted.** Of the eighteen, nine have one of the three modelling causes outright: four are
keyed by a name (SD-F1, SD-F8, SD-F12, SD-F15), four are cross-object operations nobody named (SD-F5, SD-F6, SD-F7,
SD-F13) and one had no owner (SD-F3). Three more (SD-F2, SD-F9, SD-F14) count only if a value with several writers
under different locks is read as having no owner. Six have none of these causes (SD-F4, SD-F10, SD-F16, SD-R1–SD-R3).
So between half (9 of 18) and two thirds (12 of 18) have a modelling cause; the summary says no more than that.

"On main since 0.26.1" means merged after `v0.26.0` for the 0.26.1 release.

Verify before fixing (not verified on `main`): a version reclaim of a `name=` table without SD-L5; a host-owned mark against a load in flight
(SD-H2 fixes it structurally); the SD-L7 → SD-L9 edge.

### 5.2 Structural phases

Status: none of these phases is on `main`; all are planned for 0.27.0 or later (§5.3). SD-P0 and SD-P1 have drafts,
not pushed; nothing below depends on them.

| Phase                                          | Content                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      | Kind                                                                                                  | Depends on                  |
| ---------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------- | --------------------------- |
| **SD-P0 Characterize**                         | SD-G1 (`/status` golden over ~20 DuckDB-only scenarios, incl. the cause, beside, put and package-delete-republish cases) and SD-G2 (facade call trace, ordered per version slot, with a test timer seam), after #2555; the owner matrix (`version_owner_matrix.spec.ts`); the hashed-name golden; specs for environment recreate and the lock-map leaks                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      | N                                                                                                     | 0.26.0 batch, #2555         |
| **SD-P1 Registries and the package attribute** | Narrowed 2026-12-16 (SD-Q5): the registry keys (`EnvironmentKey`, `PackageKey`, one codec each, spelled in 0.27.0: SD-Q1, SD-Q2); the environment registry keyed through its codec; each environment's package registry of `PackageNode`s with `life` and an unset `scope` attribute (SD-Q3), which SD-A6 and SD-K-D5 are written on. No file moves. The rest of the old SD-P1 goes elsewhere: the `VersionSlotKey` codec and the version slot registry to SD-P2a; `life` on the Server root, Environment and VersionSlot to SD-P2a's create/delete protocol; the `VersionService` replacement to SD-P2a, as Appendix F's `rebindRow` (SD-Q4, SD-Q6); the layer moves to SD-P1L. It also carries SD-R13–SD-R17 as rules R15–R19 of the `publisher/import-direction` lint rule, with today's violations on its shrink-only allowlist, in place of the drafted `module_graph.spec.ts` (SD-Q13) | N                                                                                                     | SD-P0                       |
| **SD-P1L Layers**                              | the core, back-edge and SD-R13 moves, and the layer order as an entry of the `publisher/import-direction` lint rule with its allowlist (§4.3), as Appendix E proposes once it is reviewed; SD-R13–SD-R17 are already rules, from SD-P1 (SD-Q13), and these moves shrink their allowlist. Touches only flat `service/` files, `service/core` and the back edges, so it can land during 0.27.0 development                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     | N                                                                                                     | SD-P1; Appendix E's review  |
| **SD-P1b The `run/` moves**                    | `materialization_scope.ts` split into `domain/serving_line.ts` and `run/run_history.ts`, which clears SD-R15's allowlist entries (the rule lands with SD-P1, SD-Q13). Delta-planner D2 reads `newestServingEntries`; it does not hold SD-P1b: whichever merges second rebases onto the other (wave 3)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        | N                                                                                                     | SD-P1; 0.27.0               |
| **SD-P2a Locks as fields**                     | every lock a field (§2.1); SD-L0/SD-L2/SD-L3/SD-L3′ maps deleted, SD-L3′ kept as `versionSlotFiles` (rank 45); dead marks and the create/delete protocol, with today's waits (a create waits on a dying entry; runs settle before locks); `locks.with`, `locks.within`, `locks.detach` at every spawn; mutex-import and module-map lints; the test-only held set; Appendix F's `rebindRow` (SD-Q6)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           | N; **B** for `rebindRow` (Appendix F)                                                                 | SD-P1                       |
| **SD-P2c Long work out of the version lock**   | move a lazy load's restore and `PUT …/manifest`'s load, compile and fetch out of `versionSlot` (fetch outside, re-check inside). Proof: `PUT …/manifest` on a cold version, and a lazy load beside a bind, neither deadlocks. SD-B2's fold of `versionSlotFiles` into `versionSlot` is dropped (SD-Q11): v1's B2 removes the files lock                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      | **B**: a bind or load that held the version lock across its fetch can now be superseded and recompile | SD-P2a                      |
| **SD-P3 The VersionSlot's state**              | the per-version maps become VersionSlot fields with `apply`/`LEGAL_FROM` and the named cleanup events; copy facts become transitional Copy fields; `VersionPhase` takes the cause from `VersionCache`; SD-H1 (one reader, `ownerPolicy`) and SD-H2 (`versions.owner` migration, `transitionOwner`, composite 9, install re-check)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            | N except SD-H1's disagreement case (SD-P3-B)                                                          | SD-P2a                      |
| **SD-P3-B**                                    | (i) every delete forgets everything (a whole-package delete also drops `refusedRecheckCarried`, and transient retries go at once); (ii) SD-H1's reader where row and memory disagree: a version slot marked host-owned in memory only stops binding the run store and its auto runs are refused, which a user can see; (iii) composite 9's transactional owner or binding row write (SD-RS-D6): a failed write fails the request where the bind path retries today                                                                                                                                                                                                                                                                                                                                                                                                                           | (i) fix; (ii), (iii) B (SD-N5)                                                                        | SD-P3                       |
| **SD-P5 Events** (partial)                     | SD-E1 and SD-E6. SD-E3 is dropped (SD-Q11): today's archive and delete hooks keep its work until v1's outbox and reclaim worker replace them                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 | B                                                                                                     | SD-P3                       |
| **SD-P6 Binding** (partial)                    | 5a: `BindingSources` + `rebind`, each site's guard set an explicit `BindPolicy` row (N). 5b + 5c's in-memory half, one fix PR: uniform guards, then an atomic in-memory apply with one writer of bound/live (B; PR A has merged; check in that PR whether PR A's relation map already removes the bind-time recompile). 5c's store half is v1's B1 commit transaction, and SD-K-D3's move of the binding to the VersionSlot waits on v1's B3 (SD-Q11)                                                                                                                                                                                                                                                                                                                                                                                                                                        | N, then B                                                                                             | SD-P3                       |
| **SD-P7 Seams**                                | `InputsCoordinator`, `ConnectionSet`, `PlanRefreshQueue`, `PackageWorkspace` (held by a per-route refusal golden, else relabelled), `StatusProjection` (after #2555), the ports and `EnvironmentView` with SD-R14 driven to zero, the `package.ts` split (after #2550, #2548, #2542, PR A)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   | N                                                                                                     | SD-P2a, SD-P3               |
| **SD-P8 ConnectionHandle and side tables**     | each `module_state.txt` table moves onto a ConnectionHandle or `duckdbFiles` entry or is deleted; the allowlist shrinks to content memos; the retired-generation drain tied to in-flight work (B)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            | N; B for the drain                                                                                    | SD-P1; the 0.27.0 broker PR |

**Host-ownership contract track** (after SD-P3, v1 only): **SD-H3** additive v1 wire (publish `owner`,
`defaultVersionOwner`, the `owner` field on `PATCH …/versions/{v}` under `If-Match`, `owner` on `/status` and v1
`Version`, the implicit-adopt metric, persisted binding records per SD-HO-K10, dual-write `host_owned` for one minor per
SD-HO-K9); no v0 route or header, so it waits for v1's `/api/v1` routes as well as the host; **SD-H4** breaking on v1 (no implicit adopt), the amendment to v1's "a version a
host has bound stays host-owned" (§1.4.3), approved 2026-12-16 (SD-Q10), and gated on the host declaring
owners and the metric at zero for one release; **SD-H5** the retire handshake, conditional
(SD-HO-K6), after drop guard (a) and SD-H2; **SD-H6** marker SD-M1, after delta-planner PR 3 and #2557.

**Critical path:** point fixes → SD-P0 → SD-P1 → SD-P2a → SD-P3 → SD-P6 5b/5c. The 0.27.0 broker (#2595) merges before SD-P2a. SD-P2c runs beside SD-P3. SD-K-D3's move of the binding waits on v1's B3.

**Dropped phases** (SD-Q11): SD-P2b (tokens), SD-P4 (TableSet and Run) and SD-P9 (claims by `TableLocation` after K-E). v1's B1 enforces what they would have: the order of nested locks becomes an optimization; SD-I14, SD-I16 and SD-I18 hold through `TableClaims` and the owned-name lock until B1's `physical_tables` claim and commit transactions and run columns take them; SD-B5 step 2's exact `TableLocation` needs B1 plus addressing D15's warehouse identity, since `physical_tables` alone is unique on the connection name. Until both land, claims stay keyed by `leafKey`, which over-excludes and so stays safe.

**SD-P1, planned.** Behaviour-neutral: it leaves SD-P0's goldens unchanged. None of the files named below exist on
`main`. The maintainer's decisions of 2026-12-16 (SD-Q1–SD-Q5) narrowed it to the registries and the package attribute:

- **Keys** (`service/registry_keys.ts`, a leaf): `EnvironmentKey` and `PackageKey`, branded strings made only by
  `environmentKeyOf` and `packageKeyOf`. Both keep the name as spelled (SD-Q1, SD-Q2). `EnvironmentStore.environments` is
  a `Map<EnvironmentKey, Environment>` and `Environment.packages` (the unversioned copies) a
  `Map<PackageKey, Package>`, so a read or write that skips the codec does not type-check. SD-L0, SD-L2, SD-L3 and SD-L3′ keep
  their folded keys (SD-F8, SD-F12); the hashed names keep the spelled name.
- **The package registry** (`service/package_node.ts`): `Environment.packageNodes`, a `PackageRegistry` of
  `PackageNode`s (`key`, display `name`, `life`, `scope`), read through `Environment.packageNode(name)`. A package
  has a node exactly while `PackageLifecycle` has it registered: `Environment.transition`, the one writer of the
  lifecycle, ensures or removes the node after each event, and closing the environment removes them all. A removed
  node is marked `dead` and never revived; registering the name again makes a new node. SD-P1 uses `live` and `dead`
  only. `scope` is unset (SD-Q3); nothing reads a node yet.
- **Following registration, not existence.** Registration is today's notion of a package being there, and SD-P1
  keeps it: a versioned package keeps its node across publishes, set latest, archive and eviction, and loses it only
  when its last version goes or the package is deleted; an unversioned package keeps it across reloads, but an
  unload (which unregisters today) or a failed first load ends it, and the next read makes a new one. Decided
  (SD-Q9): an unload keeps ending the node; revisit with SD-P3's VersionSlot state.
- **Spec:** the codecs, the registry, and a node's life across publish, set latest, archive, reload, delete and
  republish, unload, and close.

**What SD-A6 and SD-K-D5 need from SD-P1, and what they still owe** (all planned for 0.27.0; SD-A6 drafted). SD-A6 switches `packageKeyOf` to the folded name and
refuses a publish whose name meets a node of another spelling. It still owes: the two places that use a key of
`Environment.packages` as a name (`registeredManifests` and `materializationSummaries`, and a third the draft found, `getStaleCompileErrors`) must read the copy's or the node's `name` instead; the lifecycle and the other name-keyed maps in
`Environment` stay keyed by the spelled name, which SD-A6 makes unique per folded key; and an unloaded unversioned
package has no node, so SD-A6 checks the package directory as well. SD-K-D5 sets `node.scope` at publish and refuses a
change while another unarchived version exists; until it does, each copy reads its own publisher.json scope.

### 5.3 Placement

Revised 2026-12-16. The 0.26.0 and 0.26.1 rows are history, corrected to what merged; the rest is the plan.
0.27.0 carries the structural phases, and the breaking 0.27.0 changes are written on the new
objects rather than on today's maps, so nothing is built twice. Each behaviour change the phases make ships in 0.27.0,
which is a breaking minor anyway, so 0.28.0 stays free for the address flip.

| Release                                   | Content                                                                                                                                                                                                                                                                                                                                                    |
| ----------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **0.26.0** (released)                     | #2598 (SD-L0), #2600 (the deleted package's host marks), SD-F1 (#2611), SD-F2 (#2612), and SD-F4/SD-C3, SD-F15 and SD-F5 (#2620)                                                                                                                                                                                                                           |
| **0.26.1** (on `main`)                    | #2632: SD-F3, SD-F6, SD-F8, SD-F9(i), SD-F10, SD-F12–SD-F14, SD-F16 (in part, §5.1), SD-R1–SD-R3, and follow-ups to #2611 and #2612. SD-P0 was to merge after it; it has not (wave 0 below)                                                                                                                                                                |
| **0.27.0**                                | the structural phases SD-P1, SD-P1L, SD-P1b, SD-P2a, SD-P2c (without the files fold), SD-P3 with SD-P3-B (i)–(iii), SD-P5's SD-E1 and SD-E6, SD-P6 5a, 5b and 5c's in-memory half, SD-P7, SD-P8, and SD-H3 only if v1's `/api/v1` routes have shipped and the host is ready; the breaking changes SD-A6, SD-K-D5, SD-F7 + SD-A7 + SD-N7 + SD-F9(ii), SD-B6 |
| **0.27.x** (a patch)                      | composite 1's lock release: an environment delete marks the environment `deleting` and releases the environment lock before it deletes its packages, as composite 1 describes; the 0.27.0 delete (#2688) holds the lock across them. Locking only, no change to what a request sees                                                                        |
| **0.28.0**                                | nothing of this design's: addressing D15 and K-E are not this design's, and SD-B5 step 2, which was to ride D15 in SD-P9, waits for v1's B1 as well as D15 (SD-Q11)                                                                                                                                                                                        |
| **0.29.0**                                | the fence (SD-D3); SD-H6 if delta-planner PR 3 and #2557 have landed, otherwise the first minor after both. It ships beside DuckDB 2.0.1, never with 0.28.0's address flip                                                                                                                                                                                 |
| **The first minor after `/api/v1` ships** | SD-H3 if it missed 0.27.0; SD-H4 (breaking, v1 only); SD-H5 if built; SD-K-D3's move of the binding to the VersionSlot, which also needs v1's B3. v1's step 4 has no release yet, so these have none either                                                                                                                                                |

**0.27.0 in waves** (planned; nothing in a wave has merged). A wave starts when what it depends on has merged.

| Wave | Content                                                                                                                                                                                                                                   | Depends on                                                                                                                      |
| ---- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------- |
| 0    | SD-P0, its goldens updated for 0.26.1's labelled changes; the broker's last fixes                                                                                                                                                         | 0.26.1's fixes PR                                                                                                               |
| 1    | the broker (#2595); SD-P1; then SD-A6 and SD-K-D5 on SD-P1's registries and package attribute. Beside them, independent: SD-B6, the deprecation register and safe removals, the `#@ persist` warnings; SD-P1L once Appendix C is reviewed | 0.26.0 released; the host's broker infrastructure                                                                               |
| 2    | SD-P2a; then SD-F7 + SD-A7 + SD-N7 + SD-F9(ii) on SD-P2a's delete and move protocol; SD-P2c; SD-P8                                                                                                                                        | SD-P1 and the broker                                                                                                            |
| 3    | SD-P3 with SD-P3-B (i)–(iii), beside SD-P1b                                                                                                                                                                                               | SD-P2a. Delta-planner D2 does not hold SD-P1b: if it has not merged when SD-P2a lands, SD-P1b goes first and D2 rebases onto it |
| 4    | SD-P5's SD-E1 and SD-E6; SD-P6 5a, 5b and 5c's in-memory half; SD-P7; SD-H3 only if v1's `/api/v1` routes have shipped and the host is ready                                                                                              | SD-P3                                                                                                                           |

As decided on 2026-12-16 (SD-Q11, §5.5), SD-P2b, SD-P4, SD-P9 and SD-P2c's fold of the files lock are dropped from the plan, SD-P5's SD-E3 stays today's hooks, and 5c keeps only its in-memory half, because v1's storage replaces what they build.

The behaviour changes (SD-A6, SD-K-D5, SD-F7 + SD-A7 + SD-N7 + SD-F9(ii), SD-B6, SD-P2c, SD-P3-B (ii) and (iii), SD-P5's SD-E1 and SD-E6, SD-P6 5b and 5c's in-memory half) gate the 0.27.0 tag. SD-N7 (decided 2026-12-17, SD-Q12) is a public-contract change: a direct versioned package DELETE becomes synchronous with the warehouse, and a failed drop fails the request. The phases that change no behaviour do not: whatever has merged ships. Every structural PR leaves
SD-P0's goldens unchanged, except for differences it labels.

### 5.4 PRs (fewer, bigger; one commit per item)

The fix rows merged in other groupings than planned: SD-F1 as #2611; SD-F2 as #2612; SD-F4, SD-F5 and SD-F15 in #2620; SD-F3, SD-F6, SD-F8,
SD-F9(i), SD-F10, SD-F12–SD-F14, SD-F16 and SD-R1–SD-R3 in #2632. The other rows are planned.

| PR                                                                                                                  | Items                                   |
| ------------------------------------------------------------------------------------------------------------------- | --------------------------------------- |
| fix: recreated DuckDB connection (#2611, merged)                                                                    | SD-F1                                   |
| fix: reload undoing a PATCH (#2612, merged)                                                                         | SD-F2                                   |
| fix: lock correctness (merged in #2620 and #2632)                                                                   | SD-F3, SD-F5, SD-F6                     |
| fix: environment and package locks (merged in #2632)                                                                | SD-F8, SD-F12, SD-F13, SD-F9(i), SD-F10 |
| fix: host-contract run hygiene (merged in #2632)                                                                    | SD-R1, SD-R2, SD-R3                     |
| fix: catalog-admin deletes (merged in #2620)                                                                        | SD-F4                                   |
| fix: run copy and name-lock drop (merged in #2620 and #2632)                                                        | SD-F14, SD-F15, SD-F16                  |
| feat!: environment and package deletes reclaim and fail closed; moving latest aborts the old latest's package build | SD-F7 + SD-A7 + SD-N7, SD-F9(ii)        |
| feat!: a case-variant package name is refused                                                                       | SD-A6                                   |
| feat!: a publish that changes `scope` is refused                                                                    | SD-K-D5                                 |
| feat!: REST takes its query slot after the model resolves                                                           | SD-B6                                   |
| refactor: characterize                                                                                              | SD-P0                                   |
| refactor: registries and the package attribute                                                                      | SD-P1                                   |
| refactor: layers                                                                                                    | SD-P1L                                  |
| refactor: `run/` moves                                                                                              | SD-P1b                                  |
| refactor: locks as fields                                                                                           | SD-P2a                                  |
| fix!: long work out of the version lock                                                                             | SD-P2c                                  |
| refactor: version slot state and owner reader                                                                       | SD-P3 (SD-H1, SD-H2 included)           |
| refactor: seams                                                                                                     | SD-P7                                   |
| fix: delete forgets                                                                                                 | SD-P3-B(i)                              |
| fix!: owner disagreement and transactional owner writes                                                             | SD-P3-B(ii), (iii)                      |
| fix: one bind policy, atomic in-memory apply                                                                        | 5b, 5c's in-memory half                 |

### 5.5 Adjacent designs (interfaces only)

Of these, only binding unification's PR A (#2540) has merged; the connection-sessions broker (#2595) has not. The
one that changes this design most is v1's storage, below the table.

| Design               | Interface with this one                                                                                                                                             |
| -------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Addressing           | hashes names rule 7 leaves alone; D15's warehouse identity makes `TableLocation` exact and enables SD-B5 step 2                                                     |
| Delta planner        | reads the marker through `newestServingEntries` (moved by SD-P1b; whichever of SD-P1b and D2 merges second rebases); D2 makes the ledger key moot; PR 3 gates SD-H6 |
| Package planning (H) | the plan is per package over (version slot content, connection generation); SD-E1 installs it                                                                       |
| Drop guard (a)       | SD-H5 reuses `assertNoRegisteredManifest` and `heldBy`; its package host port folds into `VersionAccess` in SD-P7                                                   |
| Binding unification  | PR A (#2540) has merged; BU-P1 deletes `prepareModels`; v1's B3 gates the SD-K-D3 move                                                                              |
| Connection sessions  | the broker stays keyed by database; ConnectionHandle is where its per-connection classes hang; SD-P8 follows it                                                     |
| v1's storage         | moves concurrency control into storage; the in-process locks of §2 become an optimization once v1's B1 lands (below)                                                |

#### When v1's storage takes over

[publisher-v1.md](../publisher-v1.md#principles), §3.5 principle 7, moves concurrency control into storage: every
mutable resource carries a `revision` and writes are conditional on it; state transitions are conditional
`UPDATE … WHERE status IN (…)`; runs hold a lease; one active run per v1 Slot is the unique `active_key`; table
ownership is `physical_tables` rows written in the claim and commit transactions; and in-process mutexes "stay only
as an optimization", with a test that every invariant holds with them disabled
([Concurrency and leases](../publisher-v1.md#concurrency-and-leases)). Follow-on work rides a transactional outbox
(principle 6). The leases already exist on today's store ([local-state.md](../local-state.md#run-leases-and-stops)).
`revision` and the v1 records arrive with v1's step 3; the commit protocol, `physical_tables`, `active_key`'s
claim and the outbox with its track B1. Until B1 lands, on a standalone (single-replica) server, the locks of §2 are
the correctness mechanism, which is why v1's Concurrency and leases section points here for the interim.

What enforces each rank once B1 lands:

| Rank | Lock               | Enforced once v1's B1 lands by                                                                                                                                                                   |
| ---- | ------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| 5    | `server`           | the environment row's key in the catalog transaction; the lock is in-process (optimization)                                                                                                      |
| 10   | `environment`      | `revision` on the environment (`If-Match` on PATCH and DELETE); in-process (optimization) for building one in-memory copy once                                                                   |
| 20   | `connections`      | `revision` on each connection, and the environment's `revision` for a destination; in-process (optimization) for the config swap                                                                 |
| 30   | `package`          | `revision` on the package and the CAS on `packages.latest_version`; in-process for the package directory until v1's B2                                                                           |
| 40   | `versionSlot`      | `revision` on the version (owner, archive, `manifestLocation`); in-process (optimization) for installing a compiled copy                                                                         |
| 45   | `versionSlotFiles` | in-process until v1's B2 makes a version's tree content-addressed and immutable; then nothing                                                                                                    |
| 50   | `tableSet`         | `active_key` (one active run per v1 Slot), the claim and commit transactions on `physical_tables`, conditional run transitions                                                                   |
| 60   | `tableName`        | the claim transaction's refusal of a `base_name` another package or v1 Slot owns in `staging` or `serving`, exact only once D15's warehouse identity lands (until then, in-process on `leafKey`) |
| 68   | `adminSchema`      | unchanged: a Postgres advisory lock in the warehouse, already cross-process                                                                                                                      |
| 70   | `adminTable`       | unchanged: a Postgres advisory lock in the warehouse                                                                                                                                             |
| 85   | `themeStore`       | in-process (optimization) over the theme rows                                                                                                                                                    |
| 93   | `duckdbInstance`   | in-process: it guards a process resource (an open DuckDB instance), which storage does not own                                                                                                   |
| 95   | `storeConn`        | in-process: the store's own connection (a pool on Postgres)                                                                                                                                      |
| 96   | `statementGate`    | in-process: a connection handle's statements                                                                                                                                                     |

What enforces each invariant once B1 lands:

| Invariant      | Enforced once v1's B1 lands by                                                                                                                                                                              |
| -------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| SD-I1          | the catalog rows are the registry; the in-memory registries are caches, in-process (optimization)                                                                                                           |
| SD-I2          | `revision` on the environment                                                                                                                                                                               |
| SD-I3          | the outbox and the reclaim worker driving the environment's `physical_tables` rows to `dropped`; the startup reconciler                                                                                     |
| SD-I4          | `revision` on the connection; the in-memory generation swap stays in-process                                                                                                                                |
| SD-I5          | in-process (a process resource)                                                                                                                                                                             |
| SD-I6          | in-process: a load phase is memory, not catalog                                                                                                                                                             |
| SD-I7          | the CAS on `packages.latest_version`; the old latest's run is stopped by a conditional `status = 'cancelled'` and its lease                                                                                 |
| SD-I8          | a conditional write on the package row (`revision`)                                                                                                                                                         |
| SD-I9          | v1's B2 (content-addressed, immutable trees); in-process until then                                                                                                                                         |
| SD-I10         | `revision` on the version (`If-Match` on the owner field)                                                                                                                                                   |
| SD-I11         | in-process (optimization): compiled copies are caches, invalidated by key (v1 principle 1)                                                                                                                  |
| SD-I12         | in-process: retained verdicts are derived state keyed by content hash                                                                                                                                       |
| SD-I13         | `serving_bindings` written in the commit transaction, and `bindings.changed` on the outbox for the package's other loaded versions                                                                          |
| SD-I14         | the claim transaction on `physical_tables` and its states (`staging`, `reclaimable`, `dropped`), with D15's warehouse identity for two connections reaching one schema; until both, in-process on `leafKey` |
| SD-I15         | `physical_tables.incremental` advanced in the same transaction as the build's DML                                                                                                                           |
| SD-I16         | the run's control columns, each written by a conditional transition, instead of a metadata blob                                                                                                             |
| SD-I17         | conditional run transitions, the unique `active_key` (SD-X1) and the lease (SD-X2); the abort check before a swap stays in-process                                                                          |
| SD-I18         | the claim transaction's refusal of a `base_name` owned elsewhere, with D15's warehouse identity; until both, in-process on `leafKey`                                                                        |
| SD-I19         | `physical_tables` states and v1's `materialization.reclaimGraceSeconds`                                                                                                                                     |
| SD-I20         | unchanged (the marker's codec)                                                                                                                                                                              |
| SD-I21, SD-I22 | in-process: a copy's facts and a version's load phase are memory                                                                                                                                            |

**Which 0.27.0 phases are worth doing before storage takes over.** v1's track B can land in a 0.x or a 1.x
release, after v1's step 3, so the locks stay the correctness mechanism for at least one more minor. A phase is worth
doing now when what it builds stays in memory under v1 (v1 keeps in-memory objects as caches of the catalog), or
when it fixes a race that ships before B1. It becomes moot when B1 replaces what it builds. The maintainer approved these verdicts on 2026-12-16 (SD-Q11); they are the plan.

| Phase        | Before v1's storage                                                                                                                                                                                                                                                                                                                                                   |
| ------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| SD-P0        | **Worth it.** Its goldens guard any later change, v1's storage migration included. Its drafted `module_graph.spec.ts` comes out (§4.3).                                                                                                                                                                                                                               |
| SD-P1        | **Worth it.** The registries and `PackageNode` stay as caches under v1, and SD-A6 and SD-K-D5 are written on them in 0.27.0. It changes: the drafted `module_graph.spec.ts` (SD-P0's, which SD-P1 carries) is dropped, and SD-P1 lands SD-R13–SD-R17 as lint rules (§4.3, SD-Q13); SD-P1L adds the layer order.                                                       |
| SD-P2a       | **Worth it in part.** One object per identity, dead marks and the create/delete protocol stay under v1, and SD-F7 needs the protocol. Moving each lock onto its object is cheap once the objects exist; it becomes an optimization at B1.                                                                                                                             |
| SD-P2b       | **Dropped.** Threading `Free`/`Held` tokens through every acquiring signature is the widest phase and only enforces an order that becomes an optimization at B1. The test-only held set of SD-P2a covers nesting meanwhile.                                                                                                                                           |
| SD-P2c       | **Partial.** Moving the lazy restore and `PUT …/manifest`'s load, compile and fetch out of the version lock fixes slow work held under a lock now. Folding `versionSlotFiles` into `versionSlot` is dropped: v1's B2 removes the files lock.                                                                                                                          |
| SD-P3        | **Worth it.** A version's runtime state stays in memory under v1, and `versions.owner` is a column v1 would add anyway. SD-P3-B (i) to (iii) are fixes or labelled changes that stand alone.                                                                                                                                                                          |
| SD-P4        | **Dropped.** B1 replaces `TableClaims`, drop claims and run metadata with `physical_tables`, `active_key` and run columns; moving them onto a `TableSet` object first is work B1 rewrites. SD-I14, SD-I16 and SD-I18 hold through `TableClaims` and the owned-name lock until then. Composite 8's one run-lock shape is built only if a fix needs it.                 |
| SD-P5        | **Partial.** SD-E1 (a connection change refreshes plans) is worth it now, since it closes a stale-plan window today, though B1's outbox later replaces it; SD-E6 (the scheduler re-arms) stays in memory. SD-E3 (reclaim on archive or delete) is moot: today's archive and delete hooks already do its work, and B1's outbox and reclaim worker replace both (§3.2). |
| SD-P6        | **Partial.** 5a and 5b (one bind policy) stay; 5c's store half is B1's commit transaction, so only its in-memory apply half is worth doing; SD-K-D3's move waits on v1's B3, where bindings leave the compile.                                                                                                                                                        |
| SD-P7, SD-P8 | **Worth it.** Code structure and process resources, unaffected by where state is stored.                                                                                                                                                                                                                                                                              |
| SD-P9        | **Dropped.** Generational names and claims on `physical_tables` are B1's. SD-B5 step 2's exact `TableLocation` needs B1 plus addressing D15's warehouse identity, because `physical_tables` alone is unique on the connection name. Until both land, claims stay keyed by `leafKey`, which over-excludes and so stays safe.                                           |

---

## 6. Names

**Public, pending unless marked decided**

- Decided: `details.activeMaterializationId`, `details.activeVersion` on `MATERIALIZATION_CONFLICT` (v0);
  `activeRunId` (v1).
- Named with their PR: the scope-change refusal code (SD-K-D5); the case-variant refusal code (SD-A6).
- Only if the fence is built: `buildInstructions.fence`, column `host_fence`.
- Ownership (SD-H3/SD-H4, v1 only): column `versions.owner`; v1 publish body `owner`; v1 environment attribute
  `defaultVersionOwner`; the `owner` field on v1's `PATCH …/versions/{v}`; codes `VERSION_OWNER_CONFLICT`,
  `VERSION_NOT_HOST_OWNED`, `VERSION_BUILDING`; metric
  `version_owner_implicit_adopt_total`; warning `version-owner-mixed` (SD-N2).
- Only if SD-N8 chooses the 409: a "being deleted" conflict on the create routes.
- Shipped with SD-F1 (#2611, 0.26.0): the retryable 503 reason `duckdb_instance_replacing`, raised only where a deleted
  file could not be moved (Windows). Since 0.26.1 (#2632), after three failed moves an open of the path answers the
  existing `CONNECTION_UNRECOVERABLE` instead.
- Retire handshake (SD-H5, only if built): `…/retirements` routes, `RETIREMENT_CONFLICT`, `TABLE_RETIRED`, `bootId`,
  table `table_retirements`.
- Marker (SD-H6): `LedgerEntry.v`, `LedgerEntry.check`, warning `ledger-entry-rewritten`.

**Internal**

- Aggregates: Server root (`EnvironmentStore`), `Environment`, `ConnectionSet` (SD-N4), `ConnectionHandle`,
  `PackageNode` (decided), `VersionSlot`, `StoredTable`, `Run`, `NameClaims`; "Copy" is the doc term for the
  `Package` class, which keeps its name.
- Identities: `EnvironmentId`, `PackageKey`, `VersionSlotKey`, `TableLocation` (decided), `ContentKey`,
  `DirKey`.
- State: `Life`, `VersionPhase` (no `deleted` kind), `VersionSlotEvent`, `LEGAL_FROM`, `VersionSlotProblems`, `StoredTable.ownedBy`.
- Locks: `server` (decided), `environment`, `connections`, `package`, `versionSlot`, `versionSlotFiles` (until v1's B2), `tableSet` (`TableClaims`' lock),
  `tableName`, `adminSchema`, `adminTable`, `themeStore`, `duckdbInstance`, `storeConn`, `statementGate`; module
  `service/locks/` with `locks.root`, `locks.with`, `locks.within` (SD-N6), `locks.detach`, `Free`, `Held` and its
  per-scope forms.
- Ownership: `VersionOwner`, `OwnerPolicy`, `ownerPolicy`, `parseOwner`, `formatOwner`, `transitionOwner`,
  `noteUnbound`; file `versions/version_owner.ts`.
- Events: `connectionsChanged`, `versionSlotArchived`, `versionSlotDeleted`, `latestMoved`.
- Seams: `InputsCoordinator`, `InputsPort`, `BindingSource`, `BindingSources`, `BindingCoordinator`, `BindPolicy`,
  `PlanRefreshQueue`, `PackageWorkspace`, `StatusProjection`, `EnvironmentView`, ports `VersionLoading`,
  `VersionBinding`, `VersionInputs`, `VersionEvents` (and `VersionLocks`); files `version_slot.ts`,
  `package_node.ts`, `serving_line.ts`, `run_history.ts`; directories `service/environment/`,
  `service/core/`, `service/package/`; rules SD-R13–SD-R17 (entries of the `publisher/import-direction` lint rule);
  `version_owner_matrix.spec.ts`.
- Dropped: `RuntimeStateRegistry`, `CopyRuntime`, `VersionRuntimeState` (now VersionSlot fields), `RATCHET_SLOT_KEYS`
  (replaced by the module-map lint and typed keys), `runLock.package`/`runLock.version`, `locks.none`, `LOCKS`,
  `locks.orderCheck`, `LockReentryError`, `publisher_lock_violations_total`, `adminTableLock` (now `adminTable`),
  `versionFiles` (now `versionSlotFiles`, until v1's B2), `TableSet`, `TableSetKey`, `TableSetHeld` and `table_set.ts` (SD-P4 dropped, SD-Q11), `ownedName` (now `tableName`), `binding`/`plan` ranks (deferred), `DuckDBFiles` (now the
  `duckdbFiles` registry), `mayBindRunStore` (subsumed by `rebind`'s policy check), `markerFrom`,
  `module_graph.spec.ts` and `UPWARD_EDGES` (the import-direction lint rule takes their place, §4.3), the v0 owner
  route `PUT …/versions/{v}/owner` and the `x-publisher-host-id` header (the owner is a v1 `PATCH` field, §1.4).

---

## Appendix A. Decision register

### A.1 Decided by the maintainer (2026-12-15)

| ID         | Decision                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| ---------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| SD-K-D1    | The aggregate tree is the model of record; lock ranks follow depth.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| SD-K-D2    | One object per identity for its life, updated in place, never replaced; locks and per-aggregate state are fields on it; the only maps are each parent's registry of children, changed under the parent's lock; a deleted child is marked dead; global module maps move onto aggregates or are deleted; hashed names and marks unchanged. **Amended 2026-12-16 (SD-Q1):** environments are keyed by the name as spelled in 0.27.0, not folded, because config deliberately loads case-variant environments (`config.ts`, `warnOnCaseVariantEnvironments`); revisit with the 0.28.0 breaking set.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| SD-K-D3    | The binding belongs to the VersionSlot; each Copy keeps an immutable snapshot; the move follows 5c and PR A, ideally K-E; a commit still binds its own version slot before MANIFEST_FILE_READY.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| SD-K-D4    | `TableLocation` is a stored table's identity; claims and `name=` lock on it via the owning TableSet; the ledger key goes with the delta planner; no physical rename.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| SD-K-D5    | `scope` is a package attribute; a publish that changes it is refused while another unarchived version exists (new code, named with the PR); 0.27.0, breaking. Until SD-K-D5 the PackageNode's `scope` stays unset and each copy reads its own publisher.json scope (`ownedVersionOf`, `materialization/domain/serving_line.ts`) (SD-Q3). **Decided 2026-12-16:** a publish is compared against `latest`, and unarchiving a version whose scope differs from the latest's is refused too; **decided 2026-12-17:** with no `latest` (`versionPromotion: explicit`, before the first promotion) a publish is compared with the unarchived versions, and `PUT …/latest` refuses a scope change, so delete-and-republish is the one way to change it in both modes; a version with no `materialization` block counts as `package`; the refusal is 409 `PACKAGE_SCOPE_CONFLICT` with `packageScope` and `requestedScope` beside `reason` (an MCP error's `details`); 0.27.0 adds no field for the node's `scope` to the package resource (the resource's existing `scope` stays the served copy's own). The node's `scope` is the latest's, set at publish and when `latest` moves. Drafted on SD-P1 (`feat/0270-kd5-package-scope`). |
| SD-A6      | Package identity is the folded name, display keeps case; a case-variant publish is refused (new code); 0.27.0. SD-A6 switches SD-P1's `packageKeyOf` from the spelled name to the folded one (SD-Q2). **Decided 2026-12-16:** a request naming a package in another case answers 404, naming the registered spelling; a config or store holding a case-variant pair in one environment fails the boot (`PUBLISHER_INIT_FAILED`, naming both spellings, touching nothing); the publish refusal is 409 `PACKAGE_NAME_CASE_CONFLICT`, and a folder of another spelling refuses it on every OS; no `UNIQUE(lower(name))` migration in 0.27.0. Drafted on SD-P1 (`feat/0270-a6-package-case`).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| SD-A7      | An unversioned package delete reclaims its stored tables under composite 2, fails closed, host-owned untouched; ships with SD-F7 in 0.27.0.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| SD-A8      | Internal names `PackageNode` and `server`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| SD-B1      | A capture lint plus a test-only held-lock assertion; nothing in production.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| SD-B2      | SD-L3′ folds into `versionSlot`; long work (compiles, builds) stays outside it. The fold is dropped (SD-Q11): v1's B2 removes the files lock. SD-P2c moves the paths that hold SD-L3 across a load or fetch out (labelled B).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| SD-B3      | Defer `held.extend`, separate binding/plan ranks, and the side-table ratchet. (SD-B4 dropped.) The narrow `locks.within` is SD-N6.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| SD-B5      | Now: keep the leaf-keyed `name=` exclusion, the drop try-takes and refuses (SD-F15). Later (with D15, 0.28.0): a claim per exact `TableLocation`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| SD-B6      | REST takes its query slot after the model resolves, as MCP does; labelled, 0.27.0.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| SD-C1      | SD-F1/SD-F2 into 0.26.0 if ready; SD-F3/SD-F5/SD-F6 in 0.26.1; the other point fixes in 0.26.x; SD-F7 and SD-F9(ii) in 0.27.0. **SD-F1's mechanism** is #2611's (retire the instance; a recreate waits for its close, then opens empty or gets the retryable 503; files move to `.retired/`), which the maintainer re-approved in place of the rename-aside.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| SD-C2      | SD-F7 (environment DELETE drops tables via composite 2 for every package, fails closed) and SD-F9(ii) (any move of `latest` aborts the old latest's package build), 0.27.0, with release notes.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| SD-C3      | `deleteTable` reuses `deleteSchema`'s refusal; `deleteSchema` takes a schema-level lock (`adminSchema`, rank 68); 0.26.x with a guide line.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| SD-D1      | SD-R1, SD-R2, SD-R3 in 0.26.x.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| SD-D2      | `details.activeMaterializationId` + `details.activeVersion` (v0); `activeRunId` (v1).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| SD-D3      | The fence's scope (§1.6); built after K-E, outside the flip release, only with a host that checks the epoch.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| SD-D4      | Two workers never write one stored table at once: the host's obligation, written in host-integration.md.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| (standing) | Standalone is a single replica; multi-replica mechanisms only where a host that runs several workers needs them.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |

### A.2 Decided by the maintainer (2026-12-16 and 2026-12-17)

| ID       | Decision                                                                                                                                                                                                                                                                                                                                                                        |
| -------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| SD-Q1    | Environments are **not** case-folded in 0.27.0: SD-P1 keys them as spelled, because config deliberately loads case-variant environments (`config.ts`, `warnOnCaseVariantEnvironments`). SD-K-D2 is amended to say so; revisit with the 0.28.0 breaking set.                                                                                                                     |
| SD-Q2    | SD-P1 keys packages through one name codec, `packageKeyOf`, that preserves the spelled name, so SD-P1 changes no behaviour (`Environment.packages`). SD-A6 switches the codec to folded names when it adds the case-variant refusal.                                                                                                                                            |
| SD-Q3    | The PackageNode's `scope` attribute stays unset until SD-K-D5. Each copy keeps reading its own publisher.json scope (`ownedVersionOf`, `materialization/domain/serving_line.ts`).                                                                                                                                                                                               |
| SD-Q4    | Trace `VersionService`'s per-row-id state across `bindVersions` changing the row id, propose how it stays attached to the version identity, and implement only if SD-P0's goldens stay green and nothing changes behaviourally. Outcome: Appendix F; **not implemented**, because keeping the state attached changes behaviour in the rebind window.                            |
| SD-Q5    | SD-P1 is narrowed to the registries and the package attribute and moves no file. The core-eligible list and the layer order are proposed in Appendix E for review in a later phase (SD-P1L).                                                                                                                                                                                    |
| SD-F9(i) | Set latest takes SD-L2 alone, as built in #2632; §5.1 and composite 7 say so.                                                                                                                                                                                                                                                                                                   |
| SD-Q6    | Appendix F's `rebindRow` ships with SD-P2a, as a labelled behaviour change. It keeps the locks (SD-L3, SD-L3′), the pending rebinds and the in-flight state, drops the memos read from the old row (`records`, `latestSeen`, `latestWritten`) and releases its cached copies.                                                                                                   |
| SD-Q7    | SD-R13: `service/core` may import `settings`. It does not import `storage/`: what core reads from it goes behind an interface in SD-P1L. Appendix E.1 and §4.3 amended.                                                                                                                                                                                                         |
| SD-Q8    | The model layer (C.2, layer 8) is `service/model/`. The connections group (C.1) moves in SD-P7, with `ConnectionSet`, not in SD-P1L.                                                                                                                                                                                                                                            |
| SD-Q9    | An unversioned unload ends its PackageNode, following today's lifecycle (an unload unregisters); the next read makes a new one. Revisit with SD-P3's VersionSlot state.                                                                                                                                                                                                         |
| SD-Q10   | **SD-H4 is approved** (amending v1's "a version a host has bound stays host-owned"): a version a host has bound need not stay host-owned. Ownership comes only from the declared `owner`, so a `manifestLocation` bound on a `standalone` version leaves the owner alone and a clear returns it to its own run store (§1.4.3). publisher-v1.md's decision is amended to say so. |
| SD-Q11   | **§5.5's phase verdicts are approved.** SD-P2b, SD-P4 and SD-P9 are dropped; SD-P2c keeps the long-work moves without the files-lock fold; SD-P5 keeps SD-E1 and SD-E6 and drops SD-E3; SD-P6 keeps 5a, 5b and 5c's in-memory half. SD-P0, SD-P1, SD-P2a, SD-P3, SD-P7 and SD-P8 stay. Where a dropped phase's invariant still needs enforcing, v1's storage (B1) enforces it.  |
| SD-Q12   | **SD-N7: yes** (2026-12-17). In 0.27.0 a direct versioned package DELETE becomes fail-closed, with SD-F7 and SD-A7: the route is synchronous with the warehouse, and a failed DROP fails the request. A public-contract change in a minor. Composite 6 keeps every run whose drop failed, so a retry finds it (Appendix B, composite 2).                                        |
| SD-Q13   | **SD-P1 carries the layering rules** (2026-12-16, the approved SD-P1 rework plan): `module_graph.spec.ts` is replaced by SD-R13–SD-R17 as rules R15–R19 of the `publisher/import-direction` lint rule, with today's violations on its shrink-only allowlist, in SD-P1 rather than SD-P1L. SD-P1L keeps the layer order and the moves.                                           |

### A.3 Where each decision stands on `main`

The register above is the record of the maintainer's calls and is not edited for status; this table is.

| Decisions                                    | Status on `main` (checked at `23c312df5f`)                                                                                                                                                                                                                                                  |
| -------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| SD-C1                                        | Executed for every point fix it names except SD-F7 and SD-F9(ii): SD-F1 (#2611), SD-F2 (#2612), SD-F4, SD-F5 and SD-F15 (#2620) in 0.26.0; SD-F3, SD-F6, SD-F8, SD-F9(i), SD-F10, SD-F12–SD-F14, SD-F16 (in part) in 0.26.1 (#2632). SD-F5 shipped in 0.26.0, earlier than SD-C1 placed it. |
| SD-C3                                        | On `main` since 0.26.0 (#2620).                                                                                                                                                                                                                                                             |
| SD-D1, SD-D2                                 | On `main` since 0.26.1 (#2632): SD-R1–SD-R3, and `details.activeMaterializationId` and `details.activeVersion` on v0. v1's `activeRunId` waits for `/api/v1`.                                                                                                                               |
| SD-B5                                        | Step 1 on `main` since 0.26.0 (SD-F15, #2620); step 2 needs v1's B1 plus addressing D15 (SD-P9 dropped, SD-Q11).                                                                                                                                                                            |
| SD-F9(i) (6.1a)                              | On `main` since 0.26.1 (#2632).                                                                                                                                                                                                                                                             |
| SD-Q1, SD-Q2, SD-Q3, SD-Q5, SD-Q9, SD-Q13    | Planned with SD-P1 (drafted, not pushed); not on `main`.                                                                                                                                                                                                                                    |
| SD-Q4                                        | Answered by Appendix F; not implemented anywhere.                                                                                                                                                                                                                                           |
| SD-Q6                                        | Planned with SD-P2a (0.27.0).                                                                                                                                                                                                                                                               |
| SD-Q7, SD-Q8                                 | Planned with SD-P1L and SD-P7 (0.27.0).                                                                                                                                                                                                                                                     |
| SD-K-D1, SD-K-D2, SD-A8, SD-B1, SD-B2, SD-B3 | Decided, not built: SD-P1 (planned) begins SD-K-D2 and uses SD-A8's `PackageNode`; the rest is SD-P2a and SD-P2c (0.27.0). SD-B1's token threading (SD-P2b) and SD-B2's fold are dropped (SD-Q11).                                                                                          |
| SD-K-D5, SD-A6, SD-A7, SD-B6, SD-C2, SD-Q12  | Decided, not built; planned for 0.27.0.                                                                                                                                                                                                                                                     |
| SD-K-D3, SD-K-D4, SD-D3                      | Decided, not built; later than 0.27.0: SD-D3 in 0.29.0, SD-K-D3 in the first minor after `/api/v1` ships and v1's B3 lands (§5.3), SD-K-D4's exact `TableLocation` with SD-B5 step 2, once v1's B1 and addressing D15 land.                                                                 |
| SD-D4                                        | Decided; the obligation is written in [host-integration.md](../host-integration.md#what-a-host-must-not-do) by this revision.                                                                                                                                                               |

### A.4 Open, carried from the sources (recommendation in italics)

| ID        | Question                                                                                                                                                                                                              | Recommendation                                                                                        |
| --------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------- |
| SD-HO-K1  | Owner shape: `"standalone"` \| `"host:<id>"` (v0), `{kind, hostId}` (v1)                                                                                                                                              | _adopt; names pending_                                                                                |
| SD-HO-K2  | Declaration by publish field, environment default and the `owner` field on v1's version `PATCH`; implicit adopt deprecated in SD-H3, removed in SD-H4 (v1 only; the amendment of §1.4.3, approved 2026-12-16, SD-Q10) | _yes_                                                                                                 |
| SD-HO-K3  | A bind on a `standalone` version slot after SD-H4                                                                                                                                                                     | _an external binding, no adopt; a clear returns to the run store_                                     |
| SD-HO-K4  | An instructed run on a `standalone` version slot after SD-H4                                                                                                                                                          | _`409 VERSION_NOT_HOST_OWNED`; unversioned exempt_                                                    |
| SD-HO-K5  | Host id enforcement                                                                                                                                                                                                   | _withdrawn: no host-id header; `If-Match` on `revision` guards a stale writer (§1.4.2)_               |
| SD-HO-K6  | Reclaim contract                                                                                                                                                                                                      | _drop guard (a) only now; the handshake (SD-H5) if a host shows a need; not a lease_                  |
| SD-HO-K7  | Marker carrier                                                                                                                                                                                                        | _the echo; ship SD-M1 only; SD-M2 (`markerFrom`) shelved_                                             |
| SD-HO-K8  | `release` in v0                                                                                                                                                                                                       | _withdrawn: no owner wire on v0; `release` is the v1 `PATCH`_                                         |
| SD-HO-K9  | Dual-write `host_owned` for one minor                                                                                                                                                                                 | _yes_                                                                                                 |
| SD-HO-K10 | Persist applied binding records (SD-H3)                                                                                                                                                                               | _yes, with a release note_                                                                            |
| SD-HO-K11 | Mixed owners on a `scope: package` table set                                                                                                                                                                          | _superseded by N2_                                                                                    |
| SD-HO-K12 | The in-flight wait for standalone `auto` reclaim                                                                                                                                                                      | _no_                                                                                                  |
| SD-RS-D1  | Internal seam names (§6)                                                                                                                                                                                              | _approve, with `ConnectionSet` for `ConnectionRegistry` and the registry/`CopyRuntime` names dropped_ |
| SD-RS-D2  | One VersionSlot class for versions and the unversioned version slot, no `VersionPhase` on the latter                                                                                                                  | _yes_                                                                                                 |
| SD-RS-D3  | Delete forgets everything                                                                                                                                                                                             | _yes, SD-P3-B(i), in 0.27.0_                                                                          |
| SD-RS-D4  | One bind policy and atomic two-tier apply (5b + 5c)                                                                                                                                                                   | _yes, one fix PR (PR A has merged)_                                                                   |
| SD-RS-D7  | PR grouping                                                                                                                                                                                                           | _as §5.4_                                                                                             |
| SD-RS-D8  | The layer rules count type-only edges                                                                                                                                                                                 | _yes_                                                                                                 |
| SD-RS-D10 | A `ServedPackage` view                                                                                                                                                                                                | _later, its own PR_                                                                                   |
| SD-RS-D13 | The 46 allowlist entries                                                                                                                                                                                              | _hand them to 2n/2m/2o; claim none_                                                                   |
| SD-RS-D14 | Who deletes `prepareModels`                                                                                                                                                                                           | _BU-P1_                                                                                               |
| SD-RS-D15 | May K-E wait on 5c?                                                                                                                                                                                                   | _no_                                                                                                  |
| SD-RS-D16 | SD-R15 exempts specs                                                                                                                                                                                                  | _yes_                                                                                                 |
| SD-RS-D17 | `put` racing a load                                                                                                                                                                                                   | _mirror in SD-P3; fix the unreleased copy separately, labelled_                                       |
| —         | Public names in §6 marked pending                                                                                                                                                                                     | _approve or rename with each PR_                                                                      |

### A.5 New open decisions (contradictions the merge exposed)

- **SD-N1. Close the lists, and the SD-K-D2 reading.** An earlier draft proposed 4 composites, 4 events and "a new composite needs review"; the plan grew to 9 composites and 3 events without that being put to the maintainer. SD-K-D2's text names three
  registries; the model needs three more (`tableSet.runs`, `nameClaims`, `duckdbFiles`) under the same rule, plus two
  exceptions: the content-memo allowlist and the leaf-keyed `tableName` lock map until v1's B1 and addressing D15 land. SD-K-D2 says creating or
  deleting a child happens under the parent's lock, while composites 1 and 2 tear down under the child's lock and take
  the parent's only to remove the entry. And rule 8 (runs settle before locks) is new as a rule, though it is today's
  code. _Recommend: adopt §3.1 and §3.2 as closed lists (a new composite or event needs a design review), the six
  registries and two exceptions, the delete protocol of §1.2, and rule 8, with the
  run-scoped reclaims and the caller drop each given a composite or named as an exception (rule 8 lists them)._
- **SD-N2. Mixed owners under one package table set** (SD-HO-K11). Unlike `scope`, ownership does not make a TableSet's
  reclaim depend on which version you ask: reclaim is decided per run, by its mode and its version slot's owner at the time,
  and the per-version reclaim never touches `scope: package` tables (`Reclaimer.reclaimVersionTables`). A refusal would also stop
  a host adopting one version while older standalone versions remain. _Recommend: warn only
  (`version-owner-mixed`, pending), at publish and adopt; composite 9 stays version slot → tableSet._
- **SD-N3. A production check on version slot moves.** Runtime-split's `LEGAL_FROM` was "strict under test, logged in
  production", like `PackageLifecycle` today. The maintainer's "nothing in production" was decided for locks. _Recommend: keep
  the production log for state-machine moves, with no metric and no throw (`PackageLifecycle.apply`); locks stay
  test-only._
- **SD-N4. `ConnectionSet` or `ConnectionRegistry`.** The two designs named the same module differently, and "registry"
  now means a parent's child map. _Recommend `ConnectionSet`._
- **SD-N5. Placement of the structural behaviour changes.** _Resolved by the placement of 2026-12-16 (§5.3)._ The
  earlier plan put SD-P3-B, SD-E1/SD-E6, 5b/5c and SD-H4 in "the next minor" and recommended SD-P3-B(i) as a 0.27.x
  patch and SD-P2c, SD-E1, SD-E6, 5b and 5c for after 0.28.0. The placement now puts SD-P2c, SD-P3-B (i) to (iii),
  SD-P5's SD-E1 and SD-E6, and SD-P6 5a to 5c in 0.27.0, a breaking minor anyway, which keeps 0.28.0 to the address
  flip; SD-H4 ships when its gate is met. The maintainer then dropped part of that on 2026-12-16 (SD-Q11): SD-P2b, SD-P4, SD-P9, SD-P2c's fold, SD-E3 and 5c's store half.
- **SD-N6. `locks.within`.** SD-B3 deferred `held.extend`, but composites 5 and 6 hold `versionSlot` across DROPs while taking
  `tableSet` briefly twice, which `locks.with(free, …)` plus the capture lint cannot express. The alternative,
  releasing `versionSlot` between the claim and the DROP, loses the re-check that the row is gone or archived and lets a
  republish interleave. _Recommend: the narrow `locks.within` of §2.2 (deeper ranks only, callback-scoped), not a
  general `held.extend`._
- **SD-N7. A direct versioned package DELETE becomes fail-closed.** Today it removes rows and reclaims each version in
  the background, best-effort (`deletePackage`; `cleanUpDeletedVersion`). SD-C2 makes an
  environment DELETE fail closed, and SD-A7 an unversioned package DELETE, but neither covers this route. Making it fail
  closed changes a public contract: the route becomes synchronous with the warehouse, and a failed drop fails the
  request. _Decided 2026-12-17 (SD-Q12): yes, in 0.27.0 with SD-F7 and SD-A7, so every package and environment delete route behaves one way. A single-version DELETE keeps its best-effort background reclaim._
- **SD-N8. A create meeting a `deleting` entry.** §1.2 has it wait for the delete, then replace the entry. For a
  version that keeps today's behaviour (today there is no `deleting` state: a republish of the id waits only while the delete, or its background reclaim, holds the version lock, and in between it proceeds and `reclaimOwedNow` drops what the deleted version still owes). Two cases change and are
  labelled: an environment create waits for composite 1's drops, and a republish of a package being deleted waits for the delete, its warehouse drops included since SD-N7 (today only a same-id version publish waits). The alternative is an
  immediate 409 ("being deleted, retry"), which is a **public-contract change** for every create route (environment,
  package, version publish). _Recommend: wait; take the 409 only if long waits show up in practice, as a labelled
  contract change._
- **SD-N9.** _(Withdrawn: SD-F1's mechanism is decided, SD-C1.)_

---

## Appendix B. Composite detail

The notes column of §3.1's table.

| #   | Composite                                                               | Notes                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| --- | ----------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| 1   | Environment delete                                                      | `environment` is **not** held across (b) and (c) (rule 8; the `deleting` mark keeps writes and creates out meanwhile). Entry points take the objects and their tokens, never `getEnvironment(name)`. Fails closed: a failed step returns the environment to `live` with whatever is not yet reclaimed, and fails the request so a retry finishes it (SD-F7, SD-C2).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| 2   | Package delete                                                          | **Fail-closed mode** (inside composite 1, SD-C2; an unversioned package, SD-A7; a direct versioned package DELETE, SD-N7, from 0.27.0), all inside (c)'s locks: composite 6 per version slot through its locked entry, which skips composite 6's no-lock settle (step (b) did it) and fails the request if a build is still registered rather than waiting under a lock, and composite 6P; then remove rows, folder and copies, mark version slots and package dead. A still-active run, a registered build or a failed drop fails the request with the package intact: before releasing (c)'s locks, every version slot marked `deleting` goes back to `live` with the package, and keeps its row, files and copy. A version slot whose composite 6 finished has had its own runs and tables reclaimed, so it serves live until it is built again, as an unarchived version does after a reclaim today; the others are unchanged. A retry runs the whole delete again and must find every table not yet dropped. Today's `Reclaimer.reclaimOwnedRuns` deletes every run it tried, whatever came of its drops (only a run a binding kept stays), so a table that failed to drop would be named by no run and leak. **Requirement of the SD-N7 and SD-A7 work:** in fail-closed mode composite 6 keeps every run whose drop failed, and clears its drop claims, so the retry finds the table and drops it again; the drops already done are not repeated. **Best-effort mode** (a direct versioned package DELETE today; SD-N7 retires it in 0.27.0, after which no route uses it): remove rows, folder and copies under (c)'s locks, release, then a detached pass runs composite 6 on each `deleting` version slot and composite 6P, logging failures, and only then marks the version slots and package dead. The PackageNode stays registered and `deleting` until that pass ends, so its drop claims stay visible and a republish of the package waits for the pass (a behaviour change, SD-N8: today only a same-id version publish waits, on SD-L3). Host-owned tables are untouched in both modes. Holding every version slot stops work on a version slot alone (re-check, contract capture) racing the removal. |
| 3   | Environment PATCH                                                       | Rebuilds connections and the package list. A legal `connections` → `package` nest: "never SD-L1 → SD-L2" is a property of SD-E1, not of every path.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| 4   | First publish                                                           | Moves the unversioned tree aside, sets `latest`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| 5   | Owed-drop publish                                                       | `reclaimOwedBy`, for owed records a failed or crash-cut reclaim left, or a deleted version's reclaim still settling when its id is published again (as today).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| 6   | Version reclaim                                                         | Proceeds only if, under `versionSlot`, the version slot is `deleting` or its row is gone or archived (`Reclaimer.reclaimVersion`). Reclaims what the version alone owns under `scope: version`; `scope: package` tables are composite 6P's (`Reclaimer.reclaimVersionTables` leaves them). Claims key by `leafKey` until v1's B1 and addressing D15 land (SD-B5). A host run naming a location being dropped gets 409 `MATERIALIZATION_CONFLICT` (SD-F5). No `tableSet` across DROPs.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| 6P  | Package reclaim _(new, for SD-C2 and SD-A7)_                            | Runs only for a `deleting` package. Drops the `scope: package` tables of its `auto` runs and the unversioned version slot's tables, which no version reclaim touches today; the package is dying, so holding `package` across these DROPs blocks nothing live.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| 7   | Move latest: `setLatest`, the versioned PATCH, the on-publish promotion | `package` alone, as built in #2632 (SD-F9(i)): `latest` is a package attribute. The on-publish promotion is the exception: it moves `latest` under the new version's `versionSlot`, from the publish's commit, through the store's conditional move (only while there is no `latest`); the publish answers after it. No version slot lock is needed against an archive or delete of the target, which take `versionSlot` alone: the store does that exclusion, since `setLatestVersion` moves only to an existing, unarchived version and an archive refuses the `latest`, each in its own transaction. Any move aborts the old latest's active `scope: package` auto run (SD-F9(ii)), a signal sent under `package` (rule 8: the run settles without it).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| 8   | Run start                                                               | Re-checks `latest` under the version slot token.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| 9   | Owner transition and host bind                                          | The owner or binding row write is in the same store transaction as the in-memory change, and a failed write fails the request (a behaviour change on the bind path, which retries today: SD-P3-B). Precondition: no active `auto` run (read under `tableSet`).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |

---

## Appendix C. IDs carried from the source designs

The four working designs this document replaced are not in the repository, and no document in the repository cites
their IDs, so the full map from their IDs to this document's is not kept. Two groups of their open questions are
carried here under this document's prefix, with their numbers kept so the threads that discussed them still match:

| Carried as                       | From                                       | Where                    |
| -------------------------------- | ------------------------------------------ | ------------------------ |
| SD-HO-K1–SD-HO-K12               | the host-ownership design's open questions | Appendix A.4; §1.4       |
| SD-RS-D1–SD-RS-D17 (some closed) | the runtime-split design's open questions  | Appendix A.4; §1.5, §4.2 |

Everything else those designs decided is restated in this document in its own words, with an SD- ID where it is a
decision of record (Appendix A.1, A.2).

---

## Appendix D. How we got here

The host-ownership, runtime-split and locking designs were written in parallel, each from its own slice of the
architecture review (versions, cross-cutting concerns, lifecycle), before any unifying domain
model existed. Each therefore modelled the same per-version state, ownership fact and locks from its own angle,
with its own IDs. The domain-model and locks review then built that model and absorbed the three
designs into one plan, and the maintainer's decisions of 2026-12-15 settled most of the overlaps. This document folds the
plan and the three designs into one, and leaves the evidence where it was.

---

## Appendix E. Layers: the core candidates and the layer order (proposal, SD-Q5)

Status: a proposal for review before SD-P1L; nothing here is built. It names files and directories on `main`; it
gives no counts, since the counts of earlier revisions came from an unchecked parser (§4.3). The lint rule's allowlist
is the count: SD-P1 lands SD-R13–SD-R17's entries (SD-Q13), and SD-P1L the layer order's.

### E.1 Core candidates

**Rule.** A flat `service/*.ts` file is a candidate for `service/core/` when every import it makes reaches another
candidate, `service/materialization/domain/`, a root file that is not an entry point, `settings/` or `storage/` (a
fixpoint), and a subdirectory imports it (otherwise moving it buys nothing). **Decided (SD-Q7):** core may import
`settings`; what it reads from `storage` goes behind an interface in SD-P1L.

| Group                                   | Files                                                                                                                                                                                                                                                                                                                                                                                    | Proposal                                                                                                                                                                                                                              |
| --------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Malloy text and identity                | `malloy_lexer_core`, `malloy_text`, `query_text`, `quoting`, `view_call`, `old_key_forms`, `overlay_key`, `source_identity`, `variant_copy`, `reserved_catalog_names`, `bounded_sql`, `single_select`                                                                                                                                                                                    | `service/core/`                                                                                                                                                                                                                       |
| Annotation reading                      | `annotations`, `annotation_facts`, `annotation_reader`, `column_note`, `composite_row_filter`, `filter`, `index_note`, `motly`, `authorize_grammar`, `authorize_lock`, `authorize_routes`                                                                                                                                                                                                | `service/core/`                                                                                                                                                                                                                       |
| Package facts and process               | `package_manifest`, `package_revision`, `background_work`, `event_loop_yield`                                                                                                                                                                                                                                                                                                            | `service/core/`                                                                                                                                                                                                                       |
| DuckDB instance                         | `duckdb_fatal`, `duckdb_hard_close`, `duckdb_instance_caps`, `duckdb_instance_sharing`, `duckdb_lockdown`, `duckdb_open_transaction`, `duckdb_session_setup`, `duckdb_spill`, `duckdb_statement_gate`†, `ducklake_catalog_unavailable`                                                                                                                                                   | `storage/duckdb/`, as §4.3 already proposes for `duckdb_fatal`; SD-P8's `duckdbFiles` registry lives beside them                                                                                                                      |
| Connections, credentials, introspection | `azure_introspection`, `cloud_storage_secret`, `connection_digest_peers`, `connection_public_view`, `connection_type`, `gcp_impersonation`, `gcs_s3_utils`, `google_credentials`†, `introspection_helpers`, `introspection_sql`, `managed_catalog_scope`, `postgres_conninfo`†, `proxy`†, `query_metadata`†, `query_router`, `resolve_environment`†, `statement_cancel`, `storage_read`† | not core: a connections subdomain (`service/connections/`), which SD-P7's `ConnectionSet` and SD-P8's `ConnectionHandle` would also live in. **Decided (SD-Q8):** it moves in SD-P7, not SD-P1L; the directory's name goes with SD-P7 |

The flat candidates that no subdirectory imports stay flat until a phase gives them a home (SD-P1's
`registry_keys.ts` and `package_node.ts` among them; `package_node.ts` goes to `service/environment/` with SD-P2a).

**One edge from core.** These flat files are blocked by a single import, so a small move frees them:
`identity.ts` ← `versions/version_service` (`LATEST_VERSION_ALIAS`, `requestedVersionId`); `package_load_deadline.ts`
← `sessions/scope`; `simulation.ts` ← `dialects/publisher`; `same_catalog_tables.ts` ← `dialects/ducklake_catalog`;
`bigquery_table_get.ts` ← `dialects/types`; `surface_view.ts` ← `governance/ir/compiled_model`; `authorize.ts` and
`caller_joins.ts` ← `governance/ir/prepared_query`; `build_statement.ts` ← `governance/governed_runnable`;
`model_annotation_findings.ts` ← `annotation_near_miss`. The `governance/` ones are not back edges to cut: they show
that `governance/` belongs below the files that read it (E.2).

### E.2 Layer order

Top to bottom:

1. adapters (`controller/`, `mcp/`, `routes/`, `runtime/`, `usecases/`, `logs-package/`, `malloy_behaviour/`, and the
   root entry points `server.ts`, `server-old.ts`, `main_server.ts`, `admin_server.ts`, `app_services.ts`, `check.ts`,
   `load_and_exit.ts`, `instrumentation.ts`)
2. `retrieval/`
3. `service/environment` and the Server root (`environment.ts`, `environment_store.ts`)
4. flat orchestrators (the other flat `service/` files)
5. `service/package` (`package.ts`, `package_load_deadline.ts`, `package_load_gates.ts`)
6. `package_load/`, above the subdomains, because it imports many subdomain files and they import it rarely
7. subdomains (every `service/*/` directory except those below)
8. the model layer (`service/model/`, SD-Q8): `service/governance/**` and the flat files whose subdomain imports are
   only `governance/` reads of a compiled model: `access_record`, `authorize`, `bigquery_table_get`,
   `build_statement`, `caller_joins`, `classification`, `classification_findings`, `compile_facts`,
   `filter_binding_guard`, `gate_classification`, `given`, `identity`, `model_annotation_findings`, `model_policy`,
   `model_runtime`, `probe_compiler`, `same_catalog_tables`, `simulation`, `surface_view`. Most subdomain →
   orchestrator edges land on these files, so moving them removes most upward edges
9. `service/core` with `service/materialization/domain`
10. `storage/`
11. `settings/`
12. root leaves (every other root file: `logger.ts`, `errors.ts`, `error_code.ts`, `utils.ts`, `config.ts`, the
    metrics files, …)

**Open questions for the review.** (a) _Decided (SD-Q8):_ the model layer is `service/model/`. It sits beside
today's flat `service/model.ts`, an orchestrator, which resolves first for `./model`; that file needs a new name or an
explicit `./model/index` in the move. (b) Some model files still import subdomains (`compile_facts` → `entities/`,
`extracts/`; `model_runtime` → `deprecated/`, `extracts/`; `access_record` → `logs/`): they would be allowlist entries,
listed, not cut. (c) Some root leaves import upward (`errors.ts` → `service/inputs/binding_check`,
`materialization_metrics.ts` → `materialization/domain`, `config.ts` → `retrieval/`): the metrics files may belong
with their subdomains rather than at the root.

---

## Appendix F. The version rules' object across a row-id change (SD-Q4)

Status: a proposal, decided (SD-Q6) for SD-P2a; not built. What it says of today is read from `Environment.bindVersions` and `VersionService` on `main`.

**What happens today.** `Environment.bindVersions` keeps its `VersionService` when called
again with the same environment row id, and builds a new one when the id differs. The id differs only when a live
`Environment` writes its rows again (`writeEnvironmentRows` → `bindEnvironmentRow` → `addEnvironmentMetadata`) after
its catalog row has gone, so a new row is minted: on a reload or load of an environment whose row was deleted under
it (by another process sharing a Postgres catalog, or a restored `publisher.db`). No in-process path was found that
reaches it: an environment DELETE takes the object out of the registry before deleting the row, and the release of
the built-in `logs` row runs before the configured environment is added. Every such sync runs under the
environment's SD-L0 (SD-F8).

What the new object drops, and what that does in the window where the old one is still referenced (any request that
read `getVersionService()` before the rebind keeps the old object):

| State on `VersionService`                                                                               | Keyed by                                      | On a new row id today                                                                                                                                                                                  | Proposal                                                                                                                                                                                    |
| ------------------------------------------------------------------------------------------------------- | --------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `versionLocks` (SD-L3), `filesLocks` (SD-L3′)                                                           | folded package, version spelling key          | new, empty maps: a request on the old object and one on the new do not exclude each other, though both write the same version folders (`VersionStore` is keyed by the environment's path, not its row) | **keep**: the version identity has not changed                                                                                                                                              |
| `cache` (compiled copies)                                                                               | package, version                              | a new, empty cache; the old copies are never released (their connections and memory leak) and keep answering requests that hold the old object                                                         | **release** them through the cache's own evict path, as `unloadVersionForMemory` does, so their connections drain rather than leak; the new row names no version, so none is served from it |
| `pendingRebinds`                                                                                        | `package@version`                             | lost: the new object's `registeredVersions` misses a manifest a bind is replacing, so a reclaim in that window may drop a table only the previous manifest names                                       | **keep**                                                                                                                                                                                    |
| `publishesInFlight`, `versionsPublishing`, `packagesToRemove`                                           | package, `package@version`                    | lost: `/status` stops reporting the in-flight publish, and a package whose last version a racing delete took is not removed                                                                            | **keep**                                                                                                                                                                                    |
| `records`, `latestSeen`, `latestWritten`                                                                | package                                       | lost, which is right: they describe the old row                                                                                                                                                        | **forget** (the rebind's one reset)                                                                                                                                                         |
| `restoreFailedAt`                                                                                       | package, version, content hash (`ContentKey`) | lost: one extra fetch of a missing folder                                                                                                                                                              | **keep**: the content has not changed                                                                                                                                                       |
| `publishedManifests`                                                                                    | `package@folder` (`DirKey`)                   | lost: one extra read                                                                                                                                                                                   | **keep**: the folder has not changed                                                                                                                                                        |
| `environmentId`; the host hooks (`downloaderFor`, `contracts`, `purgeWithPackageRow`, `packageRemoved`) | —                                             | the new object's                                                                                                                                                                                       | **replace in place**                                                                                                                                                                        |

**Proposal.** The `VersionService` is a field of the Environment for the Environment's whole life (SD-K-D2), as the
`versionSlot` registry will be in SD-P2a. `bindVersions` with a different id calls `versionService.rebindRow(environmentId,
hooks)`, under the environment's SD-L0, which replaces the row id and the hooks, forgets the three row-derived memos,
evicts and releases the cached copies, and keeps the rest (SD-Q6). `Environment.boundEnvironmentId` and `contractStore` change
with it. A request that read the object before the rebind then reads and writes the new row, not the deleted one.

**Why it is not in SD-P1.** Keeping the state attached is the point, and it changes behaviour in the rebind window:
SD-L3 and SD-L3′ now exclude across it, an in-flight publish or bind writes under the new row instead of failing against
the deleted one, and the old copies are released rather than leaked. None of that would move a planned golden (no
scenario reaches the window), but it is not neutral, so per SD-Q4 it stops here. **Decided (SD-Q6):** it ships with SD-P2a
as a labelled behaviour change, beside the Environment's `life` and the delete protocol.
