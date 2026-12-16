# The server's domain model, ownership, runtime state, seams and locks (design of record)

Status: design of record, revision 3 (2026-12-15), with the maintainer's P1 decisions of 2026-12-16. **Most of it
is planned, not built.** What is on `main`, what is on an unmerged branch, and what is only decided is stated at the top
of each section and summarized in [What is on main](#what-is-on-main-and-what-is-planned) below; checked against
`main` at `23c312df5f`. The two reviews this revision answers are working documents, not in the repository. Code cites
were taken at `ab34d7503` (which includes #2555, #2556, #2540 (PR A), #2560 and #2551) and on the P0 and P1 branches; a
function name stands in where a line moves often, and line numbers drift. Paths are under
`packages/server/src/service/` unless they start with `docs/`, `src/` or `storage/`. No effort estimates. New public
names are marked _(pending)_; internal names are listed in §7.

**This document replaces** four working designs that are not in the repository: host ownership (HO, K1–K12), the
runtime split (RS, D1–D17), locking (LK, revision 4) and the domain-model and locks plan (PL, revision 4), with its
evidence (DM, the domain model; LOCKS, the observed lock graph; three operation traces; the rehome analysis; and
the architecture review slices). Appendix A maps every decision, invariant and phase ID of those documents to where
it went.

**ID conventions.** The source documents reused the same IDs for different things (K7, K10, R1, C1, B3, D1–D4,
P1). This document keeps the maintainer's decision IDs as used (K-D1…K-D5, A6–A8, B1–B6, C1–C3, D1–D4), the point
fixes F1–F16 and R1–R3, and the structural phases P0–P9. Host-ownership's contract phases are H1–H6. Open
decisions carried from a source keep its ID with a prefix (HO-K*n*, RS-D*n*); new ones are N1–N9. Invariants are
I1–I22. Binding unification's phase 1 is written BU-P1.

---

## 0. Summary

Ad-hoc locking was a symptom. Where an aggregate has one owner, its locking is clean (a run, an extract
generation, a package name's phase). Where ownership is split, it is ad hoc: the binding, the stored table, the
run's parent, the connection, and the per-version state held in `Environment`. Two thirds of the traced
problems have a modelling cause: no owner, an unnamed cross-aggregate operation, or a lock keyed by an object or
a name rather than an identity. There is no deadlock today; the failures are missing exclusion.

The work runs in two tracks, in this order:

1. **Point fixes** (§5.1) on today's locks, shipped in patches. They carry almost all of the correctness value.
2. **The structural track** (§5.2): one object per identity, locks as fields, tokens, the VersionSlot's state, the
   TableSet, the seams, the binding. Its payoff is that the next fix has nowhere to go wrong.

### What is on main and what is planned

**On main since 0.26.0** (tag `v0.26.0`), the point fixes on today's locks:

- #2598: one environment mutex per name (L0), so concurrent reloads of one environment build it once.
- #2600: a deleted package forgets its host marks (RS's B3 point fix; the reason F11 was removed).
- #2611: F1, a deleted DuckDB connection's instance is retired and its files moved to `.retired/` (I5).
- #2612: F2, a reload reads the `manifestLocation` it keeps, and the package it reinstalls, under L2.
- #2620: F4 and C3 (`deleteTable` refuses a destination schema's table; `adminSchema`), F15 (the caller drop
  try-takes L5 and refuses 409), and F5 (both reclaim entry points decide under L4 with drop claims and drop with no
  lock held, through `TableClaims.withDropClaims`).

**On main for 0.26.1** (#2632, merged after `v0.26.0`): F3, F6, F8, F9(i), F10, F12, F13, F14, F16, R1, R2 (pinned
by specs; no code change was needed) and R3, plus follow-ups to #2611 and #2612. F8 is built on today's per-name
map: create, PATCH and delete take L0, now keyed by the folded name. The mutex fields of §2 are P2a's.

**On unmerged branches**: P0's characterization specs and lock goldens (`refactor/026x-p0-characterize`) and P1's
registry keys and package registry (`refactor/027-p1`). Neither is on `main`; §5.2 describes what each holds.

**Planned for 0.27.0**: the structural phases P1–P8 (except P6's version slot move) and the breaking changes A6, K-D5,
F7 with A7 (and N7 if decided), F9(ii) and B6, in the waves of §5.3. **Decided, not built, and later than 0.27.0**: B5
step 2 with addressing D15 (0.28.0), K-D3's move of the binding to the VersionSlot, the fence (D3), and the host-ownership
contract phases H3–H6.

So the model (§1), the ranks and acquisition point (§2), the composites and events (§3) and the module map (§4)
describe the target. Where today's code already behaves as the target says, the section says so and names the PR.

---

## 1. The model

Status: decided (K-D1, K-D2), not built. On `main` the tree is implicit: `EnvironmentStore` holds environments by
name, each `Environment` holds its unversioned `Package` copies by name and one `VersionService` for its versions,
and the locks are maps keyed by name (§2.1's "Today" column). There is no `PackageNode`, `VersionSlot` or `TableSet` object
on `main`; P1 (pending, unmerged) adds `PackageNode`.

### 1.1 The tree (K-D1)

```
Server root  (today's EnvironmentStore)                                 lock: server (5)
 ├─ registries: environments [name as spelled, Q1], nameClaims [leafKey; TableLocation from P9], duckdbFiles [real path]
 ├─ infrastructure leaves: Settings, Store (publisher.db), engine pools, content memos
 └─ Environment [name as spelled; field EnvironmentId]                  lock: environment (10)
     ├─ registry: packages [packageKeyOf: spelled until A6]
     ├─ ConnectionSet                                                   lock: connections (20)
     │    ├─ Connection [name] ──► ConnectionHandle [generation]
     │    └─ Destination [name]
     └─ PackageNode [packageKeyOf]                                      lock: package (30)
          ├─ attributes: latest, scope, schedule, PackageLifecycle phase
          ├─ registry: version slots [version spelling key]; field: the unversioned version slot
          ├─ ExtractSet ──► Extract [address] ──► Generation [N]        claim X3 (head row)
          ├─ TableSet  (one per package, every scope)                   lock: tableSet (50)
          │    ├─ StoredTable [TableLocation]; ownedBy: package | versionSlot
          │    └─ registry: runs [RunId] ──► Run                        claims X1, X2, X4
          └─ VersionSlot [version spelling key | unversioned]            lock: versionSlot (40)
               ├─ record: row, files (immutable while the version slot lives), contract, owner
               ├─ runtime state, VersionPhase (§1.5)
               ├─ Binding (inner commit chain, unranked)
               ├─ Plan (inner refresh chain, unranked)
               └─ Copies: resident / beside / retired  (today's `Package` class)
```

Every node is one object for its whole life. A Copy is not an aggregate: it is a compiled value, swapped freely,
and immutable once the binding has moved to the VersionSlot (§1.5). The Server root is today's `EnvironmentStore`; no
rename is required. `PackageNode` is the package aggregate, distinct from the `Package` class (A8).

**VersionSlot is not v1's Slot.** [publisher-v1.md](../publisher-v1.md#catalog-records) keeps the word **Slot**
(decided) for the unit that owns tables and holds one active run: the version under `scope: version`, the package
under `scope: package`, which is what `materialization_runs.active_key` encodes. This document's **VersionSlot** is
always one version (or an unversioned package's one copy), whatever the scope; it holds the version's row, files,
owner, binding and runtime state, not its tables. The two map as follows:

| `scope`   | v1's Slot (`active_key`) | Here                                                                                                                      |
| --------- | ------------------------ | ------------------------------------------------------------------------------------------------------------------------- |
| `version` | `<package>@<version>`    | the VersionSlot; its runs and tables live in the package's TableSet, and the one-active-run claim (X1) is per VersionSlot |
| `package` | `<package>`              | the PackageNode; its TableSet owns the tables and X1 is per package. The package's VersionSlots still each hold a binding |
| none      | `<package>`              | the PackageNode's unversioned VersionSlot, with X1 per package                                                            |

So X1 is the in-process form of v1's unique `active_key`, and a StoredTable's `ownedBy: package | versionSlot` is
v1's `physical_tables.owner_slot` read through the same scope rule.

### 1.2 Identities, registries and object life (K-D2)

Status: decided (K-D2, amended by Q1), not built. The key codecs named below (`registry_keys.ts`) are P1's, on the
unmerged `refactor/027-p1` branch; `life`, dead marks and the create/delete protocol are P2a's (0.27.0). On `main`,
`bindVersions` still replaces the `VersionService` on a new row id, and an environment delete-and-add can still leave
two objects over one directory (P0's registries spec, also unmerged, pins both).

- **One object per identity, for its whole life,** updated in place and never replaced. Replacement is a bug
  to remove: `bindVersions` swapping the `VersionService` when the row id changes, and an environment
  delete-and-add leaving two live objects over one directory.
- **Locks and per-aggregate state are fields on the object.** A lock lives as long as its aggregate, so there
  are no lock maps to prune and nothing to refcount.
- **The only maps are registries of children,** each a field of the parent, changed only under the parent's
  lock: `server.environments` by the name as spelled and `environment.packages` by `packageKeyOf` (spelled until A6,
  then folded; Q1, Q2), `package.versionSlots` by the version's spelling
  key (`versionSpellingKey`, the canonical form of the version id), `tableSet.runs` by run id, and the root's
  `nameClaims` and `duckdbFiles`. Every other module-level `Map`, `Set` or `WeakMap` holding domain state moves onto
  its owner or is deleted; an allowlist of content memos, and the leaf-keyed `tableName` lock until B5's second
  step, stay (shrink-only, B1's lint).
- **Every aggregate carries `life: creating | live | deleting | dead`.** It is orthogonal to the load phases
  (`PackageLifecycle` on a PackageNode, `VersionPhase` on a VersionSlot, §1.5). A `creating` version slot is invisible to
  `/status`, as a publish's version is today (#2555 keeps the publish scope in `PackageLoadTracker`). A `deleting`
  object refuses new runs, writes and child creates (run start re-checks it, composite 8); its reads continue until
  its row goes, except an environment, whose lookups answer 404 from the start (F7). `dead` is terminal.
- **Create:** under the parent's lock, check the registry, insert the new object as `creating`, and take the
  child's lock before releasing the parent's if the creation continues. **The registry entry is the
  reservation for its key**: it exists before any expensive work and stays until the delete finishes. Two creates
  of `Sales` and `sales` meet at one entry; a create meeting a `creating` entry gets today's "already exists"
  conflict. **A create meeting a `deleting` entry waits for it to die, then replaces it**, which is what today's
  key-based locks do (a publish waits on L2 or L3 behind a delete or a version reclaim); if the delete fails closed
  and the object returns to `live`, the waiter gets "already exists". The alternative, an immediate 409, is a
  public-contract change and is N8.
- **Delete:** mark the child `deleting` under its own lock; **abort and settle its runs with no lock held** (a run
  takes `package` to compile, binds its own version slot at commit and writes run metadata under `tableSet`, so settling
  under those locks would block until the settle timeout, as `environment.ts:2707` says and `deletePackage` does at
  `:9494`); then take the child's locks, abort again without waiting (today `:9496`), reclaim through composite 6's
  protocol (no `tableSet` across DROPs), remove rows and files, mark `dead`, release; finally, under the parent's
  lock, remove the entry if it is still that dead object. The registry change is under the parent's lock; the
  teardown is not, because holding the parent across warehouse drops would serialize every sibling (N1). A waiter
  that wakes on a dead object stops with `Gone` (today's 404). A dead object is never revived.
- **No identity change moves a hashed name.** Physical names, extract addresses, readable names and marks keep
  today's inputs. A golden guards every identity phase. An environment recreated under a deleted one's name does not
  inherit its tables, because the delete reclaims them and fails closed (F7, C2).

| Identity              | Shape                                                                           | Rule                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| --------------------- | ------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `EnvironmentKey`      | the name as spelled (`environmentKeyOf`, `registry_keys.ts`, P1, pending)       | **Not folded in 0.27.0** (Q1, amending K-D2): config deliberately loads case-variant environments (`config.ts`, `warnOnCaseVariantEnvironments`), so folding would merge two served environments. A create of a case variant stays refused (`assertNoCaseVariantEnvironment`) and L0 stays keyed by the folded name (F8). Revisited with the 0.28.0 breaking set. `EnvironmentId` (the minted row id) is a field, used for the store. The name stays the input to every hashed name.     |
| `PackageKey`          | (environment, `packageKeyOf(name)`)                                             | One codec, `packageKeyOf` (`registry_keys.ts`, P1, pending). **P1's codec keeps the name as spelled** (Q2), so P1 changes no behaviour (`Environment.packages`, `environment.ts:781`). A6 switches the codec to the folded name when it adds the case-variant refusal: folded because the package folder folds on macOS and Windows; display keeps the case.                                                                                                                             |
| `VersionSlotKey`      | (package, spelling key \| null)                                                 | One codec, `keyOf()`. The three string encodings in `Environment` go. `restoreFailedAt` (by content) and `publishedManifests` (by directory) keep their own dimension as `ContentKey` and `DirKey`.                                                                                                                                                                                                                                                                                      |
| `TableSetKey`         | `PackageKey`                                                                    | Package-wide for every `scope`, as L4 is today (`table_claims.ts:49-56`): host runs can name another version's table, and `assertTablesFree`, `markSuperseded` and `forgetUniquenessPasses` read every run of the package. `scope` decides who owns and reclaims a table, not the exclusion.                                                                                                                                                                                             |
| `TableLocation`       | (warehouse identity, folded fully qualified name, as the warehouse resolves it) | A stored table's identity for ownership and the manifest map (K-D4). Exact only once addressing D15's warehouse identity lands and the location is resolved, so **every claim (write X4, drop, `name=`) keys by its leaf projection, `leafKey`, until P9** (B5 step 2, 0.28.0), as `assertTablesFree` does today (`table_claims.ts:72-73`): a finer key misses two connections reaching one schema under different names. No physical rename. The ledger key goes with delta-planner D2. |
| `RunId`, (address, N) | as today                                                                        | none                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |

### 1.3 Aggregates and invariants

Status: the aggregates are planned (P1–P8). Some invariants already hold on `main` through point fixes: I5 (F1,
#2611, 0.26.0); I14's drop-claim half (F5, #2620, 0.26.0); I16 (F3, #2632, 0.26.1); I7's first half, `latest` moving
only under L2 (F9(i), #2632, 0.26.1); I17's "an aborted run does not start a swap" (R1, #2632, 0.26.1). I3 and I7's
abort (F7, F9(ii)) are planned for 0.27.0; I8 is K-D5 (0.27.0); I10, I11's owner check and I13's owner rule need H2
(P3); I19–I20 are host-contract phases, built only if their gates are met.

| Aggregate                | Owns                                                                                                                                                                                                                  | Invariants                                |
| ------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------- |
| **Server root**          | the three registries; `failedEnvironments`; `server`                                                                                                                                                                  | I1                                        |
| **Environment**          | row, `EnvironmentId`, the package registry, status priming, `life`, `environment`                                                                                                                                     | I2, I3                                    |
| **ConnectionSet**        | rows, `apiConnections`, destinations, both Malloy configs, `connectionGeneration`, retired generations, the `*Authoritative` flags                                                                                    | I4, I5                                    |
| **ConnectionHandle**     | the per-handle facts held today in module-level side tables (inventoried in the review's working notes)                                                                                                               | dies with its generation, after it drains |
| **PackageNode**          | `packages` row, version slot registry and unversioned version slot, `PackageLifecycle`, `latest`, `scope`, publish-in-flight state, schedule, ExtractSet, TableSet, `simulationCaches`, retrieval rows, `package`     | I6, I7, I8                                |
| **VersionSlot**          | version row and files, contract (the captured contract and recorded `contractLocation`, which #2556's `GET …/contract` reads), `owner`, runtime state and `VersionPhase` (§1.5), Binding, Plan, Copies, `versionSlot` | I9–I13                                    |
| **TableSet**             | write claims (X4) and drop claims, `writesTables`, `buildsInFlight`, the run registry with each run's in-memory state (moved off `RunLifecycle` and `MaterializationService`), run metadata, `tableSet`               | I14, I15, I16                             |
| **Run**                  | row, lease, abort controller, the host's fence epoch if D3 is built                                                                                                                                                   | I17                                       |
| **NameClaims** (root)    | one entry per location built under `name=` or a host name, keyed by `leafKey` until P9, then by `TableLocation`                                                                                                       | I18                                       |
| **Extract / Generation** | head row, generation tables, tags                                                                                                                                                                                     | written once, monotone, one winner (X3)   |

**Invariants**

- **I1** A registry changes only under its parent's lock.
- **I2** Every environment write holds `environment`: PATCH, reload and delete. A create holds `server` to insert.
- **I3** An environment delete leaves nothing: no row, directory, run or warehouse table it owns (F7, C2).
- **I4** A connection edit is one swap to generation g+1, read and written under `connections`.
- **I5** A deleted connection's DuckDB instance is retired at delete: its in-flight calls finish, no later connection
  joins it, a recreate waits for it to close and opens empty, and its files move to `.retired/`, removed at the
  drain's release or by the startup sweep, never later by name (F1, #2611).
- **I6** One phase per package name (`PackageLifecycle`).
- **I7** `latest` names an unarchived version slot. It moves only under composite 7, and a move aborts the old latest's
  active `scope: package` auto run (F9, C2).
- **I8** `scope` is one package attribute. A publish that changes it while another unarchived version exists is
  refused (K-D5).
- **I9** A version slot's files are immutable while it lives; its removal holds `versionSlot`.
- **I10** A version slot has exactly one `owner`, persisted in `versions.owner`, changed only by a transition (§1.4.3),
  row first and strictly, under `versionSlot`.
- **I11** A compile started under an owner, connection generation or binding record the version slot no longer holds never
  becomes active (the superseded-compile loop, `MAX_SUPERSEDED_COMPILES` at `environment.ts:5722`, re-checked at
  install under `versionSlot`).
- **I12** Retained verdicts apply only to the same content hash; a delete forgets everything, timers included.
- **I13** The Binding has one writer, commits both tiers or neither, never binds the run store for a host-owned
  version slot, and a run's commit binds its own version slot before MANIFEST_FILE_READY.
- **I14** One writer per stored table (X4, keyed by `leafKey` until P9). A table is never claimed for writing while a
  drop of it is in flight (F5).
- **I15** The marker is never ahead of the contents.
- **I16** Run metadata has one writer path, under `tableSet` (F3).
- **I17** `VALID_TRANSITIONS`; X1 one active run per version slot (or package); X2 the lease; an aborted run does not start
  a swap (R1).
- **I18** Two packages never build one location at once.
- **I19** A table a replica acknowledged retired is neither read nor newly bound there until withdrawn (only if H5
  is built).
- **I20** Only Publisher writes a marker; every carrier holds it verbatim; one codec reads it.
- **I21** Copy-bound facts live exactly as long as today until the binding moves; version slot facts survive an eviction.
- **I22** Only legal version slot moves (§1.5).

### 1.4 Ownership

Status: open (HO-K1–K12, §6.2), not built. On `main`, host ownership is the four homes ORed in `isHostOwned` that
§1.4.1 describes; nothing of H1–H6 has shipped. Every public name in this section is _(pending)_.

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
| instructed run              | implicit adopt until H4, then 409             | yes                                                 |
| contract                    | captured here                                 | the host's `contractLocation`                       |
| input authority             | local check and re-check timer                | a host refusal stands until a newer record heals it |
| reclaims what only it reads | Publisher                                     | the host                                            |

Every host-vs-standalone branch (today: four homes ORed in `isHostOwned`, row-only reads elsewhere) asks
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

**Proposed amendment to v1, pending the maintainer's sign-off.** v1 decided that "a version a host has bound stays
host-owned": once a host binds a version with a `manifestLocation`, the server never binds its own runs' tables to
that version again ([publisher-v1.md, Materialization and serving (2026-11-17)](../publisher-v1.md#materialization-and-serving-2026-11-17)).
Step H4 below reverses that on v1: ownership comes only from the declared `owner`, so a `manifestLocation` bound on a
`standalone` version is an external binding that leaves the owner alone, and a clear returns the version to its own
run store rather than to live. Until H4, and on v0 always, a manifest bind that binds, or an instructed run, on a
`standalone` version adopts it as `host:legacy`, written by the transition under `versionSlot` and counted
(`version_owner_implicit_adopt_total`, _pending_). After H4 (breaking, v1 only): a bind on a `standalone` version
leaves the owner alone, and an instructed run or a binding-record push to one answers `409 VERSION_NOT_HOST_OWNED`
_(pending)_. **This amendment is not decided.** If the maintainer keeps v1's rule, H4 is dropped and the declared
owner only adds an explicit way to reach the state a bind reaches today.

#### 1.4.4 The marker

Hosts keep echoing the ledger in `buildInstructions.ledger` (delta-planner D2 as corrected); standalone reads its
marker from its bound manifest; one `DeltaMarker` and one codec per home read both. M1 (additive): `LedgerEntry`
gains `v: 1` and `check` (sha256 of its canonical JSON without `check`) _(pending)_; an echoed entry whose `check`
fails keeps its core fields, drops its extension chain, and warns `ledger-entry-rewritten` _(pending)_ once per
lineage. The host's obligation is unchanged: store the entry whole and echo it.

#### 1.4.5 The retire handshake (on the shelf, HO-K6)

Built only if the host team's answers show that Credible comparing `boundManifestDigest` plus drop guard (a) is
not enough. Then: `POST …/environments/{env}/retirements` (idempotent per `retirementId`; same id, other tables:
`409 RETIREMENT_CONFLICT`), `GET …/retirements/{id}` (`held` | `released`, `heldBy`), `DELETE` to withdraw
_(all pending)_. A table is `released` on a replica when, re-checked under the drop's locks: no loaded copy binds
it; no registered unarchived version's manifest names it; no committed run of a loaded version names it;
`max(query.timeoutMs, query.maxTimeoutMs)` has passed since its last unbinding here (held forever if either is
`0`), stamped by one writer `noteUnbound`; and no active run or extract build reads it. A bind that adds a held
table (judged against the version slot's persisted last-bound table set, never its URI), or names a released one, answers
`409 TABLE_RETIRED` _(pending)_. State lives in the local `publisher.db`; `/status` gains `bootId` _(pending)_,
and the host re-POSTs outstanding retirements to a replica whose `bootId` changed. Standalone reclaim keeps
conditions 1 and 3 only (HO-K12).

### 1.5 The VersionSlot's runtime state and the binding

Status: planned. The VersionSlot's fields and `VersionPhase` are P3 (0.27.0); the binding's one writer is P6 5b/5c (0.27.0);
K-D3's move of the binding to the VersionSlot is later than 0.27.0. On `main` the per-version state is the `Environment`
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
  contentHash?: string; // guards retained verdicts (I12)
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
`packageRetired`, `hostMarkCleared`, `delete`, `packageRemoved`), until P3-B makes every delete forget everything.

**`VersionPhase`** mirrors #2555's not-loaded cause as data beside the phase, so the wire enum maps 1:1. Deletion
is `life`, not a phase.

```ts
type VersionPhase =
  | { kind: "registered"; cause: NotLoadedCause | null }
  | { kind: "loading"; superseded: number; prior: NotLoadedCause | null }
  | { kind: "serving" }; // archived is read from the row, never mirrored
```

| Event                                 | From → to (mirroring `versions/version_cache.ts` at the base)                                                                                                                                                              |
| ------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `register`                            | a new VersionSlot object → registered(null); never a dead version slot (a republish is a new object)                                                                                                                       |
| `beginLoad`                           | registered → loading (the cause is kept and still reported during a retry)                                                                                                                                                 |
| `superseded`                          | loading → loading (+1)                                                                                                                                                                                                     |
| `loaded`                              | loading → serving (cause cleared); serving → serving (a load's copy replaces a placed one: mirrored, flagged, RS-D17)                                                                                                      |
| `placed`                              | registered or loading → serving (the load stays in flight); serving → serving (no-op, newcomer released)                                                                                                                   |
| `loadFaulted(e)`                      | loading → registered(load_failed), only for a version fault not overtaken; serving → no-op                                                                                                                                 |
| `loadAborted`                         | loading → registered(prior), including a load overtaken by an evict; serving → no-op                                                                                                                                       |
| `evicted(cause?)`                     | serving → registered(cause, else the last recorded cause): a cause-less evict keeps a stale `load_failed`, as `evict` does (`:194-211`), pinned by G1; a failed rebind passes `bind_failed`; loading or registered → no-op |
| `detached(cause?)`                    | serving → registered, as `evicted`, but the copy moves to `copies.retired` for the build holding it (`detach`, `:214`)                                                                                                     |
| `replaced`                            | serving → serving (the beside swap, `replaceIfGeneration`)                                                                                                                                                                 |
| `restoreNotLoaded(prior)`             | registered → registered(prior) after a rolled-back change, unless a newer non-`load_failed` cause was recorded since (`:294-310`)                                                                                          |
| `recordApplied(g)`, `recordDiscarded` | any → same                                                                                                                                                                                                                 |

A reload beside the served copy is not a phase event; `/status`'s `loading` and `loadingSince` keep coming from
`PackageLoadTracker`. `LEGAL_FROM` is strict under test, and production logs a violation (N3). A version slot is `forget`-ed
when it dies, timers included.

**The binding belongs to the VersionSlot (K-D3).** Today its facts are split three ways: per copy (`BindingLifecycle`),
per version in `Environment`, and in the row. Two copies of one version slot can disagree. In the target the VersionSlot's
Binding holds what is bound (database entries, extract generations, URI, digest, status, revision) with one
writer, and each Copy holds only the immutable `Snapshot` it compiled over, so a draining retired copy reads what
it pinned. Until the move (P6), the per-copy binding facts (`boundManifests`, `storeBindingReads`,
`settledVersions`, `storeUnreadCopies`, the refused-recheck timer's copy) are mutable fields of the Copy, written
only under `versionSlot`; that transitional placement replaces today's three `WeakMap`/`WeakSet`s and keeps their
lifetime. The move needs 5c (PR A, #2540, has merged), ideally K-E (cost, not correctness), and keeps the commit's
own-version-slot bind before MANIFEST_FILE_READY (`ManifestCommitter.commit`, `manifest_committer.ts:178`, rebinding through
`rebindVersionFromStore`, `:572`).

### 1.6 The run aggregate and the host contract

Status: the per-worker guarantees and the point fixes below are on `main` (R1–R3 since 0.26.1, #2632). D4's
obligation is decided but not yet written into the host contract, [host-integration.md](../host-integration.md)
(#2560), which does not mention it. The fence (D3) is decided, not built.

**Guaranteed per worker:** the lock hierarchy; X1 and X2 per store; a swap leaves the old table or the new one; one
extract build per address wins (X3); the host-owned refusals; a package unload aborts its runs, bounded by
`settleWithinMs`. **Added by point fixes:** an aborted run does not start a swap, though an abort during the swap
can land (R1); an abort cancels the warehouse job where the dialect allows (R2); the single-active 409 names the
active run in `details.activeMaterializationId` and `details.activeVersion` (R3, D2).

**Standalone topology:** one process per store, one writer per warehouse table. Nothing detects or supports a
second standalone replica. Multi-replica coordination exists only where Credible needs it.

**The host's obligations** (D4; to be added to the host-contract doc #2560 added): never have two workers write one stored physical name.
The 2026-12-10 prod near-miss came from a rehome's own create that timed out but was accepted. The control plane
fixes it itself: a fresh generation per rehome for non-delta work, adopting or stopping the run the 409 names after
an ambiguous create, and a deferred drop when it gives up on an unreachable worker.

**The narrowed fence (D3, scope only):** `buildInstructions.fence` and `host_fence` _(when built)_, checked at an
extract generation claim (inside the DuckLake transaction), at in-place writes (deltas, in-place full refreshes at
the serving name; atomic only on Postgres and DuckDB), and on a stale commit or ledger advance (Publisher echoes the
epoch, the host refuses the stale one). Stored tables on BigQuery and Snowflake rely on the fresh generation. Built
after K-E, outside the flip release, with Credible's sign-off.

---

## 2. Locks

Status: the ranks, names and the acquisition point are decided (K-D1, B1) and planned for P2a (0.27.0). The "Today"
column of §2.1 is what is on `main` after 0.26.1's #2632: the locks are maps keyed by name, held in the order
environment (L0) → connections (L1) → package (L2) → version (L3) → version files (L3′), then the package's table lock
(L4) and the owned-name lock (L5). On `main` that order is written in comments (`environment.ts`, at
`packageMutexes`) and in `service/materialization/run/README.md` ("Lock order"); only `TableClaims.withTableLock`
checks it, refusing under test (and logging otherwise) when an owned-name lock is held.

### 2.1 Ranks

Rank follows depth in the tree (K-D1). Peers of one rank are taken in identity order.

| Rank | Lock               | Today                                                                                                                                                                              | Lives on                                                                                                                                               |
| ---- | ------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------ |
| 5    | `server`           | none (unlocked map)                                                                                                                                                                | Server root; registry inserts and removals only                                                                                                        |
| 10   | `environment`      | L0 (per-name map in `EnvironmentStore`, dropped when unused; load and reload since #2598, 0.26.0; create, PATCH and delete too, keyed by the folded name, since F8, #2632, 0.26.1) | Environment                                                                                                                                            |
| 20   | `connections`      | L1                                                                                                                                                                                 | ConnectionSet                                                                                                                                          |
| 30   | `package`          | L2 (map on `Environment`, keyed by the folded name since F12, #2632, 0.26.1)                                                                                                       | PackageNode; directory, unversioned copy, version slot registry, `latest`                                                                              |
| 40   | `versionSlot`      | L3 (map on `VersionService`, folded package and the version's spelling key)                                                                                                        | VersionSlot                                                                                                                                            |
| 45   | `versionSlotFiles` | L3′ (map on `VersionService`, folded package and version folder)                                                                                                                   | VersionSlot; kept until P2c moves the restore and `PUT …/manifest`'s load, compile and fetch out of `versionSlot`, then folded into `versionSlot` (B2) |
| 50   | `tableSet`         | L4 (process `KeyedLock`, `envId\|package`)                                                                                                                                         | the package's TableSet; also the one writer of run metadata                                                                                            |
| 60   | `tableName`        | L5 (process `KeyedLock` by `leafKey`; a caller drop try-takes it and refuses 409 since F15, #2620, 0.26.0)                                                                         | the root `nameClaims` entry; allowlisted waiting lock until B5's second step                                                                           |
| 68   | `adminSchema`      | on `main` since 0.26.0 (C3, #2620)                                                                                                                                                 | Postgres advisory lock per schema: `deleteSchema` exclusive, every table write shared; try-or-refuse 503 `LOAD_BUSY`                                   |
| 70   | `adminTable`       | catalog-admin advisory lock                                                                                                                                                        | Postgres; cross-process, try-or-refuse 503 `LOAD_BUSY`, keeps `maxWaitMs`                                                                              |
| 85   | `themeStore`       | L8                                                                                                                                                                                 | ThemeStore; takes `storeConn`                                                                                                                          |
| 93   | `duckdbInstance`   | L9                                                                                                                                                                                 | the root `duckdbFiles` entry; reentrant by context                                                                                                     |
| 95   | `storeConn`        | L6                                                                                                                                                                                 | Store; leaf                                                                                                                                            |
| 96   | `statementGate`    | L7                                                                                                                                                                                 | ConnectionHandle; leaf, reentrant by context                                                                                                           |

Unranked: the claims X1–X4 and the root set-aside lock (try-or-refuse, never in the held set); the admission slots;
the Binding's `commitChain` and the Plan's `refreshChain` (short inner chains that take no lock; B3 defers ranking
them). The observed lock graph (LOCKS §2.6, a working document) is a subset of this order.

### 2.2 One acquisition point, and its strength (B1)

```ts
// service/locks/: the only module that imports async-mutex or builds a promise-chain lock
locks.with(free: Free, scopes: Scope[], fn: (held: Held<...>) => Promise<T>): Promise<T>;
locks.within(held: Held<...>, deeper: Scope[], fn: (held: Held<...>) => Promise<T>): Promise<T>;
locks.detach(fn: (free: Free) => Promise<void>): void;
```

- A scope names an aggregate object. `locks.with` sorts by rank then identity, takes each object's lock field, and
  re-checks each dead mark (and its ancestors'). Every composite declares its outer scopes up front.
- **`locks.within`** takes scopes strictly deeper than every held rank, for the length of its callback only, and
  hands back the extended token. It is the minimal form of the `held.extend` B3 deferred, needed because composites
  5 and 6 hold `versionSlot` across DROPs while taking `tableSet` twice, briefly (N6). Composite 6 also decides its
  `tableSet` work late: it reads keep set and claims, then locks and re-checks what it read.
- A function that needs a lock held takes its token (`VersionSlotHeld`, `TableSetHeld`, …); a function that acquires takes
  `Free`. That replaces the `_xxxLocked` convention and lock-dependency parameters.
- `locks.detach` hands a fresh `Free` to background work: `runInBackground`, `trackBackgroundWork` and every `void`
  spawn go through it. Only adapters (routes, MCP, the scheduler tick, boot, timers) call `locks.root()`.
- **Lint:** only `service/locks/` touches mutexes; no module-level domain map outside a registry field (allowlist,
  shrink-only); no outer `Free` or `Held` captured inside a callback or stored in a field; no held token escapes.
- **Test-only assertion:** under `NODE_ENV=test`, an `AsyncLocalStorage` held set fails any acquire whose rank is not
  above every rank the context holds (a same-or-lower-rank nest, or a reentry); `locks.within`'s in-order nest
  passes. **Nothing runs in production:** no setting, metric, mode, reentry grace or `LockReentryError`.
- **Strength:** lint-strength. TypeScript has no affine types, so a captured outer `Free` type-checks; the capture
  rule catches the direct case and the test assertion catches nesting through any helper across the suite.

### 2.3 Rules

Status: the target rules. On `main`: rule 3's two named exceptions are still there (P2c moves them); rule 4's
"never under `tableSet`" holds since F5 (#2620, 0.26.0), though today's version reclaim drops with no lock at all
rather than under `versionSlot`; rule 8 is what `deletePackage` and `reclaimVersion` already do. Rules 1, 2, 5 and 6 need
P2a.

1. Every lock is a field on its aggregate, which is never replaced; its rank is the aggregate's depth.
2. A dead aggregate answers `Gone`; a delete marks dead while holding the lock and removes the entry afterwards.
3. Long work (compiles, builds, network fetches) runs outside `package` and `versionSlot`: fetch or compile outside,
   re-check inside, install only if still current. Two paths break this today and are moved in P2c: a lazy load's
   restore under the files lock (inside the cache's single-flight, a different async context), and `PUT …/manifest`,
   which holds L3 while it awaits a version load (that takes L3′), compiles and fetches (LOCKS §2.6). The
   single-flight load gets its `Free` from `locks.detach`, which also starts a fresh test-only held set; the PUT
   caller holds `VersionSlotHeld` and cannot hand it its own `Free` (capture lint).
4. Warehouse DROPs owed at publish or by a version reclaim stay under `versionSlot` (a dying package's own tables, composite
   6P, under `package`) (they must precede the new row
   clearing the records, `reclaimOwedNow` and `reclaimOwnedRuns` in `reclaimer.ts`), and are never under `tableSet`: drop claims are recorded and
   cleared under `tableSet` briefly, and run starts are refused for a location being dropped.
5. An effect on another aggregate is either inside a named composite (§3.1) or an after-release event (§3.2),
   labelled as a behaviour change wherever it moves work out of a lock.
6. Background work starts from `locks.detach` and holds no lock it did not take.
7. No identity change moves a hashed name.
8. **Runs settle before locks.** Every delete and every reclaim entry point (composites 1, 2 and 6, E3 included)
   aborts and settles the target's runs or builds with no lock held (`abortPackageRuns`, `versionBuildsSettled`, as
   `deletePackage` and `reclaimVersion` do today), then takes its locks and, for a delete, aborts again without
   waiting. A run still active then fails a fail-closed reclaim rather than being skipped.

---

## 3. Composites and events

Status: the composites and events are the target protocol (P2a, P4, P5; closing the lists is open, N1). Parts are
on `main` in today's locks: composite 2's "take every version's lock before removing anything" (F13, #2632, 0.26.1);
composite 6's two-phase drop claims, keyed by `leafKey`, at both reclaim entry points (F5, #2620, 0.26.0); composite 7
for `setLatest` and the versioned PATCH (F9(i), #2632, 0.26.1). Composites 1 and 6P, composite 2's fail-closed mode
and F9(ii)'s abort are planned for 0.27.0 (F7, A7, C2); composite 9 is P3's; the events are P5's.

### 3.1 Named composites (the closed list, N1)

| #   | Composite                                                               | Scopes, in order                                                                                                                                                                                                                                                                                                            | Notes                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| --- | ----------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 1   | Environment delete                                                      | (a) environment: mark `deleting` (lookups 404), release. (b) no lock: settle every package's runs. (c) composite 2 per package, fail-closed, with its step (e) skipped. (d) environment: delete rows and directory, mark dead, release; then `server`: remove the entry                                                     | `environment` is **not** held across (b) and (c) (rule 8; the `deleting` mark keeps writes and creates out meanwhile). Entry points take the objects and their tokens, never `getEnvironment(name)`. Fails closed: a failed step returns the environment to `live` with whatever is not yet reclaimed, and fails the request so a retry finishes it (F7, C2).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| 2   | Package delete                                                          | (a) package: mark `deleting`, drop the configured-publish retry, release. (b) no lock: abort and settle runs (`environment.ts:9494`). (c) package → version slot × all: abort again unwaited; mark every version slot `deleting`. (d) reclaim, by mode (notes). (e) environment: remove the entry, once the package is dead | **Fail-closed mode** (inside composite 1, C2; an unversioned package, A7), all inside (c)'s locks: composite 6 per version slot and composite 6P, then remove rows, folder and copies, mark version slots and package dead. A still-active run or failed drop fails the request with the package intact and back to `live`. **Best-effort mode** (a direct versioned package DELETE, today's behaviour, unless N7): remove rows, folder and copies under (c)'s locks, release, then a detached pass runs composite 6 on each `deleting` version slot and composite 6P, logging failures, and only then marks the version slots and package dead. The PackageNode stays registered and `deleting` until that pass ends, so its drop claims stay visible and a republish of the package waits for the pass (a behaviour change, N8: today only a same-id version publish waits, on L3). Host-owned tables are untouched in both modes. Holding every version slot stops work on a version slot alone (re-check, contract capture) racing the removal. |
| 3   | Environment PATCH                                                       | environment → connections → package × affected                                                                                                                                                                                                                                                                              | Rebuilds connections and the package list. A legal `connections` → `package` nest: "never L1 → L2" is a property of E1, not of every path.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| 4   | First publish                                                           | package → version slot                                                                                                                                                                                                                                                                                                      | Moves the unversioned tree aside, sets `latest`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| 5   | Owed-drop publish                                                       | version slot → within(tableSet) record drop claims → DROP under `versionSlot` → within(tableSet) clear                                                                                                                                                                                                                      | `reclaimOwedBy`, for owed records a failed or crash-cut reclaim left, or a deleted version's reclaim still settling when its id is published again (as today).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| 6   | Version reclaim                                                         | no lock: settle the version slot's builds (rule 8) → version slot → within(tableSet): read keep set and claims, record drop claims → DROP under `versionSlot` → within(tableSet): clear (in a `finally`)                                                                                                                    | Proceeds only if, under `versionSlot`, the version slot is `deleting` or its row is gone or archived (`reclaimVersion`, `reclaimer.ts:2818`). Reclaims what the version alone owns under `scope: version`; `scope: package` tables are composite 6P's (`:2750-2753`). Claims key by `leafKey` until P9 (B5). A host run naming a location being dropped gets 409 `MATERIALIZATION_CONFLICT` (F5). No `tableSet` across DROPs.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| 6P  | Package reclaim _(new, for C2 and A7)_                                  | package (held by composite 2, or taken by its detached pass) → within(tableSet): read claims, record drop claims → DROP under `package` → within(tableSet): clear                                                                                                                                                           | Runs only for a `deleting` package. Drops the `scope: package` tables of its `auto` runs and the unversioned version slot's tables, which no version reclaim touches today; the package is dying, so holding `package` across these DROPs blocks nothing live.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| 7   | Move latest: `setLatest`, the versioned PATCH, the on-publish promotion | package (the on-publish promotion: its new version slot)                                                                                                                                                                                                                                                                    | `package` alone, as built in #2632 (F9(i)): `latest` is a package attribute. The on-publish promotion is the exception: it moves `latest` under the new version's `versionSlot`, from the publish's commit, through the store's conditional move (only while there is no `latest`); the publish answers after it. No version slot lock is needed against an archive or delete of the target, which take `versionSlot` alone (P0's lock trace): the store does that exclusion, since `setLatestVersion` moves only to an existing, unarchived version and an archive refuses the `latest`, each in its own transaction. Any move aborts the old latest's active `scope: package` auto run (F9(ii)), a signal sent under `package` (rule 8: the run settles without it).                                                                                                                                                                                                                                                                              |
| 8   | Run start                                                               | package (unversioned) or version slot → tableSet → X1 claim                                                                                                                                                                                                                                                                 | Re-checks `latest` under the version slot token.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| 9   | Owner transition and host bind                                          | version slot → tableSet                                                                                                                                                                                                                                                                                                     | The owner or binding row write is in the same store transaction as the in-memory change, and a failed write fails the request (a behaviour change on the bind path, which retries today: P3-B). Precondition: no active `auto` run (read under `tableSet`).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |

**Not composites.** A plain publish takes `package` briefly to insert the version slot (the create pattern), then works
under the new `versionSlot`. Contract capture, `reloadVersionInputs` and the re-check take L2 then L3 today; they move to
`versionSlot` alone only once composite 2 holds every version slot (F13). The swept reclaim keeps `package` until P4's single run
shape, because its versioned-or-not choice reads `isVersioned`, which a first publish flips.

### 3.2 After-release events

Each carries typed identities (never a name, so a deleted environment is not resurrected) and starts from
`locks.detach`. An event whose aggregate is dead is dropped. (The `VersionSlotEvent`s of §1.5 are in-aggregate moves, not
these.)

| #   | Event                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  | Replaces                                                          | Kind                                                                                 |
| --- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------- | ------------------------------------------------------------------------------------ |
| E1  | `connectionsChanged(env, g)`: each PackageNode compiles its refreshed plan outside `package` against (content, generation) and installs it under `package` only if the generation is still current, using the union of connections changed since the plan's generation                                                                                                                                                                                                                                                                                                                                                                                                                 | the unlocked plan refresh and the stale L1 → L2 comment           | behaviour change: the install takes `package`; the union is F6's fix made structural |
| E3  | `versionSlotArchived(versionSlot)`: settle (rule 8), then composite 6 on that live archived version slot. `versionSlotDeleted(package, key)`: (1) no lock: settle the version's builds; (2) `package`, briefly: if a live version slot holds the key (the id was published again, and its publish ran composite 5), stop; else insert a `deleting` tombstone VersionSlot for the key and take its lock; (3) composite 6 under the tombstone; (4) mark it dead and remove it under `package`. A republish meets the tombstone only during (3), the locked phase, and waits, as it waits on L3 during today's reclaim; during the settle it proceeds and composite 5 covers it, as today | the archive and delete hooks' background reclaim that re-takes L3 | neutral (the best-effort whole-package case is composite 2's labelled change)        |
| E6  | `latestMoved(pkg)` → the scheduler re-arms                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             | the scheduler reading `latest` unlocked                           | behaviour change (re-arm timing)                                                     |

A run's commit keeps binding its own version slot, and rebinding the package's other loaded version slots, inside the commit: moving
that out would break MANIFEST_FILE_READY read-your-writes and open a window where a `scope: package` table is
swapped while another version slot's binding carries the old schema. The run abort stays inside composite 2.

---

## 4. Modules and seams

Status: planned, not built. None of the files or directories in §4.1 exist on `main` except those that exist today
(`environment.ts`, `environment_store.ts`, `environment_ports.ts`, `package/`, `versions/`, `materialization/`).
`registry_keys.ts` and `package_node.ts` are P1's (unmerged); `src/module_graph.spec.ts` is P0's (unmerged); the
layer moves are P1L, the seams P7.

### 4.1 Module map

```
service/
  locks/                     Lock type, locks.with/detach/root, Free/Held, the test-only held set (R17)
  core/                      leaf utilities (R13)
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
    plan_refresh_queue.ts    the E1 queue: running count, retry, backoff, close
    package_workspace.ts     install, stage, swap, rollback, model-file and publisher.json writes, one assertWritable
    status_projection.ts     the per-environment /status slice and …/packages/{pkg}/status; holds no state
  environment_ports.ts       adapter-facing roles (EnvironmentView)
  package/                   the Copy (`Package` class) and its extracted siblings
  versions/                  version rows, files, version_owner.ts; no materialization rules
  materialization/
    run/table_set.ts         TableSet: claims, drop claims, run registry, run metadata writer
    run/run_history.ts       readRunHistory (I/O), moved from versions/
    domain/serving_line.ts   newestServingEntries, newestIncrementalEntries, tableIdentity, scope rules (pure)
```

**Direction inside `environment/` (R16):** `version_slot.ts` imports nothing in the directory; the coordinators import
`version_slot.ts` and port types, never each other; only `environment.ts` and `package_node.ts` compose them. Coordinators
hold no state of their own: they act on aggregate fields with held tokens.

### 4.2 Seams

- **Inputs (`InputsCoordinator`).** Owns contracts, binding records, re-checks (`recheckVersion`), the refused-recheck
  timer and degraded status, through `versionSlot.inputs`, `versionSlot.copies` and `versionSlot.problems`. A Copy gets one `InputsPort`
  at construction, replacing the pushed setters (`setInputVerdictsListener`, `setInputRecheck`). With HO-K10,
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
  E1 and never takes `package` itself; composite 3 is the one path that nests `connections` → `package`.
- **Plan refresh (`PlanRefreshQueue`).** Gets a `refresh(pkg)` port and a "dead?" predicate.
- **Installer (`PackageWorkspace`).** Owns the package-directory work under `package` and one `assertWritable`
  called at today's four points with today's refusal (not pushed into file primitives, which a version publish
  uses); merges the two `STAGING_DIR_NAME` constants.
- **Status (`StatusProjection`).** Reads `PackageLifecycle`, version slot phases and problems, and the binding status (only
  after 5c gives it one writer). Today's six problem registries become two readers.
- **Ports.** `VersionHost<P>` (31 methods, 22 optional) splits into required ports `VersionLoading`,
  `VersionBinding`, `VersionInputs`, `VersionEvents`, plus `VersionLocks` until P2b's tokens replace it; tests pass a
  `none` instance. `PackageLookup.getEnvironment` returns an `EnvironmentView` of roles (`packages`, `writes`,
  `connections`, `versions`, `info`) covering the 37 methods adapters call. A `ServedPackage` view for the 15
  adapter imports of `Package` comes later (RS-D10).

| Seam                                                                          | Owner                                                         |
| ----------------------------------------------------------------------------- | ------------------------------------------------------------- |
| Query-time decision, binding store, relation map                              | PR A (#2540)                                                  |
| How a build run resolves its upstreams                                        | A2                                                            |
| Generation = build for stored tables                                          | K-E                                                           |
| Where a serving version slot's entries come from, and which call applies them | this design, P6 (5a, 5b)                                      |
| The atomic prepare/commit of one version slot's two tiers                     | this design, 5c, a facade method whose body PR A's store owns |
| `newestServingEntries`                                                        | this design, P7 (moved to `domain/serving_line.ts`)           |

### 4.3 Layering

- (Counted and revised in Appendix C, for P1L's review: 55 core-eligible files imported from subdirectories, of which
  27 are proposed for core; a model layer; `package_load/` above the subdomains.) `service/core/` takes the ~23
  core-eligible flat files imported from subdirectories, plus those the cheap back
  edges free (`sessions/timeouts` and retrieval defaults into `settings/registry`; `LoadFinding` into
  `core/findings.ts`; `identity.ts` off `versions/version_service`; `http_retry.ts` to root; `duckdb_fatal.ts` to
  `storage/duckdb/`; `health.ts` injected; `unreturned_plan_findings` into `materialization/domain`).
- `versions/materialization_scope.ts` splits: pure rules to `materialization/domain/serving_line.ts` (taking a
  structural `RunRecord`), I/O to `materialization/run/run_history.ts`, `runStoreBindingResolverFor` exported from
  `materialization/index.ts`.
- **Rules** _(internal)_: R13 `service/core` imports only core, `materialization/domain`, `settings` and root
  leaves, and reaches `storage` only through an interface (Q7); R14 adapters never import `service/environment/*`
  (start with the 8-file allowlist); R15 `service/materialization/**` never imports `service/versions/**` (specs exempt); R16 as §4.1; R17 only `service/locks/` imports a mutex.
- **`src/module_graph.spec.ts`** declares the layer order (adapters; `retrieval`; `service/environment` and the
  Server root; flat orchestrators; `service/package`; subdomains; `package_load`; `service/core` with
  `materialization/domain`; `storage`; `settings`; root leaves), requires every upward file edge to be in an exact,
  stale-failing, shrink-only `UPWARD_EDGES`, counts type-only edges (RS-D8), and pins the directory SCC size (52)
  and `IMPORT_DIRECTION_ALLOWLIST` (46) as decreasing.
- **The 46 allowlist entries stay with materialization-v2 steps 2m/2n/2o** (RS-D13). A phase here removes one only
  if 2n's owner agrees.

---

## 5. Phase plan

Status: the point fixes of §5.1 are on `main` except F7 and F9(ii); the structural phases of §5.2 are not, and P0 and
P1 exist only on unmerged branches.

No structural phase starts until the 0.26.0 batch (#2598, #2600) has merged. Each phase ships alone with a proof
(a fail-on-revert spec that pauses one side at the racing step through a test seam, or goldens unchanged). **N** =
behaviour-neutral, patch-eligible; **B** = behaviour or contract change, minor.

### 5.1 Point fixes (on today's locks)

| ID  | Bug and risk                                                                                                                                                                          | Fix                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     | Placement as planned, and status on `main`                                                                                                                                                                              |
| --- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| F1  | DuckDB file timer deletes a recreated connection's database; **data loss**                                                                                                            | #2611, **decided** (the maintainer re-approved this mechanism, replacing the approved rename-aside, which alone let a recreate join the open instance): at delete, under L1, the delete retires the instance holding the file (its in-flight calls finish; no later connection joins it); a recreate of the same path waits for that instance to close (`LOCKED_REOPEN_WAIT_MS`), then opens empty; `<name>.duckdb` and `.wal` move to `<env>/.retired/<name>.duckdb-<uuid>/`, removed at the drain's release or by the startup sweep. Where the move fails on an open file (Windows), the reopen moves it first or answers a retryable 503 `duckdb_instance_replacing` | 0.26.0 (C1). **On main since 0.26.0** (#2611; follow-ups in #2632)                                                                                                                                                      |
| F2  | A reload undoes a PATCH of `manifestLocation`; **wrong answer**                                                                                                                       | `installPackage` reads "keep the current `manifestLocation`" under L2, and answers 404 under the same L2 when the package is gone                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       | 0.26.0 if ready, else 0.26.1 (C1). **On main since 0.26.0** (#2612; a follow-up in #2632)                                                                                                                               |
| F3  | `forgetUniquenessPasses` erases a superseded mark; **wrong answer, narrow**                                                                                                           | run it under L4, re-reading each run; check `RunLifecycle`'s settle writer                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              | 0.26.1. **On main since 0.26.1** (#2632)                                                                                                                                                                                |
| F5  | Version reclaim and owed reclaim decide on an unlocked snapshot of other runs' claims (both call `reclaimOwnedRuns`); **data loss, low likelihood**                                   | composite 6's two-phase drop claims, keyed by `leafKey`, at both entry points; L4 not held across DROPs; a host run naming a pending drop gets a transient 409 (contract note)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          | 0.26.1. **On main since 0.26.0** (#2620; both entry points share `reclaimOwnedRuns`, which decides through `TableClaims.withDropClaims`)                                                                                |
| F6  | Two quick connection edits leave a plan stale; **wrong answer**                                                                                                                       | accumulate changed connections since the plan's generation at both sites: the settle check (`environment.ts:2170`) and `pumpPlanRefreshes` (`:1516`)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    | 0.26.1. **On main since 0.26.1** (#2632)                                                                                                                                                                                |
| F4  | `deleteTable` skips the destination refusal; `deleteSchema … CASCADE` can drop a late table                                                                                           | `deleteTable` (`catalog_admin.ts:1115`) reuses `refuseDestinationSchema` (same code, as `deleteSchema` at `:768`); `deleteSchema` takes `adminSchema` exclusive and every table write takes it shared (rank 68); held → 503 `LOAD_BUSY`                                                                                                                                                                                                                                                                                                                                                                                                                                 | 0.26.x, guide line (C3). **On main since 0.26.0** (#2620)                                                                                                                                                               |
| F7  | Environment delete leaks warehouse tables and leaves runs running                                                                                                                     | composite 1 with composite 2 per package in fail-closed mode (A7 for unversioned); runs settle before locks (rule 8)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    | **0.27.0** (C2). Not on main: planned on P2a's delete protocol                                                                                                                                                          |
| F8  | Environment PATCH or create races a delete; case-variant creates both pass                                                                                                            | a mutex field per `Environment` (PATCH, reload, delete; a delete marks closed) and a registry mutex field on `EnvironmentStore` with a `pending` set of folded names (the future `server`); replaces #2598's per-name map, including `getEnvironment`'s cold-load path                                                                                                                                                                                                                                                                                                                                                                                                  | 0.26.x, after #2598. **On main since 0.26.1** (#2632), on today's per-name map keyed by the folded name, not as mutex fields (those are P2a's)                                                                          |
| F9  | `latest` TOCTOU; `setLatest` unlocked; a move during the old latest's package build                                                                                                   | (i) `setLatest` and the versioned PATCH take L2 alone (composite 7), as built in #2632; the on-publish promotion stays under the new version's L3, through the store's conditional move (P0's lock trace: a later publish takes no L2); run start re-checks `VERSION_NOT_LATEST`. (ii) any move aborts the old latest's active `scope: package` auto run                                                                                                                                                                                                                                                                                                                | (i) 0.26.1 (#2632); (ii) **0.27.0** (C2). (i) **On main since 0.26.1**; (ii) not on main                                                                                                                                |
| F10 | Concurrent connection edits lose an update; duplicate check outside L1                                                                                                                | read and check under L1                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 | 0.26.x. **On main since 0.26.1** (#2632)                                                                                                                                                                                |
| F12 | Package lock keys not case-folded; data loss on macOS/Windows dev                                                                                                                     | fold the package part of the L2, L3, L3′ keys (interim; P2a deletes the maps)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           | 0.26.x. **On main since 0.26.1** (#2632)                                                                                                                                                                                |
| F13 | A package delete removes versions without their locks; the re-check holds L2 needlessly                                                                                               | `deletePackage` takes every version's L3 under L2 (composite 2, interim); then the re-check and contract capture take L3 only                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           | 0.26.x. **On main since 0.26.1** (#2632)                                                                                                                                                                                |
| F14 | An unversioned run's copy is retired under it                                                                                                                                         | defer the retired copy's release while a run builds through it                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          | 0.26.x. **On main since 0.26.1** (#2632)                                                                                                                                                                                |
| F15 | L5 keyed by leaf; a caller drop waits on it holding L2 + L4                                                                                                                           | keep `leafKey`; the drop try-takes L5 and refuses 409 during a same-leaf build (contract note)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          | 0.26.x (B5 step 1). **On main since 0.26.0** (#2620)                                                                                                                                                                    |
| F16 | Housekeeping: `StaleRecheckError` 500s a joiner; manifest fetch not aborted; scheduler overlap; two untracked reclaim spawns; `unwatch` not joining `setupChain`; stale lock comments | one commit each                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         | 0.26.x. **Partly on main since 0.26.1** (#2632: the re-check joiner, `unwatch`, the two reclaim spawns, the lock comments); a manifest read past its deadline aborts since #2603; the scheduler overlap is not verified |
| R1  | No abort check before the swap                                                                                                                                                        | `throwIfAborted` before `swapIntoPlace` (`database_build_strategy.ts:251`); #2632 added only this one. A check before an incremental delta's commit is not built                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        | 0.26.x (D1). **On main since 0.26.1** (#2632)                                                                                                                                                                           |
| R2  | Abort does not cancel the warehouse job everywhere                                                                                                                                    | add BigQuery job cancel and Snowflake `SYSTEM$CANCEL_QUERY` where missing                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               | 0.26.x (D1). **On main since 0.26.1** (#2632, a spec per driver: BigQuery and Snowflake already cancelled; no code change)                                                                                              |
| R3  | The single-active 409 names the run only in prose                                                                                                                                     | `details.activeMaterializationId`, `details.activeVersion` (v0); `activeRunId` (v1)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     | 0.26.x (D1, D2). **On main since 0.26.1** (#2632)                                                                                                                                                                       |

"On main since 0.26.1" means merged after `v0.26.0` for the 0.26.1 release.

Verify before fixing (not verified on `main`): a version reclaim of a `name=` table without L5; a host-owned mark against a load in flight
(H2 fixes it structurally); the L7 → L9 edge. Fixes touching `run/` (F3, F5, F14, F15, R1, R2) land during 0.27.0
development and accept conflicts with K-E.

### 5.2 Structural phases

Status: none of these phases is on `main`. P0 and P1 are written, on the unmerged local branches
`refactor/026x-p0-characterize` and `refactor/027-p1` (P1 is stacked on P0); the rest are planned for 0.27.0 or
later (§5.3).

| Phase                                       | Content                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  | Kind                                                                                                  | Depends on                            |
| ------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------- | ------------------------------------- |
| **P0 Characterize**                         | G1 (`/status` golden over ~20 DuckDB-only scenarios, incl. the cause, beside, put and package-delete-republish cases) and G2 (facade call trace, ordered per version slot, with a test timer seam), after #2555; the owner matrix (`version_owner_matrix.spec.ts`); the hashed-name golden; specs for environment recreate and the lock-map leaks; `module_graph.spec.ts` with today's counts                                                                                                                                                                                                                                            | N                                                                                                     | 0.26.0 batch, #2555                   |
| **P1 Registries and the package attribute** | Narrowed 2026-12-16 (Q5): the registry keys (`EnvironmentKey`, `PackageKey`, one codec each, spelled in 0.27.0: Q1, Q2); the environment registry keyed through its codec; each environment's package registry of `PackageNode`s with `life` and an unset `scope` attribute (Q3), which A6 and K-D5 are written on. No file moves. The rest of the old P1 goes elsewhere: the `VersionSlotKey` codec and the version slot registry to P2a; `life` on the Server root, Environment and VersionSlot to P2a's create/delete protocol; the `VersionService` replacement to P2a, as Appendix D's `rebindRow` (Q4, Q6); the layer moves to P1L | N                                                                                                     | P0                                    |
| **P1L Layers**                              | the core, back-edge and R13 moves, `UPWARD_EDGES` and the layer order in `module_graph.spec.ts`, as Appendix C proposes once it is reviewed. Touches only flat `service/` files, `service/core` and the back edges, so it can land during 0.27.0 development                                                                                                                                                                                                                                                                                                                                                                             | N                                                                                                     | P1; Appendix C's review               |
| **P1b The `run/` moves**                    | `materialization_scope.ts` split into `domain/serving_line.ts` and `run/run_history.ts`, and R15; after delta-planner D2 (which reads `newestServingEntries`) has merged                                                                                                                                                                                                                                                                                                                                                                                                                                                                 | N                                                                                                     | P1; 0.27.0                            |
| **P2a Locks as fields**                     | every lock a field (§2.1); L0/L2/L3/L3′ maps deleted, L3′ kept as `versionSlotFiles` (rank 45); dead marks and the create/delete protocol, with today's waits (a create waits on a dying entry; runs settle before locks); `locks.with`, `locks.within`, `locks.detach` at every spawn; mutex-import and module-map lints; the test-only held set; Appendix D's `rebindRow` (Q6)                                                                                                                                                                                                                                                         | N; **B** for `rebindRow` (Appendix D)                                                                 | P1                                    |
| **P2c The files fold (B2)**                 | move a lazy load's restore and `PUT …/manifest`'s load, compile and fetch out of `versionSlot` (fetch outside, re-check inside), then fold `versionSlotFiles` into `versionSlot`. Proof: `PUT …/manifest` on a cold version, and a lazy load beside a bind, neither deadlocks                                                                                                                                                                                                                                                                                                                                                            | **B**: a bind or load that held the version lock across its fetch can now be superseded and recompile | P2a                                   |
| **P2b Tokens**                              | `Free`/`Held` through every acquiring signature (`getEnvironment` included), module by module; the capture lint; `VersionLocks` port retired                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             | N, wide                                                                                               | P2a                                   |
| **P3 The VersionSlot's state**              | the per-version maps become VersionSlot fields with `apply`/`LEGAL_FROM` and the named cleanup events; copy facts become transitional Copy fields; `VersionPhase` takes the cause from `VersionCache`; H1 (one reader, `ownerPolicy`) and H2 (`versions.owner` migration, `transitionOwner`, composite 9, install re-check)                                                                                                                                                                                                                                                                                                              | N except H1's disagreement case (P3-B)                                                                | P2a                                   |
| **P3-B**                                    | (i) every delete forgets everything (a whole-package delete also drops `refusedRecheckCarried`, and transient retries go at once); (ii) H1's reader where row and memory disagree: a version slot marked host-owned in memory only stops binding the run store and its auto runs are refused, which a user can see; (iii) composite 9's transactional owner or binding row write (RS-D6): a failed write fails the request where the bind path retries today                                                                                                                                                                             | (i) fix; (ii), (iii) B (N5)                                                                           | P3                                    |
| **P4 TableSet and Run**                     | the TableSet object; `TableClaims`, `RunLifecycle`/`buildsInFlight` run maps and run metadata move onto it; one run-lock shape (composite 8); NameClaims as a root registry, **still keyed by `leafKey`**; composite 6 final, its claims on `leafKey`                                                                                                                                                                                                                                                                                                                                                                                    | N                                                                                                     | P2a; 0.27.0                           |
| **P5 Events**                               | E3 (N); E1 and E6 (B)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    | N, B                                                                                                  | P3, P4                                |
| **P6 Binding**                              | 5a: `BindingSources` + `rebind`, each site's guard set an explicit `BindPolicy` row (N). 5b + 5c, one fix PR: uniform guards, then atomic prepare/commit with one writer of bound/live (B; PR A has merged; check in that PR whether PR A's relation map already removes the bind-time recompile). Then K-D3's move of the binding to the VersionSlot (B)                                                                                                                                                                                                                                                                                | N, then B                                                                                             | P3; K-E for the move                  |
| **P7 Seams**                                | `InputsCoordinator`, `ConnectionSet`, `PlanRefreshQueue`, `PackageWorkspace` (held by a per-route refusal golden, else relabelled), `StatusProjection` (after #2555), the ports and `EnvironmentView` with R14 driven to zero, the `package.ts` split (after #2550, #2548, #2542, PR A)                                                                                                                                                                                                                                                                                                                                                  | N                                                                                                     | P2a, P3                               |
| **P8 ConnectionHandle and side tables**     | each `module_state.txt` table moves onto a ConnectionHandle or `duckdbFiles` entry or is deleted; the allowlist shrinks to content memos; the retired-generation drain tied to in-flight work (B)                                                                                                                                                                                                                                                                                                                                                                                                                                        | N; B for the drain                                                                                    | P1; the 0.27.0 broker PR              |
| **P9 After K-E and D2**                     | stored generations take the extract claim; the ledger goes dormant; `tableSet` becomes a performance lock; B5 step 2: every claim (write, drop, `name=`) moves from `leafKey` to the exact `TableLocation`, and the `name=` lock becomes a try-or-refuse claim (409); the fence if built                                                                                                                                                                                                                                                                                                                                                 | B                                                                                                     | K-E, delta-planner D2, addressing D15 |

**Host-ownership contract track** (after P3, v1 only): **H3** additive v1 wire (publish `owner`,
`defaultVersionOwner`, the `owner` field on `PATCH …/versions/{v}` under `If-Match`, `owner` on `/status` and v1
`Version`, the implicit-adopt metric, persisted binding records per HO-K10, dual-write `host_owned` for one minor per
HO-K9); no v0 route or header; **H4** breaking on v1 (no implicit adopt), the proposed amendment to v1's "a version a
host has bound stays host-owned" (§1.4.3), **pending the maintainer's sign-off**, and gated on the host declaring
owners and the metric at zero for one release; **H5** the retire handshake, conditional
(HO-K6), after drop guard (a) and H2; **H6** marker M1, after delta-planner PR 3 and #2557.

**Critical path:** point fixes → P0 → P1 → P2a → (P3 ∥ P4) → P6 5b/5c. The 0.27.0 broker (#2595) merges before P2a.
P2b and P2c run beside P3 and P4. P6's version slot move waits on K-E.

**P0 as written, pending** (on the unmerged branch `refactor/026x-p0-characterize`, not on `main`; specs and
goldens only, no production change). The spec and golden files named below exist only on that branch. All
black-box through the controllers and the store, over DuckDB packages, except where a private lock map is read to
show its keys:

- **Lock order and holds** (`domain_lock_trace_characterize.spec.ts`, golden `packages/server/src/testdata/domain_lock_trace.golden.json`):
  a test recorder over L0–L5 gives, for 25 operations (environment create, reload, PATCH, delete; unversioned add,
  reload, PATCH, read, delete; first and later publish, set latest, archive, unarchive, manifest put and clear, put
  on a cold version, re-check, published reload, version delete, versioned package delete, first publish over an
  unversioned package), each grant with the locks held under it. Pinned facts: environment reload L0 → L1, L0 → L2;
  create, PATCH and delete take L0, keyed by the folded name, and a create or PATCH L1 under it (F8, 0.26.1);
  `setLatest` takes L2 alone, which composite 7 now specifies (F9(i), 0.26.1); a versioned package delete takes
  each remaining version's L3 under L2 (F13, 0.26.1); a later publish takes no L2; a cold `PUT …/manifest` holds L3 across a load that takes L3′
  (P2c); L1 is never taken under L2. Runs (L4, L5) stay with `run_characterization.spec.ts`.
- **Registries and keys** (`domain_registries_characterize.spec.ts`): environments by exact name (a case variant is
  not found; refused sequentially and, since F8, concurrently); one Environment object across
  PATCH and reload; delete-and-create leaves two objects over one directory with the old one unmarked (P1); a
  recreated environment inherits no package or version; `bindVersions` replaces the VersionService on another row id
  (P1); L2, L3 and L3′ fold the package (F12, 0.26.1), L3 folds the version by `versionSpellingKey`; L4 is
  `envId|package` as spelled; L5 folds the leaf only (B5); the spelling-key codec.
- **Lock-map leaks** (same spec): L2 keeps a mutex per name ever locked, past the delete; L3 and L3′ keep a deleted
  version's; L0 and the KeyedLocks (L4, L5) drop theirs (P2a).
- **Lifecycle, G1** (`domain_lifecycle_status_characterize.spec.ts`, golden
  `packages/server/src/testdata/domain_lifecycle_status.golden.json`): `/status` (includeLoading) and the version listing after 28 steps:
  boot, stale and fixed reload, add, failed add, unload, reload-on-read, delete; publish, promote, same-content
  republish, set latest, archive, archive-latest refusal, unarchive, read-load, manifest put and clear, re-check
  beside, eviction (the cause), delete-latest refusal, version delete, package delete and republish, environment
  create, delete, recreate, restart.
- **Owner matrix and binding facts** (`versions/version_owner_matrix.spec.ts`): four homes (bound manifest, the copy's
  mark, the environment's key set, the row) for a plain publish, a publish with a manifest (implicit adopt), put then
  clear (stays host-owned, live), an instructed run's mark (survives restart and eviction via the row), a version
  delete (forgets the mark), an unversioned manifest (host-owned only while bound); a re-check replaces the resident
  copy, which carries the binding again (P6).
- **Hashed names** (`domain_hashed_names_golden.spec.ts`, golden `packages/server/src/testdata/domain_hashed_names.golden.json`):
  readable table names and extract addresses over environment, package and version spelled in every case.
- **Module graph** (`src/module_graph.spec.ts`): largest directory SCC 41, no file-level cycle (with or without
  type-only imports), import-direction allowlist 46.

**P0 on 0.26.1.** The P0 branch is rebased onto 0.26.1's fixes PR (#2632). Its goldens and labelled tests changed only where
that PR changed lock acquisition on purpose: the lock-trace golden's environment create, PATCH (three entries) and
delete (F8, `da7a97929a`), set latest (F9(i), `7074ab147c`) and versioned package delete (F13, `d3d7a7782a`); the
registries spec's concurrent case-variant create (F8) and its L2 and L3 key tests (F12, `303305ccab`). The `/status`
golden, the hashed-name golden, the owner matrix and the module graph are unchanged.

**Gaps P0 found.** (1) G2, the facade call trace with a test timer seam, needs a production seam, so it is not in
P0: it goes with P3, which adds the seam. (2) The directory SCC counts 41 here, not 52; §4.3's number came from
another count (spec files or another granularity), and `module_graph.spec.ts` is now the reference. (3) N5's
question is answered: the memory-only host-owned state is reachable today (a bind whose host-owned row write fails
leaves copy and environment host-owned, row not), so P3-B(ii) does not ride P3-B(i). (4) A version is hashed as
spelled, not by its spelling key (`1.0.0-RC1` and `1.0.0-rc1` give two names): the `VersionSlotKey` codec (now P2a's) must
keep the spelled id as the hash input (rule 7).

**P1 as written, pending** (on the unmerged branch `refactor/027-p1`, stacked on P0; not on `main`).
Behaviour-neutral: P0's goldens and specs are unchanged on that branch. None of the files named below exist on
`main`. The maintainer's decisions of 2026-12-16 (Q1–Q5) narrowed it to the registries and the package attribute:

- **Keys** (`service/registry_keys.ts`, a leaf): `EnvironmentKey` and `PackageKey`, branded strings made only by
  `environmentKeyOf` and `packageKeyOf`. Both keep the name as spelled (Q1, Q2). `EnvironmentStore.environments` is
  a `Map<EnvironmentKey, Environment>` and `Environment.packages` (the unversioned copies) a
  `Map<PackageKey, Package>`, so a read or write that skips the codec does not type-check. L0, L2, L3 and L3′ keep
  their folded keys (F8, F12); the hashed names keep the spelled name.
- **The package registry** (`service/package_node.ts`): `Environment.packageNodes`, a `PackageRegistry` of
  `PackageNode`s (`key`, display `name`, `life`, `scope`), read through `Environment.packageNode(name)`. A package
  has a node exactly while `PackageLifecycle` has it registered: `Environment.transition`, the one writer of the
  lifecycle, ensures or removes the node after each event, and closing the environment removes them all. A removed
  node is marked `dead` and never revived; registering the name again makes a new node. P1 uses `live` and `dead`
  only. `scope` is unset (Q3); nothing reads a node yet.
- **Following registration, not existence.** Registration is today's notion of a package being there, and P1
  keeps it: a versioned package keeps its node across publishes, set latest, archive and eviction, and loses it only
  when its last version goes or the package is deleted; an unversioned package keeps it across reloads, but an
  unload (which unregisters today) or a failed first load ends it, and the next read makes a new one. Decided
  (Q9): an unload keeps ending the node; revisit with P3's VersionSlot state.
- **Spec:** `service/package_registry.spec.ts` (the codecs, the registry, and a node's life across publish, set
  latest, archive, reload, delete and republish, unload, and close).

**What A6 and K-D5 need from P1, and what they still owe** (all planned for 0.27.0, none built). A6 switches `packageKeyOf` to the folded name and
refuses a publish whose name meets a node of another spelling. It still owes: the two places that use a key of
`Environment.packages` as a name (`registeredManifests` and `materializationSummaries`) must read the copy's or the node's `name` instead; the lifecycle and the other name-keyed maps in
`Environment` stay keyed by the spelled name, which A6 makes unique per folded key; and an unloaded unversioned
package has no node, so A6 checks the package directory as well. K-D5 sets `node.scope` at publish and refuses a
change while another unarchived version exists; until it does, each copy reads its own publisher.json scope.

### 5.3 Placement

Revised 2026-12-16. The 0.26.0 and 0.26.1 rows are history, corrected to what merged; the rest is the plan.
0.27.0 carries the structural phases, and the breaking 0.27.0 changes are written on the new
objects rather than on today's maps, so nothing is built twice. Each behaviour change the phases make ships in 0.27.0,
which is a breaking minor anyway, so 0.28.0 stays free for the address flip.

| Release                                                | Content                                                                                                                                                                                    |
| ------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| **0.26.0** (released)                                  | #2598 (L0), #2600 (the deleted package's host marks), F1 (#2611), F2 (#2612), and F4/C3, F15 and F5 (#2620)                                                                                |
| **0.26.1** (on `main`)                                 | #2632: F3, F6, F8, F9(i), F10, F12–F14, F16 (in part, §5.1), R1–R3, and follow-ups to #2611 and #2612. P0 was to merge after it; it has not (wave 0 below)                                 |
| **0.27.0**                                             | the structural phases P1, P1L, P1b, P2a, P2b, P2c, P3 with P3-B (i)–(iii), P4, P5, P6 5a–5c, P7, P8, and H3 if the host is ready; the breaking changes A6, K-D5, F7 + A7 + N7 + F9(ii), B6 |
| **0.28.0**                                             | B5 step 2 with addressing D15 (in P9); K-E itself is not this design's                                                                                                                     |
| **Later** (the first minor after 0.28.0, unless noted) | P6's K-D3 move of the binding to the VersionSlot; P9's remainder; the fence (D3); H4 at its gate; H5 if built; H6 when its dependencies land                                               |

**0.27.0 in waves** (planned; nothing in a wave has merged). A wave starts when what it depends on has merged.

| Wave | Content                                                                                                                                                                                                                 | Depends on                                                                                                                  |
| ---- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------- |
| 0    | P0, its goldens updated for 0.26.1's labelled changes; the broker's last fixes                                                                                                                                          | 0.26.1's fixes PR                                                                                                           |
| 1    | the broker (#2595); P1; then A6 and K-D5 on P1's registries and package attribute. Beside them, independent: B6, the deprecation register and safe removals, the `#@ persist` warnings; P1L once Appendix C is reviewed | 0.26.0 released; the host's broker infrastructure                                                                           |
| 2    | P2a; then F7 + A7 + N7 + F9(ii) on P2a's delete and move protocol; P2c; P8                                                                                                                                              | P1 and the broker                                                                                                           |
| 3    | P3 with P3-B (i)–(iii), beside P1b and P4; P2b module by module                                                                                                                                                         | P2a. Delta-planner D2 does not hold P1b and P4: if it has not merged when P2a lands, they go first and D2 rebases onto them |
| 4    | P5; P6 5a, 5b and 5c; P7; H3 if the host is ready                                                                                                                                                                       | P3 and P4                                                                                                                   |

§5.5 recommends, pending the maintainer's call, that P2b, P4, P9 and P2c's fold of the files lock be dropped from
the plan, and that P5's E3 stay today's hooks, because v1's storage replaces what they build.

The behaviour changes (A6, K-D5, F7 + A7 + N7 + F9(ii), B6, P2c, P3-B (ii) and (iii), P5's E1 and E6, P6 5b and 5c)
gate the 0.27.0 tag. The phases that change no behaviour do not: whatever has merged ships. Every structural PR leaves
P0's goldens unchanged, except for differences it labels.

### 5.4 PRs (fewer, bigger; one commit per item)

The fix rows merged in other groupings than planned: F1 as #2611; F2 as #2612; F4, F5 and F15 in #2620; F3, F6, F8,
F9(i), F10, F12–F14, F16 and R1–R3 in #2632. The other rows are planned.

| PR                                                                                      | Items                    |
| --------------------------------------------------------------------------------------- | ------------------------ |
| fix: recreated DuckDB connection (#2611, merged)                                        | F1                       |
| fix: reload undoing a PATCH (#2612, merged)                                             | F2                       |
| fix: lock correctness (merged in #2620 and #2632)                                       | F3, F5, F6               |
| fix: environment and package locks (merged in #2632)                                    | F8, F12, F13, F9(i), F10 |
| fix: host-contract run hygiene (merged in #2632)                                        | R1, R2, R3               |
| fix: catalog-admin deletes (merged in #2620)                                            | F4                       |
| fix: run copy and name-lock drop (merged in #2620 and #2632)                            | F14, F15, F16            |
| feat!: environment delete reclaims; moving latest aborts the old latest's package build | F7 + A7, F9(ii)          |
| feat!: a case-variant package name is refused                                           | A6                       |
| feat!: a publish that changes `scope` is refused                                        | K-D5                     |
| feat!: REST takes its query slot after the model resolves                               | B6                       |
| refactor: characterize                                                                  | P0                       |
| refactor: registries and the package attribute                                          | P1                       |
| refactor: layers                                                                        | P1L                      |
| refactor: `run/` moves                                                                  | P1b                      |
| refactor: locks as fields                                                               | P2a                      |
| fix!: the files fold                                                                    | P2c                      |
| refactor: tokens                                                                        | P2b (several, by module) |
| refactor: version slot state and owner reader                                           | P3 (H1, H2 included)     |
| refactor: table set                                                                     | P4                       |
| refactor: seams                                                                         | P7                       |
| fix: delete forgets                                                                     | P3-B(i)                  |
| fix!: owner disagreement and transactional owner writes                                 | P3-B(ii), (iii)          |
| fix: one bind policy, atomic apply                                                      | 5b, 5c                   |

### 5.5 Adjacent designs (interfaces only)

Of these, only binding unification's PR A (#2540) has merged; the connection-sessions broker (#2595) has not. The
one that changes this design most is v1's storage, below the table.

| Design               | Interface with this one                                                                                               |
| -------------------- | --------------------------------------------------------------------------------------------------------------------- |
| Addressing           | hashes names rule 7 leaves alone; D15's warehouse identity makes `TableLocation` exact and enables B5 step 2          |
| Delta planner        | reads the marker through `newestServingEntries` (moved by P1b, after D2); D2 makes the ledger key moot; PR 3 gates H6 |
| Package planning (H) | the plan is per package over (version slot content, connection generation); E1 installs it                            |
| Drop guard (a)       | H5 reuses `assertNoRegisteredManifest` and `heldBy`; its package host port folds into `VersionAccess` in P7           |
| Binding unification  | PR A (#2540) has merged; BU-P1 deletes `prepareModels`; K-E gates the K-D3 move and P9                                |
| Connection sessions  | the broker stays keyed by database; ConnectionHandle is where its per-connection classes hang; P8 follows it          |
| v1's storage         | moves concurrency control into storage; the in-process locks of §2 become an optimization once v1's B1 lands (below)  |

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

| Rank | Lock               | Enforced once v1's B1 lands by                                                                                                   |
| ---- | ------------------ | -------------------------------------------------------------------------------------------------------------------------------- |
| 5    | `server`           | the environment row's key in the catalog transaction; the lock is in-process (optimization)                                      |
| 10   | `environment`      | `revision` on the environment (`If-Match` on PATCH and DELETE); in-process (optimization) for building one in-memory copy once   |
| 20   | `connections`      | `revision` on each connection, and the environment's `revision` for a destination; in-process (optimization) for the config swap |
| 30   | `package`          | `revision` on the package and the CAS on `packages.latest_version`; in-process for the package directory until v1's B2           |
| 40   | `versionSlot`      | `revision` on the version (owner, archive, `manifestLocation`); in-process (optimization) for installing a compiled copy         |
| 45   | `versionSlotFiles` | in-process until v1's B2 makes a version's tree content-addressed and immutable; then nothing                                    |
| 50   | `tableSet`         | `active_key` (one active run per v1 Slot), the claim and commit transactions on `physical_tables`, conditional run transitions   |
| 60   | `tableName`        | the claim transaction's refusal of a `base_name` another package or Slot owns in `staging` or `serving`                          |
| 68   | `adminSchema`      | unchanged: a Postgres advisory lock in the warehouse, already cross-process                                                      |
| 70   | `adminTable`       | unchanged: a Postgres advisory lock in the warehouse                                                                             |
| 85   | `themeStore`       | in-process (optimization) over the theme rows                                                                                    |
| 93   | `duckdbInstance`   | in-process: it guards a process resource (an open DuckDB instance), which storage does not own                                   |
| 95   | `storeConn`        | in-process: the store's own connection (a pool on Postgres)                                                                      |
| 96   | `statementGate`    | in-process: a connection handle's statements                                                                                     |

What enforces each invariant once B1 lands:

| Invariant | Enforced once v1's B1 lands by                                                                                                     |
| --------- | ---------------------------------------------------------------------------------------------------------------------------------- |
| I1        | the catalog rows are the registry; the in-memory registries are caches, in-process (optimization)                                  |
| I2        | `revision` on the environment                                                                                                      |
| I3        | the outbox and the reclaim worker driving the environment's `physical_tables` rows to `dropped`; the startup reconciler            |
| I4        | `revision` on the connection; the in-memory generation swap stays in-process                                                       |
| I5        | in-process (a process resource)                                                                                                    |
| I6        | in-process: a load phase is memory, not catalog                                                                                    |
| I7        | the CAS on `packages.latest_version`; the old latest's run is stopped by a conditional `status = 'cancelled'` and its lease        |
| I8        | a conditional write on the package row (`revision`)                                                                                |
| I9        | v1's B2 (content-addressed, immutable trees); in-process until then                                                                |
| I10       | `revision` on the version (`If-Match` on the owner field)                                                                          |
| I11       | in-process (optimization): compiled copies are caches, invalidated by key (v1 principle 1)                                         |
| I12       | in-process: retained verdicts are derived state keyed by content hash                                                              |
| I13       | `serving_bindings` written in the commit transaction, and `bindings.changed` on the outbox for the package's other loaded versions |
| I14       | the claim transaction on `physical_tables` and its states (`staging`, `reclaimable`, `dropped`)                                    |
| I15       | `physical_tables.incremental` advanced in the same transaction as the build's DML                                                  |
| I16       | the run's control columns, each written by a conditional transition, instead of a metadata blob                                    |
| I17       | conditional run transitions, the unique `active_key` (X1) and the lease (X2); the abort check before a swap stays in-process       |
| I18       | the claim transaction's refusal of a `base_name` owned elsewhere                                                                   |
| I19       | `physical_tables` states and v1's `materialization.reclaimGraceSeconds`                                                            |
| I20       | unchanged (the marker's codec)                                                                                                     |
| I21, I22  | in-process: a copy's facts and a version's load phase are memory                                                                   |

**Which 0.27.0 phases are worth doing before storage takes over.** v1's track B can land in a 0.x or a 1.x
release, after v1's step 3, so the locks stay the correctness mechanism for at least one more minor. A phase is worth
doing now when what it builds stays in memory under v1 (v1 keeps in-memory objects as caches of the catalog), or
when it fixes a race that ships before B1. It becomes moot when B1 replaces what it builds.

| Phase  | Before v1's storage                                                                                                                                                                                                                                          |
| ------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| P0     | **Worth it.** Its goldens guard any later change, v1's storage migration included. Its `module_graph.spec.ts` comes out (§4.3).                                                                                                                              |
| P1     | **Worth it.** The registries and `PackageNode` stay as caches under v1, and A6 and K-D5 are written on them in 0.27.0. It changes: the P0 branch's `module_graph.spec.ts`, which P1 carries, is dropped (§4.3).                                              |
| P2a    | **Worth it in part.** One object per identity, dead marks and the create/delete protocol stay under v1, and F7 needs the protocol. Moving each lock onto its object is cheap once the objects exist; it becomes an optimization at B1.                       |
| P2b    | **Moot; do not start.** Threading `Free`/`Held` tokens through every acquiring signature is the widest phase and only enforces an order that becomes an optimization at B1. The test-only held set of P2a covers nesting meanwhile.                          |
| P2c    | **Worth it in part.** Moving the lazy restore and `PUT …/manifest`'s load, compile and fetch out of the version lock fixes slow work held under a lock now. Folding `versionSlotFiles` into `versionSlot` is moot: v1's B2 removes the files lock.           |
| P3     | **Worth it.** A version's runtime state stays in memory under v1, and `versions.owner` is a column v1 would add anyway. P3-B (i) to (iii) are fixes or labelled changes that stand alone.                                                                    |
| P4     | **Mostly moot.** B1 replaces `TableClaims`, drop claims and run metadata with `physical_tables`, `active_key` and run columns; moving them onto a `TableSet` object first is work B1 rewrites. Keep only composite 8's one run-lock shape if a fix needs it. |
| P5     | **In part.** E1 (a connection change refreshes plans) and E6 (the scheduler re-arms) stay in memory and are worth it. E3 (reclaim on archive or delete) is moot: B1's outbox and reclaim worker replace it (§3.2).                                           |
| P6     | **In part.** 5a and 5b (one bind policy) stay; 5c's store half is B1's commit transaction, so only its in-memory apply half is worth doing; K-D3's move waits on v1's B3, where bindings leave the compile.                                                  |
| P7, P8 | **Worth it.** Code structure and process resources, unaffected by where state is stored.                                                                                                                                                                     |
| P9     | **Moot.** Generational names and claims on `physical_tables` are B1's.                                                                                                                                                                                       |

---

## 6. Decision register

### 6.1 Decided by the maintainer (2026-12-15)

| ID         | Decision                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| ---------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| K-D1       | The aggregate tree is the model of record; lock ranks follow depth.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| K-D2       | One object per identity for its life, updated in place, never replaced; locks and per-aggregate state are fields on it; the only maps are each parent's registry of children, changed under the parent's lock; a deleted child is marked dead; global module maps move onto aggregates or are deleted; hashed names and marks unchanged. **Amended 2026-12-16 (Q1):** environments are keyed by the name as spelled in 0.27.0, not folded, because config deliberately loads case-variant environments (`config.ts`, `warnOnCaseVariantEnvironments`); revisit with the 0.28.0 breaking set. |
| K-D3       | The binding belongs to the VersionSlot; each Copy keeps an immutable snapshot; the move follows 5c and PR A, ideally K-E; a commit still binds its own version slot before MANIFEST_FILE_READY.                                                                                                                                                                                                                                                                                                                                                                                              |
| K-D4       | `TableLocation` is a stored table's identity; claims and `name=` lock on it via the owning TableSet; the ledger key goes with the delta planner; no physical rename.                                                                                                                                                                                                                                                                                                                                                                                                                         |
| K-D5       | `scope` is a package attribute; a publish that changes it is refused while another unarchived version exists (new code, named with the PR); 0.27.0, breaking. Until K-D5 the PackageNode's `scope` stays unset and each copy reads its own publisher.json scope (`materialization_scope.ts:49-51`) (Q3).                                                                                                                                                                                                                                                                                     |
| A6         | Package identity is the folded name, display keeps case; a case-variant publish is refused (new code); 0.27.0. A6 switches P1's `packageKeyOf` from the spelled name to the folded one (Q2).                                                                                                                                                                                                                                                                                                                                                                                                 |
| A7         | An unversioned package delete reclaims its stored tables under composite 2, fails closed, host-owned untouched; ships with F7 in 0.27.0.                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| A8         | Internal names `PackageNode` and `server`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| B1         | A capture lint plus a test-only held-lock assertion; nothing in production.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| B2         | L3′ folds into `versionSlot`; long work (compiles, builds) stays outside it. Executed in P2c, after the paths that hold L3 across a load or fetch move out (labelled B).                                                                                                                                                                                                                                                                                                                                                                                                                     |
| B3         | Defer `held.extend`, separate binding/plan ranks, and the side-table ratchet. (B4 dropped.) The narrow `locks.within` is N6.                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| B5         | Now: keep the leaf-keyed `name=` exclusion, the drop try-takes and refuses (F15). Later (with D15, 0.28.0): a claim per exact `TableLocation`.                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| B6         | REST takes its query slot after the model resolves, as MCP does; labelled, 0.27.0.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| C1         | F1/F2 into 0.26.0 if ready; F3/F5/F6 in 0.26.1; the other point fixes in 0.26.x; F7 and F9(ii) in 0.27.0. **F1's mechanism** is #2611's (retire the instance; a recreate waits for its close, then opens empty or gets the retryable 503; files move to `.retired/`), which the maintainer re-approved in place of the rename-aside.                                                                                                                                                                                                                                                         |
| C2         | F7 (environment DELETE drops tables via composite 2 for every package, fails closed) and F9(ii) (any move of `latest` aborts the old latest's package build), 0.27.0, with release notes.                                                                                                                                                                                                                                                                                                                                                                                                    |
| C3         | `deleteTable` reuses `deleteSchema`'s refusal; `deleteSchema` takes a schema-level lock (`adminSchema`, rank 68); 0.26.x with a guide line.                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| D1         | R1, R2, R3 in 0.26.x.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| D2         | `details.activeMaterializationId` + `details.activeVersion` (v0); `activeRunId` (v1).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| D3         | The fence's scope (§1.6); built after K-E, outside the flip release, with Credible's sign-off.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| D4         | Keep the rehome note as the host's obligation, with the 2026-12-10 evidence and the CP's three fixes.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| (standing) | Standalone is a single replica; multi-replica mechanisms only where Credible needs them.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |

### 6.1a Decided by the maintainer (2026-12-16, for P1)

| ID    | Decision                                                                                                                                                                                                                                                                                                                                          |
| ----- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Q1    | Environments are **not** case-folded in 0.27.0: P1 keys them as spelled, because config deliberately loads case-variant environments (`config.ts`, `warnOnCaseVariantEnvironments`). K-D2 is amended to say so; revisit with the 0.28.0 breaking set.                                                                                             |
| Q2    | P1 keys packages through one name codec, `packageKeyOf`, that preserves the spelled name, so P1 changes no behaviour (`Environment.packages`, `environment.ts:781`). A6 switches the codec to folded names when it adds the case-variant refusal.                                                                                                 |
| Q3    | The PackageNode's `scope` attribute stays unset until K-D5. Each copy keeps reading its own publisher.json scope (`materialization_scope.ts:49-51`).                                                                                                                                                                                              |
| Q4    | Trace `VersionService`'s per-row-id state across `bindVersions` changing the row id, propose how it stays attached to the version identity, and implement only if P0's goldens stay green and nothing changes behaviourally. Outcome: Appendix D; **not implemented**, because keeping the state attached changes behaviour in the rebind window. |
| Q5    | P1 is narrowed to the registries and the package attribute and moves no file. The core-eligible list, the layer order and `UPWARD_EDGES` are proposed in Appendix C for review in a later phase (P1L).                                                                                                                                            |
| F9(i) | Set latest takes L2 alone, as built in #2632; §5.1 and composite 7 say so.                                                                                                                                                                                                                                                                        |
| Q6    | Appendix D's `rebindRow` ships with P2a, as a labelled behaviour change. It keeps the locks (L3, L3′), the pending rebinds and the in-flight state, drops the memos read from the old row (`records`, `latestSeen`, `latestWritten`) and releases its cached copies.                                                                              |
| Q7    | R13: `service/core` may import `settings`. It does not import `storage/`: what core reads from it goes behind an interface in P1L. Appendix C.1 and §4.3 amended.                                                                                                                                                                                 |
| Q8    | The model layer (C.2, layer 8) is `service/model/`. The connections group (C.1) moves in P7, with `ConnectionSet`, not in P1L.                                                                                                                                                                                                                    |
| Q9    | An unversioned unload ends its PackageNode, following today's lifecycle (an unload unregisters); the next read makes a new one. Revisit with P3's VersionSlot state.                                                                                                                                                                              |

### 6.1b Where each decision stands on `main`

The register above is the record of the maintainer's calls and is not edited for status; this table is.

| Decisions                  | Status on `main` (checked at `23c312df5f`)                                                                                                                                                                                               |
| -------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| C1                         | Executed for every point fix it names except F7 and F9(ii): F1 (#2611), F2 (#2612), F4, F5 and F15 (#2620) in 0.26.0; F3, F6, F8, F9(i), F10, F12–F14, F16 (in part) in 0.26.1 (#2632). F5 shipped in 0.26.0, earlier than C1 placed it. |
| C3                         | On `main` since 0.26.0 (#2620).                                                                                                                                                                                                          |
| D1, D2                     | On `main` since 0.26.1 (#2632): R1–R3, and `details.activeMaterializationId` and `details.activeVersion` on v0. v1's `activeRunId` waits for `/api/v1`.                                                                                  |
| B5                         | Step 1 on `main` since 0.26.0 (F15, #2620); step 2 planned for 0.28.0.                                                                                                                                                                   |
| F9(i) (6.1a)               | On `main` since 0.26.1 (#2632).                                                                                                                                                                                                          |
| Q1, Q2, Q3, Q5, Q9         | Carried out on the unmerged `refactor/027-p1` branch; not on `main`.                                                                                                                                                                     |
| Q4                         | Answered by Appendix D; not implemented anywhere.                                                                                                                                                                                        |
| Q6                         | Planned with P2a (0.27.0).                                                                                                                                                                                                               |
| Q7, Q8                     | Planned with P1L and P7 (0.27.0).                                                                                                                                                                                                        |
| K-D1, K-D2, A8, B1, B2, B3 | Decided, not built: P1 (unmerged) begins K-D2 and uses A8's `PackageNode`; the rest is P2a, P2b and P2c (0.27.0).                                                                                                                        |
| K-D5, A6, A7, B6, C2       | Decided, not built; planned for 0.27.0.                                                                                                                                                                                                  |
| K-D3, K-D4, D3             | Decided, not built; later than 0.27.0 (K-D4's exact `TableLocation` with B5 step 2 in 0.28.0).                                                                                                                                           |
| D4                         | Decided; the obligation is not yet written in [host-integration.md](../host-integration.md).                                                                                                                                             |

### 6.2 Open, carried from the sources (recommendation in italics)

| ID     | Question                                                                                                                                                                                    | Recommendation                                                                                        |
| ------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------- |
| HO-K1  | Owner shape: `"standalone"` \| `"host:<id>"` (v0), `{kind, hostId}` (v1)                                                                                                                    | _adopt; names pending_                                                                                |
| HO-K2  | Declaration by publish field, environment default and the `owner` field on v1's version `PATCH`; implicit adopt deprecated in H3, removed in H4 (v1 only; the amendment of §1.4.3, pending) | _yes_                                                                                                 |
| HO-K3  | A bind on a `standalone` version slot after H4                                                                                                                                              | _an external binding, no adopt; a clear returns to the run store_                                     |
| HO-K4  | An instructed run on a `standalone` version slot after H4                                                                                                                                   | _`409 VERSION_NOT_HOST_OWNED`; unversioned exempt_                                                    |
| HO-K5  | Host id enforcement                                                                                                                                                                         | _withdrawn: no host-id header; `If-Match` on `revision` guards a stale writer (§1.4.2)_               |
| HO-K6  | Reclaim contract                                                                                                                                                                            | _drop guard (a) only now; the handshake (H5) if the service's answers show a need; not a lease_       |
| HO-K7  | Marker carrier                                                                                                                                                                              | _the echo; ship M1 only; M2 (`markerFrom`) shelved_                                                   |
| HO-K8  | `release` in v0                                                                                                                                                                             | _withdrawn: no owner wire on v0; `release` is the v1 `PATCH`_                                         |
| HO-K9  | Dual-write `host_owned` for one minor                                                                                                                                                       | _yes_                                                                                                 |
| HO-K10 | Persist applied binding records (H3)                                                                                                                                                        | _yes, with a release note_                                                                            |
| HO-K11 | Mixed owners on a `scope: package` table set                                                                                                                                                | _superseded by N2_                                                                                    |
| HO-K12 | The in-flight wait for standalone `auto` reclaim                                                                                                                                            | _no_                                                                                                  |
| RS-D1  | Internal seam names (§7)                                                                                                                                                                    | _approve, with `ConnectionSet` for `ConnectionRegistry` and the registry/`CopyRuntime` names dropped_ |
| RS-D2  | One VersionSlot class for versions and the unversioned version slot, no `VersionPhase` on the latter                                                                                        | _yes_                                                                                                 |
| RS-D3  | Delete forgets everything                                                                                                                                                                   | _yes, P3-B(i), a 0.27.x fix_                                                                          |
| RS-D4  | One bind policy and atomic two-tier apply (5b + 5c)                                                                                                                                         | _yes, one fix PR (PR A has merged)_                                                                   |
| RS-D7  | PR grouping                                                                                                                                                                                 | _as §5.4_                                                                                             |
| RS-D8  | The graph check counts type-only edges                                                                                                                                                      | _yes_                                                                                                 |
| RS-D10 | A `ServedPackage` view                                                                                                                                                                      | _later, its own PR_                                                                                   |
| RS-D13 | The 46 allowlist entries                                                                                                                                                                    | _hand them to 2n/2m/2o; claim none_                                                                   |
| RS-D14 | Who deletes `prepareModels`                                                                                                                                                                 | _BU-P1_                                                                                               |
| RS-D15 | May K-E wait on 5c?                                                                                                                                                                         | _no_                                                                                                  |
| RS-D16 | R15 exempts specs                                                                                                                                                                           | _yes_                                                                                                 |
| RS-D17 | `put` racing a load                                                                                                                                                                         | _mirror in P3; fix the unreleased copy separately, labelled_                                          |
| —      | Public names in §7 marked pending                                                                                                                                                           | _approve or rename with each PR_                                                                      |

### 6.3 New open decisions (contradictions the merge exposed)

- **N1. Close the lists, and the K-D2 reading.** DOMAIN proposed 4 composites, 4 events and "a new composite needs
  review" (K-D6); the plan grew to 9 composites and 3 events without that being put to the maintainer. K-D2's text names three
  registries; the model needs three more (`tableSet.runs`, `nameClaims`, `duckdbFiles`) under the same rule, plus two
  exceptions: the content-memo allowlist and the leaf-keyed `tableName` lock map until P9. K-D2 says creating or
  deleting a child happens under the parent's lock, while composites 1 and 2 tear down under the child's lock and take
  the parent's only to remove the entry. And rule 8 (runs settle before locks) is new as a rule, though it is today's
  code. _Recommend: adopt §3.1 and §3.2 as closed lists (a new composite or event needs a design review), the six
  registries and two exceptions, the delete protocol of §1.2, and rule 8._
- **N2. Mixed owners under one package table set** (HO-K11). Unlike `scope`, ownership does not make a TableSet's
  reclaim depend on which version you ask: reclaim is decided per run, by its mode and its version slot's owner at the time,
  and the per-version reclaim never touches `scope: package` tables (`reclaimer.ts:2750-2753`). A refusal would also stop
  Credible adopting one version while older standalone versions remain. _Recommend: warn only
  (`version-owner-mixed`, pending), at publish and adopt; composite 9 stays version slot → tableSet._
- **N3. A production check on version slot moves.** Runtime-split's `LEGAL_FROM` was "strict under test, logged in
  production", like `PackageLifecycle` today. The maintainer's "nothing in production" was decided for locks. _Recommend: keep
  the production log for state-machine moves, with no metric and no throw (`package_lifecycle.ts:144-176`); locks stay
  test-only._
- **N4. `ConnectionSet` or `ConnectionRegistry`.** The two designs named the same module differently, and "registry"
  now means a parent's child map. _Recommend `ConnectionSet`._
- **N5. Placement of the structural behaviour changes.** The plan put P3-B, E1/E6, 5b/5c and H4 in "the next minor",
  now 0.28.0, the flip release, which the maintainer kept to the flip and its dependants. _Recommend: P3-B(i) (delete forgets)
  is a fix, so a 0.27.x patch with a release-note fix line. P3-B(ii) is user-visible (a version slot that binds the run store
  and accepts auto runs today stops doing so), and P3-B(iii) changes a bind's failure behaviour, so both go to a minor,
  unless P0's owner matrix shows (ii) is unreachable after 0.25.2's I-6 fix, in which case it rides (i). P2c, E1/E6,
  5b/5c and the K-D3 move go to the first minor after 0.28.0, keeping the flip release small. H4 ships when its
  Credible gate is met._
- **N6. `locks.within`.** B3 deferred `held.extend`, but composites 5 and 6 hold `versionSlot` across DROPs while taking
  `tableSet` briefly twice, which `locks.with(free, …)` plus the capture lint cannot express. The alternative,
  releasing `versionSlot` between the claim and the DROP, loses the re-check that the row is gone or archived and lets a
  republish interleave. _Recommend: the narrow `locks.within` of §2.2 (deeper ranks only, callback-scoped), not a
  general `held.extend`._
- **N7. A direct versioned package DELETE becomes fail-closed.** Today it removes rows and reclaims each version in
  the background, best-effort (`deletePackage`, `environment.ts:9443`; `cleanUpDeletedVersion`). C2 makes an
  environment DELETE fail closed, and A7 an unversioned package DELETE, but neither covers this route. Making it fail
  closed changes a public contract: the route becomes synchronous with the warehouse, and a failed drop fails the
  request. _Recommend: yes, in 0.27.0 with F7 and A7, so every delete route behaves one way; otherwise keep
  best-effort mode (§3.1) for it._
- **N8. A create meeting a `deleting` entry.** §1.2 has it wait for the delete, then replace the entry. For a
  version that keeps today's behaviour (E3's tombstone exists only in the locked phase). Two cases change and are
  labelled: an environment create waits for composite 1's drops, and, in composite 2's best-effort mode, a republish
  of the package waits for the detached reclaim pass (today only a same-id version publish waits). The alternative is an
  immediate 409 ("being deleted, retry"), which is a **public-contract change** for every create route (environment,
  package, version publish). _Recommend: wait; take the 409 only if long waits show up in practice, as a labelled
  contract change._
- **N9.** _(Withdrawn: F1's mechanism is decided, C1.)_

---

## 7. Names

**Public, pending unless marked decided**

- Decided: `details.activeMaterializationId`, `details.activeVersion` on `MATERIALIZATION_CONFLICT` (v0);
  `activeRunId` (v1).
- Named with their PR: the scope-change refusal code (K-D5); the case-variant refusal code (A6).
- Only if the fence is built: `buildInstructions.fence`, column `host_fence`.
- Ownership (H3/H4, v1 only): column `versions.owner`; v1 publish body `owner`; v1 environment attribute
  `defaultVersionOwner`; the `owner` field on v1's `PATCH …/versions/{v}`; codes `VERSION_OWNER_CONFLICT`,
  `VERSION_NOT_HOST_OWNED`, `VERSION_BUILDING`; metric
  `version_owner_implicit_adopt_total`; warning `version-owner-mixed` (N2).
- Only if N8 chooses the 409: a "being deleted" conflict on the create routes.
- Shipped with F1 (#2611, 0.26.0): the retryable 503 reason `duckdb_instance_replacing`, raised only where a deleted
  file could not be moved (Windows). Since 0.26.1 (#2632), after three failed moves an open of the path answers the
  existing `CONNECTION_UNRECOVERABLE` instead.
- Retire handshake (H5, only if built): `…/retirements` routes, `RETIREMENT_CONFLICT`, `TABLE_RETIRED`, `bootId`,
  table `table_retirements`.
- Marker (H6): `LedgerEntry.v`, `LedgerEntry.check`, warning `ledger-entry-rewritten`.

**Internal**

- Aggregates: Server root (`EnvironmentStore`), `Environment`, `ConnectionSet` (N4), `ConnectionHandle`,
  `PackageNode` (decided), `VersionSlot`, `TableSet`, `StoredTable`, `Run`, `NameClaims`; "Copy" is the doc term for the
  `Package` class, which keeps its name.
- Identities: `EnvironmentId`, `PackageKey`, `VersionSlotKey`, `TableSetKey`, `TableLocation` (decided), `ContentKey`,
  `DirKey`.
- State: `Life`, `VersionPhase` (no `deleted` kind), `VersionSlotEvent`, `LEGAL_FROM`, `VersionSlotProblems`, `StoredTable.ownedBy`.
- Locks: `server` (decided), `environment`, `connections`, `package`, `versionSlot`, `versionSlotFiles` (until P2c), `tableSet`,
  `tableName`, `adminSchema`, `adminTable`, `themeStore`, `duckdbInstance`, `storeConn`, `statementGate`; module
  `service/locks/` with `locks.root`, `locks.with`, `locks.within` (N6), `locks.detach`, `Free`, `Held` and its
  per-scope forms.
- Ownership: `VersionOwner`, `OwnerPolicy`, `ownerPolicy`, `parseOwner`, `formatOwner`, `transitionOwner`,
  `noteUnbound`; file `versions/version_owner.ts`.
- Events: `connectionsChanged`, `versionSlotArchived`, `versionSlotDeleted`, `latestMoved`.
- Seams: `InputsCoordinator`, `InputsPort`, `BindingSource`, `BindingSources`, `BindingCoordinator`, `BindPolicy`,
  `PlanRefreshQueue`, `PackageWorkspace`, `StatusProjection`, `EnvironmentView`, ports `VersionLoading`,
  `VersionBinding`, `VersionInputs`, `VersionEvents` (and `VersionLocks` until P2b); files `version_slot.ts`,
  `package_node.ts`, `table_set.ts`, `serving_line.ts`, `run_history.ts`; directories `service/environment/`,
  `service/core/`, `service/package/`; rules R13–R17; `module_graph.spec.ts`, `UPWARD_EDGES`,
  `version_owner_matrix.spec.ts`.
- Dropped: `RuntimeStateRegistry`, `CopyRuntime`, `VersionRuntimeState` (now VersionSlot fields), `RATCHET_SLOT_KEYS`
  (replaced by the module-map lint and typed keys), `runLock.package`/`runLock.version`, `locks.none`, `LOCKS`,
  `locks.orderCheck`, `LockReentryError`, `publisher_lock_violations_total`, `adminTableLock` (now `adminTable`),
  `versionFiles` (now `versionSlotFiles`, until P2c), `ownedName` (now `tableName`), `binding`/`plan` ranks (deferred), `DuckDBFiles` (now the
  `duckdbFiles` registry), `mayBindRunStore` (subsumed by `rebind`'s policy check), `markerFrom`.

---

## Appendix A. Disposition of every source ID

Sources (working documents, not in the repository): **HO** host ownership; **RS** runtime split; **LK** locking
rev 4; **DM** the domain model; **PL** the domain-model and locks plan rev 4.

### A.1 Decisions

| Source ID                                               | Disposition                                                                                                                                                                |
| ------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| HO-K1–K10, K12                                          | **Kept** as open (§6.2).                                                                                                                                                   |
| HO-K11                                                  | **Kept** as warn-only, now N2 (reclaim is per run, so the K-D5 analogy does not hold).                                                                                     |
| HO-K7 vs LK-K7                                          | **ID collision.** HO-K7 (marker carrier) kept as HO-K7; LK-K7 (host fence) is D3.                                                                                          |
| HO-K10 vs LK-K10                                        | **ID collision.** HO-K10 (persist binding records) kept; LK-K10 (drops under the version lock) is rule 4.                                                                  |
| LK-K2 order-check modes, LK-K3 reentry error and grace  | **Dropped** (B1: nothing in production).                                                                                                                                   |
| LK-K7 host fence                                        | **Merged into** D3 (narrowed scope; after K-E).                                                                                                                            |
| LK-K10 / "no R5"                                        | **Kept** as rule 4, refined: DROPs under `versionSlot`, never under `tableSet`.                                                                                            |
| LK-K13 Credible sign-off                                | **Merged into** D3.                                                                                                                                                        |
| LK-K14 head-row column outside the flip release         | **Merged into** D3.                                                                                                                                                        |
| LK-K15 register the catalog-admin lock with `maxWaitMs` | **Kept** as rank 70 `adminTable`.                                                                                                                                          |
| LK-C1 rehome overlap                                    | **Merged into** D4 (with the CP's own fixes from SERVICE-REHOME).                                                                                                          |
| LK K1, K4–K6, K8, K11, K12, K16–K19                     | **Already retired** in rev 4 (multi-replica); stay dropped.                                                                                                                |
| RS-D1 names                                             | **Changed:** `RuntimeStateRegistry`, `CopyRuntime`, `VersionRuntimeState` dropped (K-D2: VersionSlot fields); `ConnectionRegistry` → `ConnectionSet` (N4); rest kept (§7). |
| RS-D2 one record for both version slot kinds            | **Kept** as one `VersionSlot` class.                                                                                                                                       |
| RS-D3 delete forgets                                    | **Kept** as P3-B(i), a 0.27.x fix.                                                                                                                                         |
| RS B3 point fix (0.26.0)                                | **Landed** in #2600. Distinct from the maintainer's B3 (deferrals).                                                                                                        |
| RS-D4 bind policy, atomic apply                         | **Kept** (P6 5b/5c).                                                                                                                                                       |
| RS-D5                                                   | **Resolved** by 0.25.2 (unchanged).                                                                                                                                        |
| RS-D6 one in-memory home for host ownership             | **Merged into** H2 inside P3 (before 5c, not after it); its transactional row write keeps its behaviour-change label as P3-B(iii).                                         |
| RS-D7 PR grouping                                       | **Changed:** regrouped as §5.4.                                                                                                                                            |
| RS-D8, D10, D13–D16                                     | **Kept** (§6.2).                                                                                                                                                           |
| RS-D9 depend on locking rev 4 phase 1                   | **Changed:** depends on P2a.                                                                                                                                               |
| RS-D11                                                  | **Withdrawn** (unchanged).                                                                                                                                                 |
| RS-D12 `VersionLocks` port                              | **Changed:** kept until P2b, then retired by tokens.                                                                                                                       |
| RS-D17 `put` racing a load                              | **Kept** (mirror; fix separately).                                                                                                                                         |
| DM K-D1                                                 | **Decided** (K-D1).                                                                                                                                                        |
| DM K-D2 key by `EnvironmentId`                          | **Changed** by the maintainer into today's K-D2: folded-name registry keys, `EnvironmentId` a field; marks keep the name (safe because F7 reclaims).                       |
| DM K-D3, K-D4, K-D5                                     | **Decided** (K-D3, K-D4, K-D5: refuse).                                                                                                                                    |
| DM K-D6 events after release, four composites           | **Changed:** 9 composites, 3 events; closure is N1.                                                                                                                        |
| DM K-D7 names                                           | **Merged into** §7: `binding` and `tableName` lock names adjusted (`binding` deferred by B3); `DuckDBFiles` became the `duckdbFiles` registry.                             |
| PL K-D1–K-D5, A6–A8, B1–B3, B5, B6, C1–C3, D1–D4        | **Decided** (§6.1). PL's A6 "0.27.x" → the maintainer's 0.27.0. B2 is executed in P2c (B), not P2a. B3 gains the narrow `locks.within` (N6).                               |
| PL B4                                                   | **Dropped** (obsolete under K-D2).                                                                                                                                         |
| PL C4 (contract notes on F5, F15)                       | **Merged into** C1 and the F5/F15 rows.                                                                                                                                    |
| PL §5.E, §5.F                                           | **Replaced** by this appendix and §7.                                                                                                                                      |

### A.2 Invariants

| Source ID                                          | Disposition                                                                                                                   |
| -------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------- |
| HO-O1 one owner                                    | I10                                                                                                                           |
| HO-O2 host never binds the run store               | I13 (enforced in `rebind`'s policy check)                                                                                     |
| HO-O3 transition only, row first, strict           | I10                                                                                                                           |
| HO-O4 superseded compile under an old owner        | I11 (re-check against `versionSlot.owner` at install, not a row re-read)                                                      |
| HO-O5 retired table not read                       | I19 (only with H5)                                                                                                            |
| HO-O6 marker                                       | I20                                                                                                                           |
| RS R-1 per-version slot state only in the registry | **Changed:** per-version slot state only as VersionSlot fields; enforced by the module-map lint (`RATCHET_SLOT_KEYS` dropped) |
| RS R-2 delete leaves nothing                       | I12, I3                                                                                                                       |
| RS R-3 copy facts per copy                         | **Changed:** I21, transitional until K-D3's move                                                                              |
| RS R-4 content-guarded verdicts                    | I12                                                                                                                           |
| RS R-5 legal moves                                 | I22; production log is N3                                                                                                     |
| RS B-1, B-2, B-3                                   | I13 (B-3 is 5b's uniform `BindPolicy`)                                                                                        |
| RS L-1 lock rank from locking rev 4                | **Changed:** §2.1 ranks; B1 enforcement                                                                                       |
| RS D-1 DAG                                         | §4.3 (`module_graph.spec.ts`)                                                                                                 |
| LK I-L1 order, I-L2 reentry                        | **Changed:** test-only held set plus lint (B1)                                                                                |
| LK I-L3 leaves                                     | Kept: `storeConn`, `statementGate` leaves in §2.1, checked by the test held set                                               |
| LK I-L4 owner by stack                             | **Dropped:** the opaque lock type plus the mutex-import lint replace it                                                       |
| LK I-L5 bounded cross-process waits                | Kept (`adminTable` `maxWaitMs`)                                                                                               |
| PL §1.3 invariants                                 | I1–I18                                                                                                                        |

### A.3 Rules, composites and events

| Source ID                                                                        | Disposition                                                                                                                                                                                                                                                             |
| -------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| LK R1 split `withRunLock`                                                        | **Dropped:** composite 8's declared scopes and P4's one shape replace it.                                                                                                                                                                                               |
| LK R2 lock deps required                                                         | **Dropped:** `Free`/`Held` tokens replace it.                                                                                                                                                                                                                           |
| LK R3 fetch outside, recheck inside                                              | Rule 3.                                                                                                                                                                                                                                                                 |
| LK R4 detach background work                                                     | Rule 6.                                                                                                                                                                                                                                                                 |
| LK §3.3 standalone topology                                                      | §1.6.                                                                                                                                                                                                                                                                   |
| LK §3.4 guarantees and obligations                                               | §1.6.                                                                                                                                                                                                                                                                   |
| LK telemetry, writer role, lease, head object, staleness bound, local-FS refusal | Already cut; stay cut.                                                                                                                                                                                                                                                  |
| PL rules 1–6                                                                     | Rules 1, 2, 5, 6, 7; rule 3 added from LK R3 and B2; rule 4 from LK-K10 and F5.                                                                                                                                                                                         |
| PL composites 1, 2                                                               | **Changed:** runs settle before any lock (rule 8, as `environment.ts:9494` does today); reclaim through composite 6's protocol, never `tableSet` across DROPs; composite 2 has fail-closed and best-effort modes (N7).                                                  |
| PL composites 3, 4, 7, 8, 9                                                      | §3.1 (composite 3's connections → package nest stated).                                                                                                                                                                                                                 |
| PL composite 6                                                                   | **Changed:** claims on `leafKey` until P9 (B5), not `TableLocation` from P4; `tableSet` through `locks.within` (N6); settles before `versionSlot`; proceeds for a `deleting` version slot too.                                                                          |
| (new) composite 6P                                                               | Package reclaim of `scope: package` and unversioned tables, so the fail-closed deletes (C2, A7) drop what today's version reclaim leaves alone.                                                                                                                         |
| PL composite 5                                                                   | **Changed:** it listed `tableSet` held across the owed DROPs, contradicting F5; it now runs composite 6's drop-claim protocol inside the version slot (today's `reclaimOwedNow` takes no L4 and shares `reclaimOwnedRuns` with the version reclaim).                    |
| PL E1, E6                                                                        | §3.2.                                                                                                                                                                                                                                                                   |
| PL E3                                                                            | **Changed:** `versionSlotDeleted` settles with no lock, then reclaims under a `deleting` tombstone inserted only for the locked phase (or stops if the id was republished), so it is never dropped as dead, still excludes a republish, and adds no wait on the settle. |
| PL E2, E4, E5 (dropped)                                                          | Stay dropped.                                                                                                                                                                                                                                                           |
| DM C-1                                                                           | Composite 4.                                                                                                                                                                                                                                                            |
| DM C-2                                                                           | Composite 5.                                                                                                                                                                                                                                                            |
| DM C-3                                                                           | Composite 8.                                                                                                                                                                                                                                                            |
| DM C-4 host bind                                                                 | Composite 9 (merged with HO §3.4's transitions).                                                                                                                                                                                                                        |
| HO §3.4 transitions under package → version lock                                 | **Changed:** composite 9, version slot → tableSet (N2 keeps it so).                                                                                                                                                                                                     |
| DM E1–E4                                                                         | E1 and E3 kept; E2 and E4 dropped (read-your-writes; the abort stays in composite 2).                                                                                                                                                                                   |
| RS cleanup events (`recordDiscarded`, …)                                         | `VersionSlotEvent`s (§1.5), distinct from after-release events.                                                                                                                                                                                                         |
| RS `VersionPhase` table                                                          | §1.5: `deleted` replaced by `life`; `register` only on a new object; `boundOut` folded into `evicted(bind_failed)`; `detached` and `restoreNotLoaded` added; a cause-less evict keeps the last cause, as the code does.                                                 |

### A.4 Phases

| Source                                    | Disposition                                                                                                                                      |
| ----------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------ |
| HO P0                                     | P0 (owner matrix)                                                                                                                                |
| HO P1                                     | H1, in P3; its disagreement case in P3-B                                                                                                         |
| HO P2                                     | H2, in P3                                                                                                                                        |
| HO P3                                     | H3                                                                                                                                               |
| HO P4                                     | H4                                                                                                                                               |
| HO P5                                     | H5                                                                                                                                               |
| HO P6                                     | H6                                                                                                                                               |
| RS 0a, 0b                                 | P0                                                                                                                                               |
| RS 1a, 1b                                 | P1                                                                                                                                               |
| RS 1c                                     | P1b (after delta-planner D2; out of `run/` during 0.27.0 development)                                                                            |
| RS 2a                                     | P1 (`VersionSlotKey` codec)                                                                                                                      |
| RS 2b                                     | P3 (fields, not a registry)                                                                                                                      |
| RS 2c                                     | P3-B                                                                                                                                             |
| RS 2d                                     | P3                                                                                                                                               |
| RS 3 (inputs)                             | P7                                                                                                                                               |
| RS 4 (connections, plan refresh)          | P7                                                                                                                                               |
| RS 5a, 5b, 5c                             | P6                                                                                                                                               |
| RS 6 (installer)                          | P7                                                                                                                                               |
| RS 7 (status)                             | P7                                                                                                                                               |
| RS 8 (ports)                              | P7                                                                                                                                               |
| RS P (`package.ts`)                       | P7                                                                                                                                               |
| RS PR groups R1–R6                        | §5.4                                                                                                                                             |
| LK phase 0                                | P0 (hashed-name golden; edge recorder dropped with production checks; the observed graph is LOCKS §2.6)                                          |
| LK phase 1 registry                       | P2a (`versionSlotFiles` kept until P2c)                                                                                                          |
| LK phase 2 operation rules                | §3.1 and P2a/P4                                                                                                                                  |
| LK phase 3 host fence                     | D3, in P9                                                                                                                                        |
| DM P0, P1, P4, P5                         | P0, P1, P4, P5                                                                                                                                   |
| DM P2 locks follow aggregates             | P2a, P2b                                                                                                                                         |
| DM P3 version slot owns binding and owner | P3 (owner), P6 (binding move)                                                                                                                    |
| DM P2's L3′ fold                          | P2c                                                                                                                                              |
| DM P6 ConnectionHandle, DuckDBFiles       | P8                                                                                                                                               |
| DM P7 after K-E and D2                    | P9                                                                                                                                               |
| PL P0–P9, P3-B                            | §5.2. Changed: P1 split into P1 and P1b; P2a no longer folds L3′ (P2c, B); P4 keeps `leafKey` claims; P3-B split into a fix (i) and two B items. |
| PL F1–F16, R1–R3                          | §5.1; F11 removed (#2600); F5 covers both reclaim entry points; F1 is #2611's mechanism (decided, C1)                                            |

---

## Appendix B. How we got here

The host-ownership, runtime-split and locking designs were written in parallel, each from its own slice of the
architecture review (versions, cross-cutting concerns, lifecycle), before any unifying domain
model existed. Each therefore modelled the same per-version state, ownership fact and locks from its own angle,
with its own IDs. The domain-model and locks review then built that model and absorbed the three
designs into one plan, and the maintainer's decisions of 2026-12-15 settled most of the overlaps. This document folds the
plan and the three designs into one, and leaves the evidence where it was.

---

## Appendix C. Layers: the core-eligible files, the layer order and `UPWARD_EDGES` (proposal, Q5)

Status: a proposal for review before P1L; nothing here is built. Counts are over the production sources at P1's
head (859 files, P1's two new leaves included), parsed as `src/module_graph.spec.ts` parses them, value and
type-only imports together (RS-D8).

### C.1 Core-eligible files

**Rule used.** A flat `service/*.ts` file is core-eligible when every import it makes reaches a core-eligible file,
`service/materialization/domain/`, a root file that is not an entry point, `settings/` or `storage/` (a fixpoint).
R13 as first written allowed only core, `materialization/domain` and root leaves; the seven files marked † reach
`settings/` or `storage/` directly. **Decided (Q7):** core may import `settings`; `storage` goes behind an interface
in P1L. Of the seven, only `resolve_environment` reads `storage/` (`ResourceRepository`); all seven are in the
connections group, which moves in P7 (Q8).

111 flat files qualify. Moving one into `service/core/` buys something only when a subdirectory imports it, which 55
do (§4.3 counted about 23 under a narrower reading). By kind:

| Group                                        | Files                                                                                                                                                                                                                                                                                                                                                                                    | Proposal                                                                                                                                                                                                            |
| -------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Malloy text and identity (12)                | `malloy_lexer_core`, `malloy_text`, `query_text`, `quoting`, `view_call`, `old_key_forms`, `overlay_key`, `source_identity`, `variant_copy`, `reserved_catalog_names`, `bounded_sql`, `single_select`                                                                                                                                                                                    | `service/core/`                                                                                                                                                                                                     |
| Annotation reading (11)                      | `annotations`, `annotation_facts`, `annotation_reader`, `column_note`, `composite_row_filter`, `filter`, `index_note`, `motly`, `authorize_grammar`, `authorize_lock`, `authorize_routes`                                                                                                                                                                                                | `service/core/`                                                                                                                                                                                                     |
| Package facts and process (4)                | `package_manifest`, `package_revision`, `background_work`, `event_loop_yield`                                                                                                                                                                                                                                                                                                            | `service/core/`                                                                                                                                                                                                     |
| DuckDB instance (10)                         | `duckdb_fatal`, `duckdb_hard_close`, `duckdb_instance_caps`, `duckdb_instance_sharing`, `duckdb_lockdown`, `duckdb_open_transaction`, `duckdb_session_setup`, `duckdb_spill`, `duckdb_statement_gate`†, `ducklake_catalog_unavailable`                                                                                                                                                   | `storage/duckdb/`, as §4.3 already proposes for `duckdb_fatal`; P8's `duckdbFiles` registry lives beside them                                                                                                       |
| Connections, credentials, introspection (18) | `azure_introspection`, `cloud_storage_secret`, `connection_digest_peers`, `connection_public_view`, `connection_type`, `gcp_impersonation`, `gcs_s3_utils`, `google_credentials`†, `introspection_helpers`, `introspection_sql`, `managed_catalog_scope`, `postgres_conninfo`†, `proxy`†, `query_metadata`†, `query_router`, `resolve_environment`†, `statement_cancel`, `storage_read`† | not core: a connections subdomain (`service/connections/`), which P7's `ConnectionSet` and P8's `ConnectionHandle` would also live in. **Decided (Q8):** it moves in P7, not P1L; the directory's name goes with P7 |

The 56 eligible files that no subdirectory imports stay flat until a phase gives them a home (P1's
`registry_keys.ts` and `package_node.ts` among them; `package_node.ts` goes to `service/environment/` with P2a).

**One edge from core.** These flat files are blocked by a single import, so a small move frees them (the back edges
§4.3 calls cheap, now counted): `identity.ts` ← `versions/version_service` (`LATEST_VERSION_ALIAS`,
`requestedVersionId`); `package_load_deadline.ts` ← `sessions/scope`; `simulation.ts` ← `dialects/publisher`;
`same_catalog_tables.ts` ← `dialects/ducklake_catalog`; `bigquery_table_get.ts` ← `dialects/types`; `surface_view.ts`
← `governance/ir/compiled_model`; `authorize.ts` and `caller_joins.ts` ← `governance/ir/prepared_query`;
`build_statement.ts` ← `governance/governed_runnable`; `model_annotation_findings.ts` ← `annotation_near_miss`. The
`governance/` ones are not back edges to cut: they show that `governance/` belongs below the files that read it
(C.2).

### C.2 Layer order

§4.3's order, top to bottom, with two changes the counts support:

1. adapters (`controller/`, `mcp/`, `routes/`, `runtime/`, `usecases/`, `logs-package/`, `malloy_behaviour/`, and the
   root entry points `server.ts`, `server-old.ts`, `main_server.ts`, `admin_server.ts`, `app_services.ts`, `check.ts`,
   `load_and_exit.ts`, `instrumentation.ts`)
2. `retrieval/`
3. `service/environment` and the Server root (`environment.ts`, `environment_store.ts`)
4. flat orchestrators (the other flat `service/` files)
5. `service/package` (`package.ts`, `package_load_deadline.ts`, `package_load_gates.ts`)
6. **`package_load/` (moved up)**: it imports 33 subdomain files and subdomains import it 3 times; under §4.3's order
   (below the subdomains) those 33 are upward edges
7. subdomains (every `service/*/` directory except those below)
8. **the model layer (new, `service/model/`, Q8)**: `service/governance/**` and the flat files whose subdomain imports are only
   `governance/` reads of a compiled model: `access_record`, `authorize`, `bigquery_table_get`, `build_statement`,
   `caller_joins`, `classification`, `classification_findings`, `compile_facts`, `filter_binding_guard`,
   `gate_classification`, `given`, `identity`, `model_annotation_findings`, `model_policy`, `model_runtime`,
   `probe_compiler`, `same_catalog_tables`, `simulation`, `surface_view`. Under §4.3's order most of the 118
   subdomain → orchestrator edges, the bulk of the directory SCC, land on these files; with them moved, 19 remain
9. `service/core` with `service/materialization/domain`
10. `storage/`
11. `settings/`
12. root leaves (every other root file: `logger.ts`, `errors.ts`, `error_code.ts`, `utils.ts`, `config.ts`, the
    metrics files, …)

Upward edges under each order, with C.1's core: §4.3's order as written, 225; with `package_load/` moved up, 195;
with the model layer too, **100**. Moving `settings/` below the root leaves would save
3 more and is not proposed: `settings` imports the root leaves 6 times, they import it 9.

**Open questions for the review.** (a) _Decided (Q8):_ the model layer is `service/model/`. It sits beside today's
flat `service/model.ts`, an orchestrator, which resolves first for `./model`; that file needs a new name or an
explicit `./model/index` in the move. (b) The 19 model
files still import upward 11 times into subdomains (`compile_facts` → `entities/`, `extracts/`; `model_runtime` →
`deprecated/`, `extracts/`; `access_record` → `logs/`; …): listed, not cut. (c) The root leaves import upward 32
times (`errors.ts` → `service/inputs/binding_check`, `materialization_metrics.ts` → `materialization/domain`, `config.ts`
→ `retrieval/`, …); the metrics files may belong with their subdomains rather than at the root.

### C.3 `UPWARD_EDGES` (the proposed exact, shrink-only list)

Under C.2's order, with C.1's core: 100 file edges, grouped by layer pair. `module_graph.spec.ts` would hold them as
a list that fails when an entry is no longer an upward edge (stale) and when an upward edge is missing.

```text
# subdomains → orchestrators (19)
service/deprecated/lints.ts → service/model.ts
service/logs/builtin_environment.ts → service/connection_config.ts
service/materialization/binding_lifecycle.ts → service/model.ts
service/materialization/host.ts → service/model.ts
service/materialization/package_materialization.ts → service/model.ts
service/materialization/package_warnings.ts → service/model.ts
service/materialization/run/build_upstreams.ts → service/model.ts
service/materialization/run/materialization_build_session.ts → service/connection.ts
service/materialization/run/materialization_build_session.ts → service/connection_config.ts
service/materialization/run/materialization_service.ts → service/model.ts
service/materialization/run/reclaimer.ts → service/model.ts
service/materialization/run/run_instructions.ts → service/connection_config.ts
service/materialization/run/storage_admin.ts → service/connection.ts
service/materialization/run/storage_admin.ts → service/connection_config.ts
service/materialization/run/storage_table_load.ts → service/connection.ts
service/materialization/run/table_site.ts → service/model.ts
service/materialization/serve_verdicts.ts → service/model.ts
service/materialization/simulation_facts.ts → service/db_utils.ts
service/package_sources/git_source.ts → service/db_utils.ts
# model → subdomains (11)
service/access_record.ts → service/logs/events.ts
service/access_record.ts → service/logs/query_event.ts
service/bigquery_table_get.ts → service/dialects/types.ts
service/compile_facts.ts → service/entities/dim_index_entity_id.ts
service/compile_facts.ts → service/extracts/storage_rewrite.ts
service/identity.ts → service/versions/version_service.ts
service/model_policy.ts → service/materialization/serve/query_path.ts
service/model_runtime.ts → service/deprecated/malloynb.ts
service/model_runtime.ts → service/extracts/extract_rerooter.ts
service/same_catalog_tables.ts → service/dialects/ducklake_catalog.ts
service/simulation.ts → service/dialects/publisher.ts
# root leaves → core (11)
authorize_metrics.ts → service/authorize_routes.ts
authorize_metrics.ts → service/inherited_filter_reasons.ts
errors.ts → service/inherited_filter_reasons.ts
materialization_metrics.ts → service/materialization/domain/column_contract.ts
materialization_metrics.ts → service/materialization/domain/omitted_sources.ts
materialization_metrics.ts → service/materialization/domain/plan_diagnostic.ts
materialization_metrics.ts → service/materialization/domain/source_decline.ts
materialization_metrics.ts → service/materialization/domain/vocabulary.ts
query_timeout.ts → service/statement_cancel.ts
transient_database_errors.ts → service/duckdb_fatal.ts
transient_database_errors.ts → service/materialization/domain/types.ts
# root leaves → settings (9)
authorize_bypass_header.ts → settings/index.ts
cli_args.ts → settings/reference.ts
config.ts → settings/index.ts
errors.ts → settings/errors.ts
logger.ts → settings/index.ts
mcp_config.ts → settings/index.ts
query_request_timeout.ts → settings/index.ts
server_apis.ts → settings/index.ts
test_seam.ts → settings/external.ts
# package → orchestrators (8)
service/package.ts → service/classification_report.ts
service/package.ts → service/classification_summary.ts
service/package.ts → service/connection_config.ts
service/package.ts → service/filter_note_warnings.ts
service/package.ts → service/join_bypass.ts
service/package.ts → service/model.ts
service/package.ts → service/report_manifest.ts
service/package_load_gates.ts → service/classification_report.ts
# subdomains → package (7)
service/entities/test_support.ts → service/package.ts
service/extracts/describe_extract.ts → service/package_load_deadline.ts
service/materialization/run/database_column_read.ts → service/package_load_deadline.ts
service/materialization/run/upstream_schema_read.ts → service/package_load_deadline.ts
service/versions/version_cache.ts → service/package_load_deadline.ts
service/versions/version_service.ts → service/package_load_deadline.ts
service/versions/version_store.ts → service/package_load_deadline.ts
# root leaves → subdomains (5)
errors.ts → service/inputs/binding_check.ts
legacy_package_name.ts → service/versions/semver.ts
legacy_package_name.ts → service/versions/version_service.ts
query_timeout.ts → service/sessions/scope.ts
route_params.ts → service/versions/version_service.ts
# storage → core (5)
storage/DatabaseInterface.ts → service/materialization/domain/types.ts
storage/DatabaseInterface.ts → service/materialization/domain/watermark.ts
storage/duckdb/DuckDBConnection.ts → service/duckdb_fatal.ts
storage/duckdb/IncrementalLedgerRepository.ts → service/materialization/domain/watermark.ts
storage/duckdb/MaterializationRepository.ts → service/materialization/domain/types.ts
# model → orchestrators (3)
service/access_record.ts → service/workload_shape.ts
service/model_annotation_findings.ts → service/annotation_near_miss.ts
service/model_runtime.ts → service/model_notebook_cell.ts
# package_load → orchestrators (3)
package_load/package_load_worker.ts → service/model_info.ts
package_load/package_load_worker.ts → service/model_load_checks.ts
package_load/package_load_worker.ts → service/model_notebook_cell.ts
# root leaves → retrieval (3)
config.ts → retrieval/config.ts
config.ts → retrieval/llm/openai_compatible.ts
config.ts → retrieval/llm/types.ts
# subdomains → package_load (3)
service/materialization/package_materialization.ts → package_load/package_load_pool.ts
service/materialization/plan_lifecycle.ts → package_load/package_load_pool.ts
service/materialization/plan_lifecycle.ts → package_load/unreturned_plan_findings.ts
# orchestrators → environment (2)
service/environment_ports.ts → service/environment.ts
service/run_model_query.ts → service/environment.ts
# root leaves → model (2)
authorize_metrics.ts → service/authorize.ts
route_params.ts → service/identity.ts
# settings → retrieval (2)
settings/registry/retrieval.ts → retrieval/defaults.ts
settings/registry/retrieval.ts → retrieval/llm/provider_names.ts
# model → package_load (1)
service/model_runtime.ts → package_load/notebook_cell_wire.ts
# package_load → package (1)
package_load/package_load_pool.ts → service/package_load_deadline.ts
# retrieval → adapters (1)
retrieval/search/values.ts → usecases/query.ts
# root leaves → adapters (1)
health.ts → instrumentation.ts
# root leaves → orchestrators (1)
package_state_metrics.ts → service/environment_ports.ts
# settings → subdomains (1)
settings/registry/sessions.ts → service/sessions/timeouts.ts
# subdomains → environment (1)
service/logs/builtin_environment.ts → service/environment.ts
```

## Appendix D. The version rules' object across a row-id change (Q4)

Status: a proposal, decided (Q6) for P2a; not built. The P0 spec it cites is on the unmerged P0 branch.

**What happens today.** `Environment.bindVersions` keeps its `VersionService` when called
again with the same environment row id, and builds a new one when the id differs; P0 (unmerged) pins that
(`domain_registries_characterize.spec.ts`, "the version rules' object"). The id differs only when a live
`Environment` writes its rows again (`writeEnvironmentRows` → `bindEnvironmentRow` → `addEnvironmentMetadata`) after
its catalog row has gone, so a new row is minted: on a reload or load of an environment whose row was deleted under
it (by another process sharing a Postgres catalog, or a restored `publisher.db`). No in-process path was found that
reaches it: an environment DELETE takes the object out of the registry before deleting the row, and the release of
the built-in `logs` row runs before the configured environment is added. Every such sync runs under the
environment's L0 (F8).

What the new object drops, and what that does in the window where the old one is still referenced (any request that
read `getVersionService()` before the rebind keeps the old object):

| State on `VersionService`                                                                               | Keyed by                                      | On a new row id today                                                                                                                                                                                  | Proposal                                                                                                                                                                                    |
| ------------------------------------------------------------------------------------------------------- | --------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `versionLocks` (L3), `filesLocks` (L3′)                                                                 | folded package, version spelling key          | new, empty maps: a request on the old object and one on the new do not exclude each other, though both write the same version folders (`VersionStore` is keyed by the environment's path, not its row) | **keep**: the version identity has not changed                                                                                                                                              |
| `cache` (compiled copies)                                                                               | package, version                              | a new, empty cache; the old copies are never released (their connections and memory leak) and keep answering requests that hold the old object                                                         | **release** them through the cache's own evict path, as `unloadVersionForMemory` does, so their connections drain rather than leak; the new row names no version, so none is served from it |
| `pendingRebinds`                                                                                        | `package@version`                             | lost: the new object's `registeredVersions` misses a manifest a bind is replacing, so a reclaim in that window may drop a table only the previous manifest names                                       | **keep**                                                                                                                                                                                    |
| `publishesInFlight`, `versionsPublishing`, `packagesToRemove`                                           | package, `package@version`                    | lost: `/status` stops reporting the in-flight publish, and a package whose last version a racing delete took is not removed                                                                            | **keep**                                                                                                                                                                                    |
| `records`, `latestSeen`, `latestWritten`                                                                | package                                       | lost, which is right: they describe the old row                                                                                                                                                        | **forget** (the rebind's one reset)                                                                                                                                                         |
| `restoreFailedAt`                                                                                       | package, version, content hash (`ContentKey`) | lost: one extra fetch of a missing folder                                                                                                                                                              | **keep**: the content has not changed                                                                                                                                                       |
| `publishedManifests`                                                                                    | `package@folder` (`DirKey`)                   | lost: one extra read                                                                                                                                                                                   | **keep**: the folder has not changed                                                                                                                                                        |
| `environmentId`; the host hooks (`downloaderFor`, `contracts`, `purgeWithPackageRow`, `packageRemoved`) | —                                             | the new object's                                                                                                                                                                                       | **replace in place**                                                                                                                                                                        |

**Proposal.** The `VersionService` is a field of the Environment for the Environment's whole life (K-D2), as the
`versionSlot` registry will be in P2a. `bindVersions` with a different id calls `versionService.rebindRow(environmentId,
hooks)`, under the environment's L0, which replaces the row id and the hooks, forgets the three row-derived memos,
evicts and releases the cached copies, and keeps the rest (Q6). `Environment.boundEnvironmentId` and `contractStore` change
with it. A request that read the object before the rebind then reads and writes the new row, not the deleted one.

**Why it is not in P1.** Keeping the state attached is the point, and it changes behaviour in the rebind window:
L3 and L3′ now exclude across it, an in-flight publish or bind writes under the new row instead of failing against
the deleted one, and the old copies are released rather than leaked. None of that moves a golden (the window is not
reachable from P0's scenarios), but it is not neutral, so per Q4 it stops here. **Decided (Q6):** it ships with P2a
as a labelled behaviour change, beside the Environment's `life` and the delete protocol. P0's replacement spec changes
in that PR.
