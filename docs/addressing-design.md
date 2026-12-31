<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# One content address for stored tables and extracts (design, for 0.28.0)

> **Recovered 2026-12-17** from the session transcript that wrote rev 11, which was lost with its
> scratchpad on 2026-12-16; the replay matched rev 11's recorded word counts and a kept read. This
> copy moves the flip from 0.27.0 to 0.28.0, names the maintainer by role, and states the
> hosted control plane's behaviour in plain words, without its private source. Revision 13 is the
> design of record; the changelog at the end records each revision.

## Where it stands (2026-12-18)

**Every decision is taken** (the decisions list at the end).

- The flip is a **cold rebuild**. Every stored table rebuilds once, and nothing carries old tables
  across: incrementals reseed in full, and a refuse-declared source refuses its readers until it is
  rebuilt. D13 and D14, which would have carried some across, are not taken (§4.5).
- **The principal is never hashed** (D10).
- One module hashes both kinds of address. The extract scheme is used for both mechanisms, which
  closes row 6 of `docs/binding-unification-design.md`.
- Malloy is pinned for 0.28.0 (D5). 0.28.0 is gated on G1–G3, with a fallback to 0.29.

**The release gates** (§6):

| Gate | What it proves                                                                | State                                                                                                                                                                                             |
| ---- | ----------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| G1   | Release skew cannot refuse an unchanged table (the skew branch)               | **Done.** #2607 (C2, contract release skew), released in 0.26.0                                                                                                                                   |
| G2   | The service team has answered the host questions                              | **Done.** Answered 2026-12-14; see §7, "G2, answered by the service team"                                                                                                                         |
| G3   | Address 2 is complete: the new address is computed beside the old one, unused | **Done.** Address 1 and Address 2 merged together as PR-1, #2757 (`c6c8e8f3a7`, 2026-12-18), without migration 0031. Address 3, the flip, is built on `feat/0280-flip` (at `6c6359deed` or later) |

G4, the control plane's rollback-window hold, applied only if D13 or D14 was taken. It is not a gate,
and the hold is not built.

**The host's rollout items:**

- **Refuse-declared sources and extracts first in the rebuild order: in progress on the host.**
  After an upgrade, the replan pass first takes the versions that hold an extract, or a stored
  source declared `refuse` or `stale_ok`.
- **Builds are not release-gated (D29).** The host's replan-after-upgrade pass rebuilds, once, what
  an old-release worker built during the roll (§4.3).
- **Before the cut (not a gate):** the host's written statement that a rollback from 0.28.0 is a
  second cold rebuild, covering runners and serving workers together.
- After the flip: ordering the rebuild by read volume (the per-connection rebuild caps), and held
  fires.

**A rollback costs a full rebuild.** A rollback from 0.28.0 rebuilds every stored table on every
deployment a second time, cold, and every incremental reseeds again. That cost is accepted (§4.4).

**Placement in 0.28.0** (§6).

- PR-1 (a patch, merged as #2757) carries Address 1 and Address 2, computed and unused.
- PR-3, the flip, carries Address 3 (with D6, D15, D18 and D23) and D6's storage. The storage lands
  with 0.28.0, not in a 0.27.x patch, so a rollback to 0.27.x stays safe.
- PR-5 carries K-E, which sets a stored table's generation to its build, after the flip, never
  before (D27). Generations are numbered per built address (§5).
- DuckDB 2.0.1 ships in 0.30.0, never with the flip, so that rolling back the engine never forces a
  second cold rebuild.

**Not to be confused with** [persist-v2-native-design.md](persist-v2-native-design.md). That doc's G
labels (steps G1 and G4 of the 0.13 cutover, and G3, Credible's GC review) belong to the earlier
persist flip, which shipped in #2085 and #2395, and are unrelated to this design's G1–G3.

**References.** Rev 11's code references are to `origin/main` at `deec2f85b` (line numbers
re-checked at `f48061250`) and to the local skew branch `fix/contract-release-skew`; they are not
re-checked against today's `main`. Revision 12's references say their tree: `origin/main` at
`4bba7f6481`; `feat/0280-address-2` at `dff1353a8e` (Address 1 and 2); `feat/0280-flip` at
`6c6359deed` or later (Address 3, the address-input fixes and D6's storage, on top of Address 2);
`fix/0280-parent-chain-edges` at `75868b59f1` (the parent-chain fix);
`chore/0280-hash-primitives` at `283da1ec0f` (the hash ratchet). Paths are under
`packages/server/src/service/` unless they start with `docs/` or `packages/`. A path starting
`plan/`, `run/`, `serve/` or `domain/` is under `service/materialization/`. A path under
`scratchpad/` names a working file that is not in the repository. New public names are
placeholders: the final names come with the PR (D7).

## 0. The change

**Today.**

- A stored table's address is `makeDigest(connectionDigest, keySQL + table fold + upstream fold)`
  (`materialization/plan/addressing.ts` l.313–357, `computeSourceEntityId`).
  - The digest is the host's `fingerprint`, or the driver's secret-free digest.
  - The upstream fold picks its columns by grepping `keySQL` (`domain/upstream_schemas.ts`
    l.273–295), and folds a type's spelling only for case and spacing.
- An extract's address hashes its Malloy text and its ancestors' text, `into=`, the environment, the
  package, and each read connection's dataset identity (`extracts/extract_name.ts`).

**After.**

- One module hashes both kinds of address. No input is read from emitted SQL or from how a release
  spells a type.
- Extract addresses stay byte-identical.
- Every stored address moves once, at 0.28.0, and each stored table rebuilds once, staggered (§4).
  Nothing is carried across (D13 and D14 are not taken, §4.5): every incremental reseeds in full,
  and every refuse-declared source is dark until rebuilt.
- From then on, a Malloy, driver or catalog-reader release that changes only the shape of the SQL or
  a type's spelling rebuilds nothing.

## 1. Address inputs

### 1.1 Inputs per mechanism

| Input                   | `#(materialize)`                                                                                                                                                                                                                                                                                                                                                                                           | `#(materialize)` on a view or query                                                                                           | `#(rollup)`                                                                        | `#(extract)` (unchanged)                                      |
| ----------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------- | ------------------------------------------------------------- |
| Scheme tag (§2)         | `publisher-stored/1`                                                                                                                                                                                                                                                                                                                                                                                       | same                                                                                                                          | same                                                                               | `publisher-extract/1`                                         |
| Environment and package | yes (D2, required)                                                                                                                                                                                                                                                                                                                                                                                         | yes                                                                                                                           | yes                                                                                | yes                                                           |
| Connection              | the source's: name plus **stored identity** (§1.3)                                                                                                                                                                                                                                                                                                                                                         | the source's                                                                                                                  | the base's                                                                         | `into=` plus each read connection's name and dataset identity |
| Text                    | the declaration body, canonical, without its own name; plus each ancestor's `[name, canonical text]` (extends, joins, `import` renames, named-query heads, an input written in place (D23), `%{}` and `.sql()` text, the `given:` declarations it reads, each resolved from the file that reads it, and those a default reads (D22, D34, D44)); which definition each name stands for, only where two share one (D44); plus the annotation's content keys, canonical: `inline=` (D30)                             | view or query text plus its source's closure; a view an `include:` re-annotates, its source's text plus the view's name (D36) | the canonical parsed annotation, grain and measures (D25), plus the base's closure | query text plus ancestors                                     |
| Table fold              | `name=` where a same-build source names another table (as today)                                                                                                                                                                                                                                                                                                                                           | as today                                                                                                                      | as today                                                                           | n/a                                                           |
| Upstream fold (§1.2)    | columns the compiled source reads, each type spelled by `addressSpelling/1`                                                                                                                                                                                                                                                                                                                                | same                                                                                                                          | same                                                                               | none                                                          |
| Package files           | a file inside an immutable published version: path, size and sha256 from the version's manifest, every file a glob, list or directory read covers, a refused file by its path; every file of the manifest for a `.sql()` or `%{}` read on the sandbox, and the version id for a pattern no entry matches (D31); the version id past the caps or before its manifest is kept; any other file: its path (D6) | same                                                                                                                          | same                                                                               | path, size and sha256                                         |
| Epoch (§2)              | the connection type's, only when not the default; the map starts empty (D26)                                                                                                                                                                                                                                                                                                                               | same                                                                                                                          | same                                                                               | same                                                          |

`#@ persist` is refused in 0.28.0 (PR-4), so a persisted view or query is spelled `#(materialize)`.

**One walk for both kinds (D24).** The text closure is the extract's ancestor walk, lifted into
`extracts/` and shared: `walkAncestry` and `storedDeclarationTexts` (`extracts/extract_scan.ts`
l.2581 and l.3907, on `feat/0280-address-2`). Extract addresses stay byte-identical; the
`extract_name.spec.ts` pins prove it.

**Givens (D22, D34).** A `given:` resolves from the file that reads it, the declaration's or an
ancestor's, through the full import closure, breadth first, the nearest declaration first. A
selective import brings in only the names it selects, each under its local name:
`import { J is K }` reads `J` as that file's `K`, and an import that does not select `K` hides it
(`givenText`, `extracts/extract_scan.ts` l.3967, on `feat/0280-flip`).

**In-place inputs (D23).** A query source whose input is written in place
(`pq is pa extend {…} -> {…}`) is followed to the source it refines through
`SourceMap.queryInputSourceID` (`materialization/text/source_map.ts` l.277, on
`fix/0280-parent-chain-edges`). The walk hashes that source as an ancestor, so a change to `pa`
moves `pq`'s address. The fix moves no address of its own, since today's address hashes the
inlined SQL; it is breaking only because `dependsOn` gains parents. It rides the flip (§6).

**Rollups (D25).** A rollup hashes its parsed annotation in canonical form: its grain dimensions and
its measures' names, each sorted (`text_addresses.ts` l.80–88, on `feat/0280-address-2`), not the
annotation as written. A respelled annotation that declares the same rollup moves nothing.

**`#(materialize)`'s keys (D30).** Every key a stored table's annotation takes has a class, and a
spec fails CI on a key with none (`MATERIALIZE_KEY_CLASSES`, `address/annotation_key_classes.ts`
l.27, and `annotation_key_classes.spec.ts`, on `feat/0280-flip`):

- `content`, folded canonical and parsed: `inline=` (each entry once, sorted; for a pair table with
  more than one inlined path, the block order too), and a rollup's grain (D25). Without it,
  removing `inline=` would serve a pair table as the plain source;
- `placement`, folded only as a table fold: `name=`;
- `non-content`, never hashed: `refresh`, `watermark`, `merge_key`, `lookback`, `freshness`,
  `query_metadata`, and `storage`, which is rewritten to an `#(extract)` keyed by its own address.

**Views an `include:` re-annotates (D36).** A view that a source re-annotates through `include:`
(`source: s2 is s include { #(materialize) public: v }`) but an ancestor declares is addressed from
the re-annotating source's text, whose ancestors hold the view's body, plus the view's name,
`StoredText.inheritedView` (`inheritedViewText`, `materialization/plan/text_addresses.ts` l.296, on
`feat/0280-flip`). A view no text holds stays untextable.

**Untextable fails closed (D21, D33).** A table gets no text address when its declaration's text was
not read, its connection did not resolve, it has no column-reads entry, it reads a `virtual()`
source (which cannot be keyed, D33), the input its compiled query reads is not among its text's
ancestors, a `.sql()` read's output was not recorded, or the columns of an upstream it reads could
not be read (`textAddressesOf`, `materialization/plan/text_addresses.ts` l.348–415, on
`feat/0280-flip`). At the flip an untextable table fails closed: it is refused with its reason, and
is never given an address that could miss an input. A failed upstream read is refused before any
address is computed.

**Not inputs:**

- the Malloy version and the emitted SQL;
- the package version, except D6's version-id fallback: past the caps, or for a version whose file
  manifest is not kept yet (§1.1);
- credentials and the principal (§1.3);
- compute and billing fields;
- annotations that define no content (the incremental rule, freshness, schedule). This keeps
  `incremental_compiler_contract.spec.ts` fact 1.

**Generated text is never hashed.** That covers the `__mat` companion, the pair table's inlined join,
the rollup build source, and the as-of re-root (`publisher-v1.md` C3). Changes to the generators are
covered by §2 and §3.3.

**Invariant.** Build planning calls `getBuildTargets` with no options, so a build reads only the
`given:` defaults in the text, which are hashed. A spec pins this.

**Why package scope is required (D2).** Without it, two packages with the same text would share a
table. That would be wrong whenever their files differ. This drops today's sharing across packages.

**D6: a file inside an immutable published version is hashed by content.** This closes a
regression.

- **Today**, a package's own DuckDB sandbox is opened with `workingDirectory` set to the package
  path (`package.ts` l.593–598, `buildPackageSandbox`; `duckdb_lockdown.ts` l.299–313). For a
  published version, that path is the version's directory (`versions/version_store.ts` l.80,
  `versionPath`).
- The DuckDB digest hashes `digestWorkingDirectory` (`secret_free_digest.ts`, the `duckdb` branch).
  So today every version gets its own stored address for a source that reads a package file.
- **The regression.** The address drops both the version and the digest. With files hashed by path
  only, version 2 with a changed `data/orders.parquet` at the same path would get version 1's
  address, and serve version 1's table. Stored would not equal live.
- **The manifest, for immutable published versions only.**
  - At publish, the version's file manifest is taken: each regular file's path, size and sha256.
    Address 2 takes it in the same read as `contentHash` (`hashPackageTreeWithFiles` and
    `versionFilesOf`, `versions/package_content_hash.ts` l.42 and l.147, on
    `feat/0280-address-2`); from 0.28.0 it is taken over the normalized tree (D16, below). Each
    file's entry, `[path, size, sha256]`, is byte-identical to what the extract's
    `packageFilesIdentity` folds for it (`extracts/extract_binding.ts` l.1079, on `origin/main`).
  - A source that reads a package file folds the manifest's entry for it. A glob, a list or a
    directory read folds **every** file it covers, matched with the extract's `globRe`
    (`selectFiles`, `versions/version_file_hashes.ts` l.32, on `feat/0280-address-2`).
  - **Sandbox reads the walk cannot attribute (D31).** A `.sql()` or `%{}` read on the package's
    DuckDB sandbox can name any file in its SQL, so it folds the version's **whole** manifest, or
    the version id where that is folded (`packageFilesRead`, `materialization/plan/text_addresses.ts`
    l.258, on `feat/0280-flip`). A sandbox pattern that no manifest entry matches still reads
    something (a name the file system folds in case, a glob spelled otherwise), so it folds the
    version id (`stored_address_files.ts` l.121, on `feat/0280-flip`).
  - **A refused file** (one that is not a regular file) is recorded in the manifest by its path,
    with its reason, and folds by its path. A refusal never folds the version id.
  - A version whose files are unchanged still shares its tables with the previous one, which the
    control plane relies on (§1.1a). A changed file moves the address.
  - **Past the caps.** A version whose package files exceed the extract's caps (10,000 files or
    4 GiB, `package_content_hash.ts` l.138–140) folds its **version id** into the address of each
    source that reads a package file, in place of the hashes. That gives up cross-version sharing
    for those sources, never correctness.
- **Where the manifest lives (D6-storage).** A column of the version's row in publisher.db,
  `versions.files`, added by migration 0031
  (`packages/server/src/storage/migrations/0031_version_files.ts`, on `feat/0280-flip`; it ships
  in PR-3). The database records what was published, and the files are held
  to it.
  - A version's files are verified against it each time they are fetched again: at a re-publish of
    an id that already exists, which compares the fetched tree and places files only if the
    version's folder is missing, and at a restore or re-fetch, which place them (`verifyFiles`,
    `versions/version_service.ts` l.3645; `fetchForRestore`, `versions/version_store.ts` l.389;
    both on `feat/0280-flip`). No load re-reads the files.
  - **A mismatch fails closed.** A publish answers `VERSION_CONFLICT`; a restore or re-fetch leaves
    the version missing.
  - **Older versions are backfilled on first verify.** A version published before migration 0031
    has no manifest, and its sources fold its version id. The first time its files are fetched
    again (a re-publish of its id, a restore or a re-fetch), the manifest of the fetched tree,
    normalized (D16), is kept, once.
    - A backfill compares nothing, so it never answers `VERSION_CONFLICT`. Every kept manifest is
      taken after normalization, so none records a link as a file; an entry normalization dropped
      is recorded as refused, by path and reason, and a verification compares like with like.
    - **A backfill moves that version's addresses once**, from its version id to its files' content:
      one more rebuild for each of its sources that reads a package file. A version never
      re-published, restored or re-fetched keeps folding its id, and so never shares tables with
      another version.
  - It lands with 0.28.0, not in a 0.27.x patch, so a rollback to 0.27.x never meets the column.
    Address 2 codes against a storage interface (`VersionFileStore`).
- **Links are normalized at publish (D16).** In staging, after `contentHash` is taken and before
  the version is placed:
  - a link that resolves inside the package becomes a plain file (or directory), a copy of its
    target;
  - a link out of the package, a dangling link, a link loop, or a special file is dropped. The
    manifest records it as refused, by path and reason, and the version's load raises a
    `package-link-dropped` warning naming its path, never its target (`normalizePackageTree`,
    `versions/normalize_package_tree.ts` l.154; `withDropped` and `droppedEntryWarnings`,
    `versions/version_file_hashes.ts` l.29 and l.52; on `feat/0280-flip`);
  - a staged tree that changes while it is being made plain refuses the publish with **409
    `PACKAGE_TREE_CHANGED`**, retryable against the same target (D42);
  - `contentHash` is taken **before** normalizing, so re-publishing a configured package that holds
    a link keeps its hash and never answers `VERSION_CONFLICT`;
  - the manifest is taken **after**, so it sees plain files only, and its verification runs over
    the normalized tree. `placeableTree` (`versions/version_store.ts` l.134, on `feat/0280-flip`)
    does both, in that order, for a publish and for a versioned dry run alike: a dry run of a
    version folds its files by content, as its load and runs do (D41);
  - a version placed before 0.28.0 keeps its links on disk until a restore or re-fetch places its
    files again. **R13's residual:** before any backfill, a read through a link out of its package
    folds the version id. A re-publish of its id backfills the normalized manifest but places no
    files, so from then until a restore or re-fetch re-places the version, the link still serves
    and the read folds only its path. On a server that keeps the version placed, that can last
    indefinitely.
- **Unversioned, watch-mode and local-directory packages keep path hashing.** Their files are mutable
  and may be large. A data change there is freshness's job, as it is for any stored source over
  changing data. Path hashing loses nothing there, because such a package has one live copy and no
  second version to confuse it with.
- **Files outside the package** (an environment file, a URL) keep path hashing everywhere.
- **Specs:**
  - two published versions with one data file changed get different addresses;
  - two with identical files get the same address;
  - a glob read over a changed file moves the address;
  - a refused file folds its path, not the version id;
  - a version past the caps folds its version id;
  - a file changed on disk after publish fails its restore;
  - a version with no manifest is backfilled on its first verify;
  - an in-package link is placed as a plain file, a dangling or outside link is dropped with a
    warning, and `contentHash` is unchanged by either;
  - a watch-mode package hashes paths.

### 1.1a Hard constraints from the control plane (G2, 2026-12-14)

Source: the service team's G2 answers. Each constraint holds,
and Address 2 adds a spec for each.

- **Shape.** A stored `sourceEntityId` stays 64 lowercase hex characters, `^[0-9a-f]{64}$`: the
  sha256 of the preimage, in hex (the control plane checks this shape when it
  retires anchors). Extract addresses stay `^[a-z0-9_]+__x[0-9a-f]{16}$`, and are byte-identical.
  Both fit varchar(255). The control plane's own parsing of stored addresses is unaffected, since
  the alphabet does not change.
- **No version.** The package version is not an input (§1.1), so one source's address is equal
  across versions of a package. The exceptions are D6's two version-id folds, past the caps and
  before a version's manifest is kept, which give up sharing for the sources that read a package
  file. The control plane relies on this to share stored tables across
  versions, in a shared scope. Its fold of a shared address, and Publisher's own
  `foldSharedAddressFreshness` (`build_plan.ts` l.1980, l.2596), keep working. A spec builds two
  versions of one package and asserts each source's address is equal between them.
- **Sharing across packages.** Nothing on the control plane relies on it, so D2 costs nothing.
- **`Connection.fingerprint` is environment-wide today.** The control plane stamps every connection
  with one fingerprint over the whole connection set: each connection's name plus its data locator,
  with no credentials or role. Publisher uses it verbatim as each
  connection's digest (`connection.ts` l.1756–1767, `applyConnectionFingerprint`).
  - **So today, on Credible, any connection change moves every stored address in the environment.**
    Adding, renaming or removing any connection, or editing any one's database, schema or host,
    rebuilds every stored table and reseeds every incremental there.
  - **Per-connection identity is a hard requirement for 0.28.0's address.**
  - **The address no longer reads the fingerprint.** The stored identity classes it as `metadata`
    (§1.3), and is derived per connection from that connection's own non-secret configuration.
  - **Publisher still reads the fingerprint**, unchanged, for one purpose: in
    `applyConnectionFingerprint` it becomes the connection digest that Malloy's BuildID (the compiler
    key) hashes.
    - So the compiler key still moves on any environment connection edit. That costs no rebuild: the
      compiler key is recomputed at each load, and the entry is filed under it from the address
      (`manifestForCompiler`).
  - **The D3 `digest:` fallback must not use it.** It uses the driver's secret-free digest
    (`secretFreeDigest`) with the fingerprint ignored. Otherwise a D3 source would inherit the
    environment-wide churn.
    - **Where the driver digest comes from (D20).** It is captured once, in
      `applyConnectionFingerprint`, before the fingerprint replaces `getDigest`
      (`recordDriverDigest`, called at `connection.ts` l.1766 and defined at
      `secret_free_digest.ts` l.298, on `feat/0280-address-2`; the function is at
      `connection.ts` l.1764 on `origin/main`). The stored identity reads that capture.
    - A connection edit builds new connection instances, each captured afresh, so the capture
      cannot go stale.
  - **Service gap:** the control plane does not replan after a connection edit. Under 0.28, a
    connection edit moves only that connection's addresses, so a replan is cheap and should be
    added. Today it is skipped.
  - **D15 (taken: option a): who supplies the per-connection identity.**
    - (a) **Publisher derives it** from the connection's own non-secret configuration, through the
      six classes of §1.3. This works in OSS with no host. **Taken.**
    - (b) **The host sends a per-connection fingerprint**, and Publisher uses it as that connection's
      identity, verbatim, in place of (a). Under (b) the host fingerprint is the address input, not
      `metadata`.

    Under (a), `fingerprint` is classed `metadata` and ignored by the address. The host sends nothing
    new and has nothing to keep in step.

  - **Frozen normalisation: `storedIdentity/1`** (name comes with the PR). The way values are
    normalised is versioned, like `addressSpelling/1`. That covers key order, string case, URL
    canonical form, default dropping and number formatting. A change is a new version, and so an
    epoch bump.
    - `storedIdentity/1`, without the connection's name, is the warehouse identity
      server-domain's `TableLocation` keys on (SD-B5 step 2).
    - Golden identities per connection type are checked in, one fixture per type with a
      representative configuration. A change in output fails CI.
  - **Unknown runtime keys** a host sends on a connection, ones the OpenAPI schema does not define,
    are **dropped and logged** once per key (`M_UNKNOWN_CONNECTION_KEY`, name with the PR). They are
    never hashed. A new host field therefore cannot move addresses. Classifying it (§1.3) is what
    brings it in.
  - **The new stored identity is deterministic and principal-free.** It is a canonical JSON of the
    classified fields: keys sorted, defaults dropped, `principal`, `secret`, `cost` and `metadata`
    left out. A spec asserts that the same configuration yields the same identity across processes
    and key orders, and that changing a `principal` field leaves it unchanged.

### 1.2 The upstream fold, without SQL

The fold still catches an upstream column retyped under unchanged text.

**An upstream column retyped in the warehouse moves the address, on purpose.** This is today's
behaviour (`plan/addressing.ts` l.331–348, the upstream fold), and it is kept.

- A retyped column changes what the build writes even though the text and SQL do not, so the table
  rebuilds.
- Hosts see it as a new address and a new table. Incrementals reseed.
- From 0.30.0 this holds for a new version, and for a package that is not versioned. A published
  version folds the types its input contract holds, so its addresses do not move while it is
  served. Before each incremental refresh the run compares the live types, in this same fold, with
  those the table's last full build recorded (`LedgerEntry.upstreamTypes`), and rebuilds in full
  when they differ.
- `addressSpelling/1` stops a mere respelling of the same type (`TIMESTAMPTZ` against
  `TIMESTAMP WITH TIME ZONE`) from counting as a retype.
- A column added or dropped beside the columns the source reads moves nothing. A table-shaped
  stored source reads every column of its table, since a build of it stores every field, so a
  column added to that table does move its address, correctly. "Beside" applies to query-shaped
  sources and the sources they read.

**Columns.** The fold covers each upstream table's columns that the compiled source reads.

- These come from `sourceColumnReads(source)`. It is new code: today `column_reads.ts` works per
  model, and `source_reads.ts` gives tables, not columns. It reuses `column_reads`'s walk
  (`expandedFieldUsage`, `activeJoins`), restricted to one source.
- Where the walk cannot attribute a table, it folds every column. For a `.sql()` read, it folds the
  read's whole output schema. That is a new fold input, introduced at the flip.
- **A `.sql()` read's types (D19)** come from the compiled struct's fields, never from a query
  against the warehouse: each column's `rawType` where Malloy kept the warehouse's own, else its
  Malloy type, spelled through `addressSpelling/1` in the read's dialect (`sqlOutputOf`,
  `materialization/plan/text_addresses.ts` l.129, on `feat/0280-address-2`).
- Field usage is computed by Malloy. So the fold is free of the SQL, but not of Malloy: a Malloy
  release that refines field usage moves the address. The `addresses.v0.28.0.json` fixture (§3.4)
  catches that. It is handled as an epoch bump.

**Types.** Each type is spelled through `addressSpelling/1`: a frozen, self-contained copy of
`releaseSpelling` (`materialization/domain/native_synonyms.ts`, on `origin/main` since #2607), taken
together with the `spelledType` it calls.

- Contracts keep extending `releaseSpelling` freely: it is the tolerance a live comparison of a
  recorded type with today's uses, never an input to a hash (§5).
- The address copy changes only by a deliberate rebuild bump (§2).
- `address_spelling.spec.ts` pins its output
  (`packages/server/tests/goldens/address/address_spelling.json`), and an agreement spec fails CI
  when `addressSpelling/1` and `releaseSpelling` with `spelledType` disagree on any skew fixture
  type, so a divergence is a deliberate bump, never drift.

### 1.3 Stored identity

Stored identity is deny-by-default over the connection's type and its configuration. Every
`Connection` field in the OpenAPI schema, for each type, falls into exactly one class. A spec fails
CI when a new field has no class.

| Class       | Hashed?         | Examples                                                                                                                                                                                                           |
| ----------- | --------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `identity`  | yes             | host, port, database, account, project, catalog, schema; connection-string query parameters such as `search_path`, minus secret parameters; a BigQuery billing project when it differs from the data project (D32) |
| `session`   | yes             | a field that changes how the session resolves a name: a managed DuckLake connection's `managed`, which sets `search_path` (D32)                                                                                    |
| `principal` | **never** (D10) | user, role, impersonated service account, auth client                                                                                                                                                              |
| `cost`      | never           | warehouse, HTTP path, `sessionLimit`, `buildStatementTimeoutMs`, `pooler`, pool sizes and timeouts                                                                                                                 |
| `metadata`  | never           | `configEtag`, `fingerprint`, `targetTag`, `resource`, `withheldFields`, `queryMetadata`                                                                                                                            |
| `secret`    | never           | passwords, keys, tokens, `setupSQL` (a known gap, as today)                                                                                                                                                        |

- **Session settings a driver pins are not configuration.** Snowflake's `TIMEZONE` and
  `WEEK_START`, and UTC on Postgres, Databricks, MySQL, DuckDB and Trino, are set by the drivers
  themselves; no connection field carries them. A change to a pin is an epoch bump (§2).
- **BigQuery's billing project (D32)** decides where an unqualified two-part `dataset.table`
  resolves, so it is `identity` when it differs from the data project (`defaultProjectId`, else the
  key's `project_id`), and dropped when equal (`billingProjectId`,
  `address/connection_classes.ts` l.62; `rewrite`, `address/stored_identity.ts` l.280; on
  `feat/0280-flip`).
- **A managed DuckLake connection's `managed` (D32)** sets the session's `search_path`, so it is
  `session` (`address/connection_classes.ts` l.264, on `feat/0280-flip`).
- **Postgres (D35).** A connection string is read as node-postgres reads it: parsed by its own
  parser, `pg-connection-string`, its fields over the explicit ones, then node-postgres's defaults
  (host `localhost`, port 5432), never the host's `PG*` variables (`nodePostgresTarget`,
  `address/stored_identity.ts` l.486, on `origin/main`, shipped in #2757). A keyword/value
  string, a socket path, or a URI that names no database has no target, so the connection
  identifies by its driver's digest (D3). A string a DuckDB attach or a DuckLake catalog names is read as libpq reads it.
- A field is hashed only when it differs from its default. The table of defaults is frozen and
  versioned on its own (`connectionDefaults/1`), so a release that adds an option with a default
  moves nothing.
- Stored identity is a separate function from extract identity. Extract identity drops the whole
  query string, and stays unchanged.
- D3: a connection with no identity at all keeps today's secret-free digest, tagged `digest:`. That
  is the driver's own digest, never the host fingerprint (§1.1a). That
  covers BigQuery under application default credentials with no project, DuckDB or Databricks with
  `setupSQL`, MotherDuck, and a Postgres string with no network target or no database (D35).
  - That digest hashes `user` on some drivers. So on a `digest:` connection, a principal change can
    still move the address and rebuild. This over-invalidates, which is harmless, and it is the one
    exception to "the principal is never hashed".

**Operator constraint (D10): one stored table serves every principal on a connection.** The
principal is not in the address, so:

- **Different rows per principal.** A connection whose principals see different rows or values must
  not use stored tables. That covers Snowflake row access and masking policies, Postgres row-level
  security, and BigQuery authorized views. The alternative is one connection per visibility class:
  connections are separate identities, so their tables never meet.
- **The first build decides.** A stored table holds what the principal that built it could see, and
  every principal on that connection is served that table.
- **Name resolution.** An unqualified `conn.table('orders')` resolves through the principal's
  `search_path` or default namespace. The table it built from is fixed at build time, and does not
  follow a later principal change. Use fully qualified names where principals differ.
- **Rotation.** In exchange, rotating a principal never rebuilds anything. That includes Vault
  dynamic users and per-lease service users.
- **Where it is stated.** This text goes into all of these:
  - `docs/materialization.md` and `docs/connections.md`;
  - `docs/security-posture.md`;
  - `docs/row-level-access.md` and `docs/authorize.md`, where someone using warehouse row-level
    security reads;
  - the `RELEASE_NOTES.md` section;
  - the 0.28 upgrade guide;
  - the OpenAPI descriptions of the `principal`-class fields, so the Console's connection editor
    shows it.
- **Guard (taken, as a warning only).** Record a fingerprint of the building principal on each manifest
  entry, outside the address. When the connection's current principal differs from the builder's,
  raise a package warning, `stored-built-by-other-principal` (the name comes with the PR). The
  warning rebuilds nothing and refuses nothing. It makes a silent constraint visible at the moment
  it matters.
- **A change from today.** Today's digest hashes `user` on Postgres, MySQL and Trino, so a user
  change rebuilds today and will not after 0.28.
- **Credible today (the service team's answer to G2 question 6, 2026-12-14).** No Credible
  connection runs as the end user. Every warehouse credential is fixed on the connection: a BigQuery
  service account or fixed impersonated account, a Databricks PAT or M2M OAuth, a stored token or
  password. So D10 holds for Credible as deployed. A future connection kind that runs as the viewer
  (OAuth pass-through, per-request impersonation) must refuse stored tables, or the constraint is
  broken by construction.

### 1.4 Givens and caller-dependent values: no build depends on a caller

Raised by the service team. The question is whether a stored table's built SQL can depend on a given
(`$GROUPS` and similar are ordinary givens). If it could, a table built for one caller could be
served to another.

**What origin/main does** (at `06f491099`, paths under `packages/server/src/service/materialization/plan/`):

- **The plan supplies no caller values.** Build targets are taken with no givens
  (`build_plan.ts` l.760, l.926, l.1243, through `buildTargetsOf`, `../../build_statement.ts`
  l.95). Only a given's text default could reach a build. Every case where it would is refused or
  narrowed, as below.
- **Refused when the build substitutes a given.**
  - Malloy marks such a build target `readsGivens`. `withoutGivenReadingTargets`
    (`build_plan.ts` l.639–656) drops it, and refuses each of its sources. It runs for rollups
    (l.925) and for persisted views and queries (l.1242). The warnings: rollups at l.900–933, views
    and queries at l.1179–1259.
  - Independently, the eligibility gate refuses a source with `reads_given` when
    `buildSubstitutesAGiven` (`persist_dynamic_terms.ts` l.107) finds a given in the persisted
    query, or anywhere but the read-time keys (`materialization_eligibility.ts` l.251–277). A rollup
    gets its own message there.
  - `buildSubstitutesAGiven` fails closed: an unreadable definition counts as reading a given.
  - **Inherited terms are refused too.** A given-reading `where:` inherited from a base is refused
    with `inherited_where_with_given` (l.152–163, via `inheritedGivenWhereRefusal`,
    `persist_dynamic_terms.ts` l.508).
- **Narrowed when a given-reading `where:` is the source's own.**
  - This is materialization v2's "given-reading narrowed" decision
    (`build_file_generator.ts` l.172 onward).
  - The term is replaced by `true` in a build copy, so the table holds every caller's rows.
  - The term is kept in the declaration's own trailing `extend`, which the served copy re-applies
    per caller at read.
  - A re-root whose compiled filters lost a given term is refused (`keepsGivenTerms`, l.163).
  - A dimension that reads a given is left out of the build and computed at read. If it is declared
    on a base, the source is refused (l.126–137).
- **Extracts** refuse caller dependence outright with `extract-caller-dependent`
  (`../../extracts/extract_scan.ts` l.224).
- **It never keys on given values.** None reach a build, so the address does not need to hold them.

**0.28.0 preserves this.**

- The address change touches none of these checks. They run on the compiled model and on Malloy's
  `readsGivens`, before any address is computed.
- A refused source has no address. A narrowed source's address hashes its text, including the
  given-reading terms in its `extend`. So editing a term moves the address (over-invalidation), but
  the table's rows never depend on it.
- The §1.1 invariant (no givens passed to `getBuildTargets`) becomes a spec in Address 2. It fails
  if a caller- or config-supplied given ever reaches a build.

**No gap found, and no blocker.** One thing to keep in mind is that `withoutGivenReadingTargets`
trusts Malloy's `readsGivens`. The eligibility gate's own IR walk is the second, independent check,
and it fails closed.

### 1.5 What dropping compiled SQL gives up

1. **Automatic invalidation when a compiler change alters results.** §2 and §3 replace it.
2. **The SQL's free coverage of every compile input.** §3.2 replaces it.
3. **`address == BuildID`.** Every entry is filed for the compiler under its BuildID through
   `manifestForCompiler` (`run/build_upstreams.ts` l.141). That path exists today for folded
   sources.
4. **Deduplication of sources whose text differs but whose SQL is the same.** They get separate
   addresses and tables, but share one compiler key (R2). Each table is as of its own
   build, so a build that reads one of the sources reads that source's table: the key holds the
   table of the one it reaches (`fileForCompiler`, `materialization/domain/build_resolution.ts`).
   Malloy looks a table up by the key alone, so a build that reaches both cannot be told which
   lookup is whose: the key is left out, and the build reads what the two are built from, live,
   and logs a warning (D37). Nothing is refused for reaching both.
5. **Sharing across packages** (D2).

**Gains.**

- Releases that change only the shape of the SQL, or only type spellings, rebuild nothing.
- A connection edit no longer moves addresses hashed with a project-wide fingerprint.
- Resizing a warehouse or rotating a principal moves nothing.
- C3's as-of re-root reuses the address.

### 1.6 The five hash primitives (D17)

Every address input above, and every other derived hash in the server, is composed from five
primitives. Each has one implementation and one encoding.

| Primitive                           | What it is                                                                                                                                                | Where (on `feat/0280-address-2`)                                      |
| ----------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------- |
| One hash and one canonical encoding | `sha256Hex`, `canonicalJson` (keys sorted by code unit), `digest([schemeTag, ...parts])` and `short(hex, n)`; one file entry is `[path, size, sha256hex]` | `address/digest.ts` (`digest` at l.44)                                |
| The per-version file manifest       | D6's manifest, read in the same pass as `contentHash`                                                                                                     | `versions/package_content_hash.ts`, `versions/version_file_hashes.ts` |
| The connection's stored identity    | `storedIdentity/1` over the six classes (§1.3)                                                                                                            | `address/stored_identity.ts`                                          |
| The source text closure             | the shared ancestor walk (D24)                                                                                                                            | `storedDeclarationTexts`, `extracts/extract_scan.ts`                  |
| The frozen type spelling            | `addressSpelling/1` (§1.2)                                                                                                                                | `address/address_spelling.ts`                                         |

- `publisher-stored/1` is `digest()` over a preimage of these (`storedTextAddress`,
  `address/stored_address.ts` l.120), so a stored address keeps the 64-hex shape of §1.1a.
- `digest()` equals `JSON.stringify` on a preimage of arrays and primitives, so the extract address,
  re-expressed through it, stays byte-identical.
- **A ratchet holds the rest to the primitives.** `packages/server/src/hash_ratchet.spec.ts` counts,
  per file, a hash call of its own, a canonical encoder of its own, and a preimage framed by hand.
  Each deliberate exception (a persisted or wire value, a physical name, Malloy's compiler key) is
  on its allowlist with its reason. A new site fails, and a count that drops must be lowered. Its
  design doc, `docs/design/hashing.md`, is in progress (both on `chore/0280-hash-primitives`).

## 2. The scheme version

**Where the version lives.**

- **The hash preimage** holds `publisher-stored/1` and `publisher-extract/1`.
- **An epoch map** keyed by the connection's configured type, not its Malloy dialect
  (`{ postgres: 2 }`): `duckdb`, `ducklake` and `motherduck` each have their own epoch, though all
  three compile through the DuckDB dialect. An epoch is hashed only when it is not the default.
  - **The map starts empty (D26)** at the flip: every connection type is at its default, so no
    epoch is hashed (`DIALECT_EPOCHS`, frozen, `address/stored_address.ts` l.49, on
    `feat/0280-flip`). A bump is a new entry there, never an edit elsewhere.
- **The wire (D39)** carries `addressScheme`, `publisher-stored/1`, on `PersistSourcePlan`, on
  `ManifestEntry` and on `LedgerEntry` (both `x-audience: host`). Every build of a stored table,
  a persisted view or query, and a rollup writes it beside `builtAddress`; a host stores and
  echoes it unchanged. An entry a release before 0.28.0 wrote has none: its `sourceEntityId` is an
  address no 0.28.0 plan holds, so it binds nothing. An extract's entry has none, since its scheme
  never moved (`api-doc.yaml` l.16136, l.16985 and l.17798, on `feat/0280-flip`).

**When to bump.**

- A Malloy, driver or Publisher change that alters stored or extract rows on a connection type
  bumps that type's epoch, a change to a driver's session pin included (§1.3). That includes a
  refined field usage (§1.2) and build DML, such as the `OR wm IS NULL` fix.
- A change to the walk, to `addressSpelling`, to `connectionDefaults`, or to the stored-identity
  classes bumps the scheme of that kind.
- Any bump rebuilds every table it moves, staggered as in §4.
- A change to the SQL's shape alone never bumps.
- One exception (0.29.3): a table whose build stopped reading another stored table because a time zone
  is set in what it reads hashes that fact, only when it holds, so those tables alone move and the
  scheme keeps its number.

**D12 (dropped, as decided).** D12 proposed a permanent adoption path for bumps that leave rows unchanged. It
reused the 0.28 adoption machinery, which no longer exists. Building it for a hypothetical future
bump is about 400 lines of new code (move at ingestion, per-reader translation, ledger acceptance)
for a rare event. The frozen tables make bumps that leave rows unchanged rare, and each one is a staggered rebuild
like the flip. Revisit if one becomes frequent.

## 3. Keeping "stored equals live"

1. **R4 within a release (unchanged).** `packages/server/tests/component/r4/harness.ts` and
   `test_helpers/conformance/answer_difference.ts`.
2. **Address completeness.**
   - **The deletion oracle.** For every corpus source, blank in turn each file the compile's URL
     reader served. Any file whose removal changes the source's definition or its `keySQL`, or
     fails the compile, must be among the files the walk hashed. The same holds for its `%{}`,
     `.sql()` and `virtual()` targets and the package files it reads. The oracle makes no assumption
     about the walk or the intermediate representation.
   - **Mutation.**
     - Each text mutation that moves `keySQL` under a fixed Malloy must move the address. The
       mutations are: declaration, ancestor, imported file, `given:` default, `import` rename, and
       `%{}` embed.
     - Each connection field, taken from the OpenAPI schema, must move the address when mutated if
       its class is `identity` or `session`.
     - It must not move the address if its class is `principal`, `cost`, `metadata` or `secret`.
3. **A CI rule on golden changes.**
   - Some PRs change a golden: a corpus `.build.sql`, `dialect_statements.golden.json` (incremental
     DML), or an extract SQL golden. Such a PR must either bump a scheme or an epoch, or carry an
     `address: shape-only` changeset line naming the affected dialects. The `upgrade-malloy` PR
     falls under the same rule.
   - The rule is **self-attested**. CI checks that a classification was made, not that it is right.
     Item 4 is what catches a wrong `shape-only`, within the corpus.
4. **A cross-release gate, built on the skew branch's `release_skew.spec.ts`.**
   - The skew branch's spec holds captured v0.25.0 contracts to this release. 0.28.0 adds two
     captures beside it:
     - **`addresses.v0.28.0.json`**: each corpus source's address and its fold inputs. A later
       release must reproduce each address unless an epoch it declares explains the difference.
     - **`stored.v0.28.0/`**: tables built by 0.28.0 on DuckDB, with their manifest. Each later
       release binds them and compares each with its own live answer.
   - `hammer/upgrade` stays as the nightly check on Postgres, run with unchanged data.
   - **Not covered** (as today): engine semantics that change under identical SQL.

`publisher-v1.md` C2 (upstream pinning, addresses definition-only) fits this design unchanged.

## 4. The flip: one cold rebuild

### 4.1 What happens at upgrade

- On load, 0.28.0 computes each stored source's new address (A2). Nothing is carried across.
- **Serving.** No stored source has an entry at A2 until it is rebuilt. Until then:
  - A source answers **live**, which is the stored fallback. Rollups and persisted views fall back
    to their bases (K-B).
  - A stored source of **any** kind declared `freshness.fallback="refuse"` (or the retired
    `stale_ok`) is never live (`domain/never_live.ts`, `neverLiveOf`).
    - It refuses its readers until rebuilt, so the flip is an outage window for it, not just a load
      window. §4.3 schedules these first.
  - Extracts keep their addresses, and keep serving their generations.
- **Extracts that read a stored source** (decision 17; every such build is strict,
  `docs/materialization.md` l.1006–1017):
  - the extract's build **fails** until the upstream's A2 table exists, visibly in standalone;
  - until then it keeps serving its current generation;
  - once past `freshness.max=`, it refuses readers. Schedule those upstreams early.
- **Physical names.** A stored table's physical name derives from its identity (environment,
  package, model and source; `domain/table_name.ts`), not from its address. So in standalone, the A2 build swaps
  into the same physical table, and nothing old has to be reclaimed. A host that names tables from the
  address, as the control plane does, writes new tables instead and drops the old ones itself
  (§4.3). The exceptions:
  - **Sticky names.** The table was kept under a name from a moved file or a renamed source. It has
    no prior entry at A2, so it lands at its fresh name.
    - The readable-name replacement path records a rename only when `tableNameDecision` finds a prior
      entry at the **same** address (`priorEntries[sourceEntityId]`, `run_instructions.ts`
      l.584–589). Under a cold rebuild there is none, so on its own the old table would linger until
      the runs that reference it are deleted. That is a storage leak, not a wrong answer.
    - **The lookup by identity, in Address 3.** For the rename record only, the lookup also finds
      the prior entry by identity: a stored table's entry from before the text address (no
      `addressScheme`) on the source's connection, named for this source, at a name Publisher
      chose, never an author's, whose readable name's package and file segments are this source's.
      It claims nothing unless exactly one entry matches (`priorByIdentity`,
      `materialization/run/run_instructions.ts` l.661, on `feat/0280-flip`). The old table is then
      recorded as replaced, and the reclaimer drops it after the new build commits
      (`reclaimer.ts` l.2420–2470).
    - A spec pins both: the old sticky-named table is reclaimed, and only after the commit.
  - **Shared addresses that split (F3, D38).** Sources that share an address today but have
    different text each build their own table. Physical names come from each source's own
    identity, so the source that named the shared table keeps its name. The flip's plan diff
    classes this as F3, an expected class, and holds it narrowly: a split source's table name may
    move only to its own readable name, and the sharer must keep the old one; any other moved name
    is unexpected (`F3_shared_address_split`,
    `packages/server/src/test_helpers/conformance/plan_diff.ts` l.169, on `feat/0280-flip`).
  - **One `name=` claimed by two definitions (D40).** Two definitions of one SQL but different
    text that share an author's `name=` (a persisted view and a named query of one query under one
    `name=`) were one address and one table. Now they are two addresses on one name, and the
    package fails to load with `materialization-table-collision`
    (`materialization/plan/eligibility_collect.ts` l.306, on `feat/0280-flip`). The fix is to give
    one of them another `name=`, or to drop one. The upgrade guide says so.
  - **`name=` tables** keep their author's name. Ownership is by package, so the build proceeds.
- **Incrementals.**
  - They reseed in full. The ledger's `source_entity_id` no longer matches and its entry carries
    no `addressScheme`, so the run reports the step reason **`address_scheme_changed`** (D39), not
    `lineage_changed`, and builds in full (`run/incremental_apply.ts` l.1341, on `feat/0280-flip`).
    A host's echoed A1 ledger is dropped as stale and seeds (#2557).
  - No ledger migration is needed.
- **Staging and backup names** still derive from the address (`run/build_table_names.ts`). A backup
  stranded by a crash during a 0.27 swap sits under its A1 suffix.
  - For one release, 0.28's leftover sweep reads the run store's recorded entries for each physical
    table it builds, and drops the staging and backup names derived from their old keys.
  - The sweep runs **only after that source's A2 build commits**, never before. Until then, a
    stranded `_o<A1>` backup may be the last served copy.
  - The sweep finds old-key names only where one physical table is built under both addresses,
    that is, where physical names are reused across addresses. Standalone Publisher runs one
    replica, so no 0.27 build runs beside its 0.28 builds. A host that names tables from the
    address, as the control plane does, builds the A2 table under a new name with no old-key
    records, so the sweep finds nothing there.
  - Builds are not release-gated (D29). So a host that reuses physical names and rolls replicas
    must drain 0.27 builds before any 0.28 build runs. Otherwise the sweep may drop an in-flight
    0.27 build's staging or backup table, and mid-swap that `_o<A1>` backup is the only served
    copy: if the 0.27 swap then fails, it has nothing to restore, and the served table is gone.
  - This only reads old records. It does not adopt them.
  - Operators should still drain builds before upgrading.

### 4.2 Cost

**What one flip costs.** One full build per stored table, once.

- **Incrementals:** each reseeds in full, which is the largest share.
- **Refuse-declared sources:** they are dark until rebuilt.
- Live answers during the window add query load on the source warehouse.

**How to size it before committing.**

- The R4 corpus spec reports the count.
- Per deployment, `GET …/build-plan` lists the stored sources.
- The last build durations and bytes scanned are in the run records. Scanned bytes are recorded
  where the warehouse reports them.

### 4.3 Stagger and rollout

**Order.**

Dependency order is a hard constraint. Every other rule chooses among sources that are ready.

1. **Dependency order.** Upstreams build before dependents: `#(materialize)` bases, then extension
   tables, rollups and persisted views or queries. This is the plan's graph
   (`SourceBuild.dependsOn`).
2. **Refuse-declared sources first** (E1), together with every upstream they need. They are down
   until rebuilt.
3. **Then the stored upstreams of extracts**, since those extracts' builds fail until then.
4. **Then the sources with the most live traffic**, from the query metrics. They cost the most while
   they answer live.
5. **Large incrementals last, but only among sources with no dependents.** A large incremental that
   is a base builds in its dependency turn. Delaying it would keep its dependents live, or refused,
   for longer. That is the trade-off.

**OSS / standalone.**

- Nothing forces a run. Tables rebuild on each package's next scheduled or manual run.
- The opt-in scheduler fires at most 10 packages per sweep
  (`packages/server/src/settings/registry/retired.ts` l.108), which staggers the work naturally.
- An operator who wants it done at once runs each package's build in turn.
- No build-concurrency setting exists today. Warehouse load is bounded by the per-database session
  budgets (Postgres and SQL Server) and by running one package's build at a time. Whether to add a
  build-concurrency setting is left to the PR.

**Host: what the control plane does today** (G2):

- **New address, new table.** It names every stored table from the address, readable names
  included, so the flip writes new tables.
- **Old tables do not serve under the new address.** Anchors are keyed by (version, source, model
  file), not by address. At plan time an anchor moves to the new address.
  - The manifest keys each entry by the **table's own** address, so the old table goes out under its
    old `sourceEntityId`.
  - A worker on the new plan declines that entry (`NOT_IN_PLAN`, `serve/bind.ts` l.158), so the
    moved source answers **live** until rebuilt.
- **Old tables are then dropped** by the superseded-drop sweep, in small batches.
  - It skips any table another anchor serves, or any name a serving row carries.
  - It holds while a manifest refusal is open, or until distribution is confirmed.
  - It acts only on fully bound versions.
- **Replan after upgrade:** rate-limited, one per package, none with a run in flight.
  It waits until every serving worker reports the same release.
- **Reclaim** is by the control plane's row for each stored table, and its DROP goes by physical name and connection.
- **Ledger echoes** are looked up by the current plan's address, so no new-format ledger reaches a
  rolled-back worker.

**Not a risk today (confirmed by the service team, 2026-12-14).** Moving an anchor to a new address never sends an
old table under a new address. An author's edit is a new version with a new anchor. Reuse across
versions matches only the exact new address, plus scope, connection and destination, and the
contract check applies on top. So a pre-edit table is never served under a post-edit address.

**`builtAddress` (0.26.0).** It is the address a table was built at, recorded on the entry, and a
bind declines an entry whose `builtAddress` does not match the key it is bound under. It is
permanent, and replaces the `builtFor` field earlier revisions proposed. At the flip it makes the
cold rebuild safe by construction: an old table sent under a new address is declined.

**Rolling deploys** (service team, 2026-12-14):

- A plan read and its build run on the same worker within one attempt.
- A create that crosses releases is refused with `BUILD_INSTRUCTIONS_INVALID`.
- During a roll, replicas on the new release decline old-address entries (`NOT_IN_PLAN`) and answer
  live, while replicas on the old release keep serving the old tables.

**Gaps on their side, and what they offer to build** (the host's part of the rollout). The
refuse/extract priority is in progress, the caps and held fires can follow the flip, and the hold
and release-gated workers are not built:

| Gap today                                                                      | What they offer                                                                                           |
| ------------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------- |
| Old tables have no retention, so a rollback rebuilds cold                      | **A rollback-window hold** on superseded drops. Not built: a rollback rebuilds cold (§4.4)                |
| No cap on replan runs in flight, and no per-warehouse pacing                   | **Per-connection (or per-database) rebuild caps**, ordered by read volume                                 |
| Ordinary refresh fires, publishes and reruns rebuild cold outside the throttle | **Held fires** for versions awaiting replan                                                               |
| The build worker is chosen with no release check                               | **Release-gated build workers** (newest release only). Not built (D29): the replan after the roll (below) |
| Refuse-declared sources and extracts go dark until rebuilt                     | **Refuse/extract priority** in the replan order (§4.3, items 2–3). In progress on the host                |

Also from their list:

- Versions that failed, are in an error state, or are not served are not replanned.
- Deployments with replan-after-upgrade off serve stale until their next build.
- Watch anchors moving to new addresses, the replan backlog, held drops and spend.

**Host: the general rules**, for any host:

- Spread the rebuild per package over the schedule window, rate-limited per warehouse connection.
- Order it as above, within and across packages.
- **Builds are not release-gated (D29).** A host need not run builds only from 0.28 workers.
  - During a rolling deploy, 0.27 and 0.28 workers compute different addresses for one physical
    table.
  - With Malloy pinned (D5) the SQL is the same, so either build's contents equal live.
  - But an incremental refreshed alternately by both versions reseeds on every alternation.
  - **What bounds it: a replan after the roll.** The host's replan-after-upgrade pass waits until
    every serving worker reports the same release. Then it replans every version whose plan was
    stamped by a different release, where the stamp records the release of the worker that planned
    it.
    - A table that an old-release worker builds during the roll is rebuilt once, after the roll.
      That costs one duplicate build for anything built during the roll, which takes minutes.
    - Reseeding on alternation lasts only as long as the roll.
- The host reclaims nothing until the A2 builds commit, and then only by physical table.
- **A host that reuses physical names across addresses** (as standalone Publisher does) must delete
  every A1 _entry_ naming a table once that table's A2 build commits. Otherwise, once a 0.28.x
  release moves Malloy, a rollback would bind an A1 entry over a table built from other SQL.
  - The control plane does not reuse names: every address gets its own table, and its sweep marks
    the old rows DROPPED. So for Credible this rule is met by construction.

**Telemetry.** An incremental the flip reseeds is reported under the step reason
`address_scheme_changed` (D39), apart from an edit's `lineage_changed`. An operator can then watch
the flip drain to zero.

### 4.4 Rollback to 0.27.x

**Rolling back means rebuilding again, under 0.27's addresses.**

- 0.27 computes the old addresses (A1) and finds no entry at them. That holds for every table 0.28
  built.
- So every stored source answers live and rebuilds on its next run.
- Every incremental reseeds: the ledger rows now name A2.
- The physical tables are the same names, so nothing is orphaned.

The cost equals the flip's. Roll forward again and the same holds a third time.

**Hosts.**

- **On Credible, as on any host, a rollback rebuilds cold.** The control plane builds no
  rollback-window hold, so no window makes it cheap. The cost is accepted.
- A host that reuses physical names must have deleted A1 entries as each A2 build committed (§4.3).
- 0.28's echoed ledgers name A2. The control plane looks echoes up by the current plan's address,
  so it sends none to a rolled-back worker. Any other host must either roll back to a 0.27.x that
  carries #2557, or stop echoing ledgers first. Otherwise a 0.27.x without #2557 answers **400** to
  every run that echoes one. #2557 shipped in 0.26.0, so every 0.27.x carries it; the caveat
  matters only for a rollback to a release before 0.26.0.
- A host that sends `generation` on stored instructions (K-E, PR-5) must roll back no further than
  0.27.2, which first accepts the field; before it, the field is a 400
  ([stored-generations.md](design/stored-generations.md)).

The upgrade guide states all of this plainly. Plan the flip as one-way.

### 4.5 D13 and D14 (not taken, 2026-12-17)

**Decision (the maintainer, 2026-12-17): neither D13 nor D14 is taken.** The reasons are a small
footprint, a one-time bounded rebuild, and no transitional protocol surface. This supersedes their
2026-12-14 approval, and G4, the gate on the host's rollback-window hold that either would have
needed, goes with them. Rev 11's options follow for the record.

- **D13 (option a): a one-release address map, for incremental ledgers only.**
  - **Say it plainly: this restores the ledger half of the D9 adoption the maintainer rejected under D1.**
    Decide it knowingly. It carries no table for serving or carry-forward, only the incremental
    history.
  - **The problem.** Every incremental reseeds in full at the flip. The service team names this as
    the biggest cost.
  - **Expected reseeds even with D13.** Some incrementals still reseed:
    - an incremental whose ledger fails the gate;
    - **on Credible, an incremental in an environment that had any connection edit after its ledger
      was written and before the flip.** Today's fingerprint is environment-wide, so that edit moved
      its old address. Its ledger then names an address that no longer equals
      `previousSourceEntityId`, which is recomputed over today's fingerprint.
    - The count spec and the per-deployment sizing (§4.2) report these separately. Hosts should
      avoid connection edits in the window before the flip.
  - **The proposal.** In 0.28.x only, the plan carries `previousSourceEntityId` for each source:
    today's formula, recomputed over this release's SQL, which equals `builtAs`. It costs about +50
    lines, since the formula still exists in 0.28.
  - **The gate.** A ledger, whether echoed, stored or carried in a `referenceManifest`, is accepted
    for a source only when all of these hold:
    1. its `sourceEntityId` equals the source's `previousSourceEntityId`, which means byte-identical
       SQL;
    2. **every other lineage check runs unchanged** (`ledgerLineageMismatch`,
       `run/incremental_apply.ts`): connection, watermark dimension, merge-key dimensions, mark rule
       and derived strategy;
    3. for the host path, `seedFrom.physicalTableName` equals the ledger's `physicalTableName`;
    4. for an incremental extension, the parent's ledger reference (`parent.sourceEntityId`) is
       accepted when it equals the parent's `previousSourceEntityId`, and the copy continues the
       parent history: `seededBy`, `advances` and `advancedBy` are carried, so extension
       coordination sees one unbroken history.
  - **Standalone.** The physical name is unchanged, so the delta applies to the same table.
  - **Host.** The new address means a new, empty table. The build instruction gains
    `seedFrom: { physicalTableName, ledger }` (name with the PR). The build copies the old table into
    the new name, then applies the delta.
    - **Copies are DEEP**: Snowflake `CLONE`, BigQuery table copy or `CLONE`, Databricks
      `DEEP CLONE`, or else `CREATE TABLE … AS SELECT *`.
    - **Never a Databricks `SHALLOW CLONE` or a DuckLake file reference.** Either would share files
      with the old table, which the host's sweep later drops.
    - `lateRows` is carried with the ledger.
    - The CTAS fallback re-reads the new table's column contract after the copy, so the contract
      describes the table as written, not the old one.
    - That copy costs a scan of the old table, not a recompute over its whole history.
  - **Needs G4** (the host's rollback-window hold), so the old table still exists for the copy.
  - **Removed in 0.29.**
  - **Cost:** about +300 to +400 lines of source, plus specs. **Rev 11 recommended: yes**, with
    this gate.
    It removes the largest cost of the flip, and its safety argument is SQL equality, which the gate
    checks rather than assumes.
- **D14 (option b): a refuse-declared source keeps serving its old table until the new address
  binds.**
  - **The problem.** These sources are never live, so under a cold rebuild they refuse their readers
    from the flip until their rebuild commits.
  - **The proposal.** For these sources only, the old table may be bound under the new address. This
    is the `builtAs` move rule (below): it binds only when the old entry's `builtAs` (for a
    0.27-written entry, its original `sourceEntityId`) equals the source's current `builtAs`.
  - **What it carries.** The old entry's `builtAt` is kept, so the freshness bound still applies, and
    refusal resumes once the bound is passed. It is serve-only: no build reads it, since builds are
    strict over A2 upstreams, and it is not carried forward.
  - **Standalone: safe.** Publisher applies the rule to its own run store.
  - **On Credible this needs new host behaviour.** Today the host sends the old table under its old
    address, and the worker declines it (`NOT_IN_PLAN`). For D14, the host would send the old entry,
    with its `builtAddress` (the old address) and `builtAs`, under the new address. Publisher
    applies `builtAddress`'s mismatch rule with the `builtAs` exception at bind, so it enforces the
    rule itself rather than trusting the host.
  - **Needs G4.**
  - **Cost:** about +150 lines, plus the `builtAs` exception to `builtAddress` (about +60). Both are
    removed in 0.29.
  - **The `builtAs` mechanism.** `builtAs` is an opaque digest of the compiled build SQL and the
    connection digest: today's formula, the same value as `previousSourceEntityId`. For a
    refuse-declared source only, an entry whose `builtAddress` differs from its key may still bind
    when its `builtAs` equals the one Publisher computes now. A 0.27-written entry's `builtAddress`
    is its original `sourceEntityId`, which is also its `builtAs`. It would be removed in 0.29.
  - **Rev 11 recommended: yes.** It turns an outage window into a freshness-bounded one.

D13 and D14 together reintroduce one transitional field, `previousSourceEntityId`, which 0.29
deletes. Both are narrow by design: ledgers only, and serving refuse-declared sources only. The
general adoption the maintainer rejected (D1) stays out. D13 is still part of it, as stated above.

## 5. Interactions

- **Index identity (`#(index)`) does not change at the flip, but the index upstreams do.**
  - Publisher's `BuildPlan.indexes` lists, for each index, the planned tables its value queries may
    read, by address. Its reach is held by `sourceID` and matched to addresses and compiler keys
    (`plan/index_upstreams.ts` header, l.448–450). So after the flip every upstream id in that list
    changes, and the matching keeps working.
  - The control plane's index identity does not use `sourceEntityId` (G2, question 7).
  - The risk is churn. A host that re-embeds an index whenever an upstream's table is rebuilt would
    re-embed every index whose reach touches a stored table at once. A full reindex once OOM-looped
    their pipeline.
  - **Rule for the flip:** a rebuild reported as `address_scheme_changed` is a rebuild with the same
    values, by R4, so it must not trigger re-embedding. The host keeps reusing ready indexes across
    the replan, and re-embeds only when an index's own value-query fingerprint changes. A spec
    asserts that the index fingerprints in the plan are byte-identical before and after the flip on
    the corpus.
  - The host verifies that ready indexes are reused, which is item 7 on their own list.

- **K-E generations (D27).** K-E, a stored table's generation set to its build, is its own PR
  (PR-5), after the flip. How addresses and generations relate:
  - **The counter is scoped to the built address (W1).** A stored entry's generation counts within
    its `builtAddress`, which may differ from the `sourceEntityId` it is filed under; an extract's
    within its `extract.address`. Every comparison pairs the generation with that address.
  - A2 therefore starts a new sequence for every stored table. A host must not compare generations
    across addresses, and so never across the flip.
  - Every stored table is rebuilt at its A2 address by a build that writes a generation, so no
    pre-K-E stored entry binds after 0.28.0.
- **The access record's `tableId` (D28).** A path report names each table by its `tableId`, the
  plan's `sourceEntityId` (`materialization/serve/query_path.ts` l.1115 and l.1133, on
  `origin/main`). So every stored table's `tableId` in access records changes at the flip, and a
  join of access records across it does not match. The upgrade guide says so.
- **Parents in `dependsOn` (D23).** The parent-chain fix adds each in-place input's source, and the
  grandparents Malloy reports, to `SourceBuild.dependsOn`. It moves no address; it rides the flip,
  so the flip's plan-diff run lists it as an expected diff.
- **Drop guard and reclaim.** Both match by physical or leaf name (`reclaimer.ts` l.1550–1560).
  Archived manifests still hold A1 entries naming the same physical tables, and those still count as
  in use. No change is needed.
- **Freshness.** Every stored table's `builtAt` is new after its rebuild. Until then the source is
  answered live.
- **`builtFrom` and contracts (D18).**
  - After the rebuild, every `builtFrom` names A2.
  - `contractDigest` (`materialization/domain/column_contract.ts` l.435, on `origin/main`) hashes
    each column's `spelledType`, so today a release that respells a type moves it.
  - **At the flip it spells types through `addressSpelling/1`** (Address 3, in PR-3), and moves
    into the address module, since the domain layer may import only itself (`contractDigest`,
    `address/contract_digest.ts` l.31, on `feat/0280-flip`). Its value changes once, and only for a
    contract holding a type the synonyms respell (DuckDB's `INT8` is `BIGINT`); a contract spelled
    the canonical way keeps its value. Every table rebuilds at the flip and rewrites its
    `builtFrom`, so the change costs no extra rebuild. From then on a release that extends
    `releaseSpelling` no longer moves `builtFrom` digests. `addressSpelling/1` becomes the one **address** speller: every hash that
    is persisted and compared across releases (the address and `contractDigest`) spells types
    through it.
  - `releaseSpelling` stays the live comparison's tolerance across releases, where a recorded
    contract is compared with a type read now (`materialization/domain/column_contract.ts` l.702,
    and `inputs/binding_check.ts` l.426, on `origin/main`). No hash reads it.
  - Credible needs no change. The upgrade guide has a line.
- **The over-stored proof** (`plan/over_stored_proof.ts`). Its address-equality check becomes
  tautological under text addresses. The comparison of compiler key and SQL within the variant
  compile becomes the mandatory check.
- **`address_shared_across_connections`** stays, applied to compiler keys (`withheldKeysOf`).
- **Package planning (H).** There is no data dependency. Only separate golden windows are needed.
- **The delta planner's D2** (marker in the manifest entry) is independent. Incrementals reseed at
  the flip either way.

## 6. Wire, upgrade guide, PRs, size

**Wire changes** (each approved, 2026-12-18):

- `addressScheme` (`publisher-stored/1`) on `PersistSourcePlan`, `ManifestEntry` and `LedgerEntry`
  (D39, §2);
- the step-reason value `address_scheme_changed` (D39, §4.1);
- **409 `PACKAGE_TREE_CHANGED`**, retryable against the same target: a staged tree changed while it
  was made plain (D42);
- the `package-link-dropped` package warning (D16), and `materialization-table-collision` for one
  `name=` claimed by two definitions (D40).

**Values that change once, at the flip:** every stored `sourceEntityId`; each `contractDigest`
whose contract holds a type the synonyms respell (D18); every stored table's `tableId` in access
records (D28).

**Changed meaning.** A stored `sourceEntityId` is package-scoped and Malloy-independent. The
build-plan route says "its connection's identity", not "digest".

**Upgrade-guide rows (`docs/upgrading-to-0.28.md`).**

| Who       | Row                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| --------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Authors   | Every stored table rebuilds once after the upgrade. Incrementals reseed. Until rebuilt, a source answers live, and a source declared `freshness.fallback="refuse"` refuses.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| Operators | Size and stagger the rebuild (§4.2, §4.3). Drain builds before upgrading. Rollback to 0.27.x rebuilds everything again.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| Operators | The principal is no longer part of a stored table's identity. A connection whose principals see different rows must not use stored tables, or must be split into separate connections.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| Operators | `tableId` values in access records change at the flip, so a join of access records across the upgrade does not match a table to itself.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| Authors   | A link inside a published package is placed as a plain file. A link out of the package, or a dangling one, is dropped with a `package-link-dropped` warning.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| Authors   | Two definitions that share one `name=` (a persisted view and a named query of one query) now fail the package's load with `materialization-table-collision`. Give one of them another `name=`, or drop one.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| Hosts     | Plan ids change. Stagger the rebuild per package and connection, in dependency order, with refuse-declared sources first. After each A2 build commits, delete that table's old-address entries; reclaim tables only by physical table. Builds need not be release-gated: replan every version after the roll, so a table a 0.27 worker built during it is rebuilt once. A host that reuses physical names across addresses drains 0.27 builds before any 0.28 build runs (§4.1): otherwise the leftover sweep can drop a 0.27 build's mid-swap `_o<A1>` backup, then the only served copy. Store and echo `addressScheme` on manifest and ledger entries as sent. A `builtFrom[].contractDigest` whose contract holds a respelled type changes once, with no host change needed. Retry a 409 `PACKAGE_TREE_CHANGED` publish against the same target. Before rolling back to a 0.27.x without #2557, stop echoing ledgers. The `fingerprint` no longer feeds stored addresses. |
| Everyone  | From now on, a Malloy upgrade rebuilds stored tables only when a release note names an epoch bump for that connection type.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |

**PR sequence.** The release gates:

- **G1:** the skew branch is merged.
- **G2:** the service team has answered (below).
- **G3:** Address 2 is complete.

All three are done ("Where it stands"). Had one slipped, the flip would have moved to 0.29; nothing
else in 0.28 depends on it.

- **PR-1, "Address 2": Address 1 and Address 2 together** (a patch; completes G3). **Merged** as
  #2757 (`c6c8e8f3a7`, 2026-12-18), without migration 0031, which ships in PR-3. It also carried
  D35's Postgres identity (`nodePostgresTarget`).
  - **Address 1: one module, no behaviour change.** The module is `service/address/`. It moves
    `connectionIdentityOf` and the extract hash there, pins extract addresses byte-identical, and
    fixes `extract_name.ts`'s header.
  - **Address 2: computed, not used.** Adds the hash primitives' first module,
    `address/digest.ts` (D17); `sourceColumnReads`, `addressSpelling/1`, `connectionDefaults/1`,
    stored identity with its six classes and the D20 capture; the shared walk (D24); and the text
    address, with its untextable reasons (D21), carried beside today's address.
  - Computes D6's manifest at publish, in the same read as `contentHash`, coded against a storage
    interface.
  - Adds the deletion oracle, the mutation specs, the golden CI rule, the givens invariant, the
    mandatory compiler-key check, the corpus rebuild-count spec, and the flip's plan-diff class.
  - Adds a structural spec that **only the shared address module produces production addresses**:
    - no other module calls `makeDigest` or `createHash` to produce a `sourceEntityId` or an extract
      address;
    - every plan, build, bind and serve path takes the address from the plan.
    - The spec is an import and AST check over `packages/server/src` outside test helpers.
  - The hash ratchet (D17) lands on top of it.
- **PR-3, "the flip": Address 3** (0.28.0, breaking, after the last 0.27.x patch). Built on
  `feat/0280-flip` (at `6c6359deed` or later). The address-input fixes D30–D34 sit on that branch
  beneath the flip and ship in PR-3.
  - `sourceEntityId` becomes the text address, and an untextable table fails closed (D21, D33). The
    digest and `namesColumn` fold code is deleted.
  - **D6's storage:** the version-row column (migration 0031), verification when files are written
    to disk, the backfill, link normalization at publish (D16) with `PACKAGE_TREE_CHANGED` (D42),
    and the versioned dry run over `placeableTree` (D41). Never in a 0.27.x patch. Migration 0031
    is on `feat/0280-flip` and ships here.
  - Addresses `include:`-re-annotated views (D36), reads one deterministic table for a shared
    compiler key (D37), adds the F3 plan-diff class (D38), the `addressScheme` wire fields (D39) and
    the `materialization-table-collision` load error for a shared `name=` (D40).
  - Carries the parent-chain fix (D23, `fix/0280-parent-chain-edges`), so the one cold rebuild
    covers both, and its `dependsOn` change is an expected diff in the flip's plan-diff run.
  - Moves `contractDigest` onto `addressSpelling/1` (D18).
  - Adds the `address_scheme_changed` reason, the one-release leftover sweep, and the sticky-name
    lookup by identity with its reclaim spec. The `stored-built-by-other-principal` warning is not
    built yet; it does not block the flip.
  - Updates the operator-constraint docs, the upgrade guide and the README's "Connection identity"
    row.
  - Re-baselines the goldens the flip moves.
- **PR-5, K-E** (0.28.0, breaking, after PR-3; D27). Its wire note comes first. Its last commit
  re-baselines the goldens again and captures `addresses.v0.28.0.json` and `stored.v0.28.0/`, so
  they hold 0.28.0's final addresses, edges and generation-bearing manifest. If K-E slips past the
  cut, the captures move to PR-3.

PR-2 (0.28.0 housekeeping) and PR-4 (0.28.0 removals, including the `#@ persist` refusal) are not
this design's.

There is no removal PR: D13 and D14 are not taken, so nothing transitional is built, and nothing is
left to delete.

**Net line estimate** (order of magnitude): about **+1,400 to +1,900 source** (the rows below), +1,600 specs and
fixtures, and +350 docs.

| Counted                                                                                               | Source       |
| ----------------------------------------------------------------------------------------------------- | ------------ |
| `sourceColumnReads`                                                                                   | +200         |
| `addressSpelling/1` (`native_synonyms.ts` is 325 lines, plus `spelledType`)                           | +350         |
| Stored identity, the six classes, `connectionDefaults/1`                                              | +250 to +350 |
| The text address for stored kinds (reusing the extract walk)                                          | +150 to +250 |
| The mandatory compiler-key check in `over_stored_proof.ts`                                            | +50          |
| `addressScheme` wire fields (`api-doc.yaml`, SDK types)                                               | +50          |
| The `address_scheme_changed` reason, the leftover sweep, the rename lookup by identity                | +100         |
| The principal-mismatch warning                                                                        | +80          |
| The per-version file manifest, its version-row column and verification (D6), link normalization (D16) | +450 to +600 |
| Deleted: the `namesColumn` fold, `canonicalType`, the digest preimage                                 | −150 to −250 |

The deletion is modest. The connection digest stays for the compiler key (BuildID) and for the D3
fallback, and `address_shared_across_connections` stays too.

The adoption design (revisions 2–5) was roughly 1,500 lines more source. All of that is gone.

## 7. Risks and decisions

| Id  | Risk                                                                                                                            | Guard                                                                                                                                                                                                                                                                                                                                                                                              |
| --- | ------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| R1  | The walk misses an input                                                                                                        | The deletion oracle and the mutation specs. Bump the scheme on any walk change                                                                                                                                                                                                                                                                                                                     |
| R2  | Sources whose text differs but whose SQL is the same share a compiler key                                                       | A build reads the table of the one it reaches, and neither's when it reaches both (D37); `split_address_reads.spec.ts`, `same_sql_build_reads.spec.ts`                                                                                                                                                                                                                                                                                                                      |
| R3  | A release changes results without a bump                                                                                        | The CI rule, the two captures, nightly hammer                                                                                                                                                                                                                                                                                                                                                      |
| R4  | A host reclaims by entry and drops a rebuilt table that shares the physical name                                                | G2 answer. Hammer fault injection                                                                                                                                                                                                                                                                                                                                                                  |
| R5  | The flip's cost or live load is larger than planned                                                                             | The corpus count spec and the per-deployment sizing (§4.2). Staggering (§4.3)                                                                                                                                                                                                                                                                                                                      |
| R6  | A principal-dependent connection serves one principal's rows to another                                                         | The operator constraint (§1.3) in the docs, release notes and OpenAPI; the principal-mismatch warning; G2 question 6                                                                                                                                                                                                                                                                               |
| R7  | A rolling deploy alternates builds between 0.27 and 0.28 workers                                                                | The host's replan after the roll, which bounds it to the roll (D29); held fires (§4.3)                                                                                                                                                                                                                                                                                                             |
| R11 | An environment-wide fingerprint makes any connection edit rebuild every table                                                   | Per-connection identity derived by Publisher (D15). The fingerprint is ignored by the address                                                                                                                                                                                                                                                                                                      |
| R12 | A full reindex at the flip OOM-loops the host's index pipeline                                                                  | Indexes are not re-embedded for `address_scheme_changed` rebuilds. Index fingerprints are pinned unchanged (§5)                                                                                                                                                                                                                                                                                    |
| R8  | A rollback doubles the cost, or binds a stale A1 entry                                                                          | Stated plainly. The flip is planned as one-way. Hosts delete A1 entries after each commit                                                                                                                                                                                                                                                                                                          |
| R9  | A Malloy change to field usage moves addresses                                                                                  | The address capture fails on the bump. Epoch bump                                                                                                                                                                                                                                                                                                                                                  |
| R10 | Engine semantics change under identical SQL                                                                                     | Not covered, as today                                                                                                                                                                                                                                                                                                                                                                              |
| R13 | A published version's files on disk differ from what was published, or a link reaches content the hash names only by its target | Links normalized at publish (D16); files verified against the version-row manifest each time they are fetched again (a re-publish, a restore or a re-fetch), failing closed (D6). Residual: a version placed before 0.28.0 with a link out of its package, after a re-publish backfills its manifest and until it is next placed (restore or re-fetch); the read folds only the link's path (§1.1) |
| R14 | An address misses an input the build reads                                                                                      | An untextable table fails closed (D21, D33); in-place inputs followed (D23); givens resolved from the reading file (D22, D34); every annotation key classed (D30); sandbox SQL reads fold the manifest (D31); the deletion oracle, per definition, per annotation key and per `.sql()` package-file read                                                                                           |

**G2, answered by the service team (2026-12-14):**

1. **Physical names:** derived from the address, so a new address means a new table (§4.3).
2. **Staggering:** a partial replan pass exists. They offer caps, held fires, release-gated workers
   and priority (§4.3).
3. **Reclaim:** by row, with the DROP by name and connection. Old and new tables never share a name.
   This sets the hard constraints in §1.1a.
4. **Sharing across packages:** not relied on. Sharing across versions is, so the address must
   exclude the version (§1.1a).
5. **Old entries:** marked DROPPED by the superseded drop. No new-format ledger echo reaches a
   rolled-back worker.
6. **The end user:** no connection runs as the end user (§1.3).
7. **Other keys on `sourceEntityId`:**
   - anchors are re-pointed;
   - table rows miss;
   - streams rearm, and schedules restart;
   - incrementals reseed;
   - the control plane's record of each stored table's dependencies is rewritten;
   - the extract generation counter restarts per address;
   - index identity is unaffected, but reuse of ready indexes must hold (§5);
   - C2's `upstream_entry_ids` is not implemented on their side.

**Still open with them:**

- adding a replan after a connection edit (their gap; cheap under per-connection identity);
- the refuse/extract priority in the replan order (in progress); the rebuild caps and held fires,
  after the flip.

## Changelog

- **Revisions 1–5.**
  - Designed the text address, its fold and stored identity.
  - Designed the gates and the cross-release captures.
  - Designed an adoption path that carried old tables across the flip with no rebuild: key moves at
    ingestion, dual-written A1 copies, a ledger write snapshot, translation of each reader. Four
    review rounds refined it.
- **Revision 6** (the maintainer's decisions):
  - Cold rebuild. The adoption machinery is removed: `adoptLegacyEntries`, the dual-write and A1
    copies, `legacySourceEntityId`, `written_source_entity_id`, `content_address`, D9, Address 4.
  - Stagger and rollback stated.
  - The principal is never hashed, with an operator constraint; session fields are still hashed.
  - D12 dropped.
- **Revision 7** (round 5):
  - A refuse-declared source refuses until rebuilt, and is scheduled first.
  - Extracts over stored sources fail their builds until the upstream exists.
  - The old sticky-named table is reclaimed after the new build commits.
  - The leftover sweep runs only after the new build commits.
  - Hosts delete old-address entries after each commit; the #2557 rollback caveat.
  - The ordering trade-off is stated.
  - D8 is automatic, and the `digest:` exception is noted.
  - The estimate is restated.
  - The operator constraint is added to more docs, with a proposed warning.
  - G2 questions 5–7.
- **Revision 8:**
  - The service team's G2 question 6 answer is recorded.
  - The givens section (now §1.4) added, with file and line references on `06f491099`.
- **Revision 9** (the service team's full G2 answers):
  - The hard constraints in §1.1a: shape, no version, the fingerprint.
  - The host's part of the rollout, and the offered items.
  - Index churn.
  - D13 (a ledger map) and D14 (refuse sources keep their old table), both recommended.
- **Revision 10** (round 6):
  - D13's full gate: all lineage checks, `seedFrom` match, parent history, deep copies, `lateRows`,
    contract re-read. It is stated as restoring D9's ledger half.
  - D14 enforced by Publisher through `builtAs`.
  - Moving an anchor to a new address confirmed safe today. `builtAs` kept only as D14's mechanism.
  - The environment-wide fingerprint: per-connection identity required, D15 added.
  - Same-worker builds and roll behaviour.
  - The upstream retype made explicit.
  - G4 (the host's hold) if D13 or D14 is taken.
  - D6 revised: package files are hashed by content (the version regression).
  - §0, §4.1 and §4.2 are made conditional on D13 and D14.
  - The shared-module spec.

- **Revision 11** (round 7):
  - D6's content hashing limited to immutable published versions (the version id past the caps).
  - `storedIdentity/1` with golden identities; unknown host keys are dropped and logged.
  - D15 option (b) corrected.
  - `builtAddress` (0.26.0) reused, with `builtAs` transitional, for D14 only.
  - D6 (revised) and G4 marked pending.
  - D13's reseed count accounts for the environment-wide fingerprint.
  - D13 and D14 moved into §4.5.
  - The full decisions list.
- **Recovery and approvals (2026-12-14 to 2026-12-17).**
  - Rev 11 was rebuilt from its session transcript: the last full write, then each later edit,
    replayed in order. Word counts matched at each step, and §1.1a and §4 onward matched a kept read
    byte for byte.
  - On 2026-12-14 the maintainer approved D6 (revised), D15 and the
    `stored-built-by-other-principal` warning, and approved D13, D14 and G4. On 2026-12-17 the
    maintainer reversed D13, D14 and G4, and decided the control plane builds no rollback-window
    hold.
  - The copy moved every forward release reference by one minor, named the maintainer by role,
    and removed the control plane's private file names, line numbers and symbols.
- **Revision 12** (the maintainer's decisions of 2026-12-18, and the code built for them):
  - D6's manifest: per-file entries byte-identical to the extract's, every file a glob, list or
    directory read covers, refusals by path, kept in a version-row column (migration 0031) and
    verified when written to disk, failing closed, with a backfill that moves a version's addresses
    once. It lands with 0.28.0, in PR-3.
  - D16 to D29 added: link normalization at publish, the five hash primitives, `contractDigest` on
    `addressSpelling/1`, `.sql()` read types, the driver-digest capture, untextable tables, givens
    across the import closure, in-place inputs, one shared walk, canonical rollups, an empty epoch
    map, K-E as its own PR, access-record `tableId`s, and no release-gated builds.
  - A table-shaped source's fold covers every column of its table.
  - The PR sequence follows the 0.28.0 grouping (PR-1, PR-3, PR-5). R13 and R14 added.
  - The D13 and D14 conditionals and the `builtAs` mechanism are cut from §4.1–§4.4 and the
    estimate; §4.5 is their only record. The status sections are merged into "Where it stands",
    and §1.4 and §1.5 are renumbered in reading order.
- **Revision 13** (the address-input audit's fixes, the built flip, and the maintainer's decisions
  of 2026-12-18 on it):
  - D30 to D42 added: `inline=` and the class of every `#(materialize)` key, sandbox `.sql()` and
    `%{}` reads, BigQuery's billing project and DuckLake's `managed`, `virtual()` untextable,
    givens through selective imports, the Postgres identity, `include:`-re-annotated views, one
    table for a shared compiler key, F3, the `addressScheme` wire fields and step reason, the
    `name=` collision, the versioned dry run, and `PACKAGE_TREE_CHANGED`.
  - The sticky-name lookup by identity is stated as built.
  - Corrections: §1.3 lists no `session` field a connection does not have (driver session pins are
    epochs); epochs are keyed by connection type; `contractDigest` changes only where a type is
    respelled.

## Decisions

**Taken** (the maintainer, 2026-12-13, 2026-12-14 and 2026-12-18):

- **D1** A cold rebuild at the flip; general adoption is out (§4).
- **D2** Package scope, required (§1.1).
- **D3** A connection with no identity uses the driver's secret-free digest (`digest:`), never the host fingerprint (§1.3).
- **D4** Epochs per connection type (§2).
- **D5** Malloy is pinned for 0.28.0.
- **D6** Package files of an immutable published version are hashed by content, from a manifest
  kept in a version-row column and verified when written to disk; the version id past the caps
  (§1.1).
- **D7** Names come with the PR.
- **D8** Not a decision any more: the namer keeps its physical name automatically (§4.1).
- **D9** Removed (moot under D1).
- **D10** The principal is never hashed; session fields are (§1.3).
- **D11** Gated on G1–G3, with a fallback to 0.29 (§6).
- **D12** Dropped: a fold bump is a staggered rebuild (§2).
- **D15** Publisher derives the per-connection identity, `storedIdentity/1` (§1.1a).
- **The `stored-built-by-other-principal` warning**, as a warning only (§1.3).
- **D16** Package links are normalized at publish (§1.1).
- **D17** Five hash primitives, held by a ratchet (§1.6).
- **D18** `contractDigest` spells types through `addressSpelling/1` from the flip (§5).
- **D19** A `.sql()` read's types come from the compiled struct (§1.2).
- **D20** The D3 driver digest is captured in `applyConnectionFingerprint` (§1.1a).
- **D21** An untextable table (seven reasons) fails closed at the flip (§1.1).
- **D22** Givens resolve across the full import closure (§1.1).
- **D23** In-place inputs are followed through `SourceMap.queryInputSourceID` (§1.1, §5).
- **D24** One shared ancestor walk, with byte-identical extract addresses (§1.1).
- **D25** Rollups hash their canonical parsed annotation (§1.1).
- **D26** The epoch map, keyed by connection type, starts empty (§2).
- **D27** K-E is its own PR, after the flip; its counter is scoped to the built address (§5).
- **D28** Access-record `tableId`s change at the flip (§5, §6).
- **D29** Builds are not release-gated (§4.3).
- **D30** `inline=` is content; every `#(materialize)` key is classed content, placement or non-content, with a CI spec (§1.1).
- **D31** A sandbox `.sql()` or `%{}` read folds the whole manifest, and an unmatched pattern the version id (§1.1).
- **D32** A BigQuery billing project that differs from the data project is identity; DuckLake's `managed` is session (§1.3).
- **D33** A source that reads `virtual()` is untextable (§1.1).
- **D34** A given resolves from the file that reads it, through selective imports and renames (§1.1).
- **D35** The Postgres identity reads a connection string as node-postgres does; one with no
  network target or database uses the digest (§1.3).
- **D36** A view an `include:` re-annotates is addressed from its source's text (`inheritedView`, §1.1).
- **D37** A build reads a shared compiler key from the table of the source it reaches; one that reaches both reads neither table, live; nothing is refused for reaching both (§1.5).
- **D38** F3, a shared address that split, is an expected plan-diff class, held narrowly (§4.1).
- **D39** `addressScheme` on `PersistSourcePlan`, `ManifestEntry` and `LedgerEntry`, and the step
  reason `address_scheme_changed` (§2, §4.1).
- **D40** One `name=` claimed by two definitions is a load error, `materialization-table-collision` (§4.1).
- **D41** A versioned dry run folds the version's files by content, over `placeableTree` (§1.1).
- **D42** A staged tree that changes while normalized answers 409 `PACKAGE_TREE_CHANGED`, retryable (§1.1, §6).
- **D43** An imported name resolves through each file's `export { … }` and renames to the file that
  declares it; a name that resolves to nothing leaves the source untextable (§1.1).
- **D44** Which definition each name stands for is hashed (`links`) only where the texts and renames
  alone do not say, so every other address stays as it was (§1.1).

**Not taken:** G4, D13 and D14 (approved 2026-12-14, reversed 2026-12-17). §4.5 records them.
