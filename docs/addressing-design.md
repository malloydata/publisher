<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# One content address for stored tables and extracts (design, for 0.28.0)

> **Recovered 2026-12-17 from a working transcript of rev 11; retargeted to 0.28.0.**
>
> - **Where it came from.** Rev 11 was the design of record. It existed only in a working
>   scratchpad, which was lost on 2026-12-16, and in no repository or branch. Its text was rebuilt
>   from the session transcript that wrote it: the last full write of the file, then each later
>   edit, replayed in order. The word count after each edit matches the count the session recorded
>   at that step. The rebuilt §1.1a, and §4 to the end, also matched byte for byte a read of rev 11
>   that the transcript kept, before this copy's edits below.
> - **Missing or truncated: nothing.** That kept read alone lacked the header, §0, §1.1 and §1.2–§3.
>   The replay supplies them. The section order is as written: §1.1a follows §1.1, and §1.5 comes
>   before §1.4.
> - **The approvals, and where they are recorded.** The transcript records the maintainer's answers
>   to the design's open questions:
>   - On 2026-12-14 at 05:09 UTC he chose "Add the warning", for `stored-built-by-other-principal`.
>   - At 17:15 UTC he answered "Approve" for D6 (revised), "Approve D13 + G4", "Approve" for D14, and
>     "Publisher derives it" for D15.
>
>   Rev 11 was written before those 17:15 answers, so its text still says "pending".
> - **Superseded 2026-12-17: neither D13 nor D14 is taken.** The maintainer reversed the 2026-12-14
>   approvals of D13 and D14. So G4 is not a gate, and `previousSourceEntityId`, `seedFrom`, `builtAs`
>   and `builtAs`'s exception are not built. D6, D15 and the warning stand.
> - **Also 2026-12-17: the rollback hold is not built.** The maintainer decided that the control plane
>   builds no rollback-window hold on superseded drops. A rollback from 0.28.0 rebuilds every cell
>   in full a second time, and that cost is accepted.
> - **What this copy changes, and nothing else:**
>   - **The page.** It adds the copyright header, this note, and "Where it stands" below.
>   - **Release numbers.** Rev 11 placed the flip in 0.27.0. This copy moves every forward reference
>     by one minor: the flip to 0.28.0, the release before it to 0.27, and the removal of the
>     transitional pieces to 0.29.0. Facts about released code keep their release, such as
>     `builtAddress` in 0.26.0. The changelog keeps its release numbers.
>   - **Names.** "Kyle" is written as "the maintainer", and "my recommendation" as "the author's
>     recommendation".
>   - **Decision status.** These edits record the decisions above. The "pending" wording elsewhere in
>     the body is rev 11's.
>     - "## Decisions for Kyle" becomes "## Decisions".
>     - The §4.5 heading reads "D13 and D14 (not taken, 2026-12-17)". A decision line opens the
>       section, and rev 11's options follow for the record.
>     - The "Pending Kyle" line of the decisions list records which items were taken.
>     - Notes marked _[2026-12-17 decision: …]_ (or _[2026-12-17: …]_) are added in several places:
>       - the status block;
>       - three rows of §4.3's table of offered items: the hold, release-gated workers, and
>         refuse/extract priority;
>       - §4.3's general host rules, on newest-release builds;
>       - two places in §4.4;
>       - §6's gate list and PR sequence.
>     - The §4.4 bullet on the offered hold stays as rev 11's text, marked superseded.
>   - **Control-plane internals.** Rev 11 cited the hosted control plane's private source: file
>     names, line numbers, a commit, internal symbol and table names, and a working-notes path. This
>     copy removes them, and says in plain words what the control plane does.
>   - **Notes.** A few notes marked _[0.28.0 retarget: …]_ flag where the move changes a sentence's
>     force.
> - **Not re-checked.** Code references are to the commits rev 11 names, not to today's `main`. A path
>   under `scratchpad/` names a working file that is not in the repository.

## Where it stands (2026-12-17)

**Every decision is taken.**

- On 2026-12-14 the maintainer approved D6 revised: package files are hashed by content in published
  versions, and by path otherwise.
- The same day he approved D15 and the `stored-built-by-other-principal` warning.
- **On 2026-12-17 he decided that neither D13 nor D14 is taken.** That supersedes their 2026-12-14
  approval.
  - Incrementals reseed in full at the flip.
  - A refuse-declared source refuses its readers until it is rebuilt. The host puts these sources
    first in the rebuild order.
  - `previousSourceEntityId`, `seedFrom`, `builtAs` and `builtAs`'s exception are not built.
  - The reason: a small footprint, a one-time bounded rebuild, and no transitional protocol surface
    (§4.5).

**The release gates** (§6):

| Gate | What it proves | State |
| --- | --- | --- |
| G1 | Release skew cannot refuse an unchanged table (the skew branch) | **Done.** #2607 (C2, contract release skew), released in 0.26.0 |
| G2 | The service team has answered the host questions | **Done.** Answered 2026-12-14; see §7, "G2, answered by the service team" |
| G3 | Address 2 is complete: the new address is computed beside the old one, unused | **Not started.** Address 1, its prerequisite, is not started either |
| G4 | The control plane's rollback-window hold on superseded drops has shipped | **Dropped: the hold is not built** (2026-12-17). G4 applied only if D13 or D14 was taken, and neither is. A rollback rebuilds cold (§4.4) |

**The host's rollout items** (from the host, 2026-12-17):

- **Refuse-declared sources and extracts first in the rebuild order: in progress on the host.**
  After an upgrade, the replan pass first takes the versions that hold an extract, or a stored
  source declared `refuse` or `stale_ok`.
- **Builds only on newest-release workers: not needed, and not being built.** The host's
  replan-after-upgrade pass is an accepted alternative to rev 11's rule (§4.3).
- **The only item remaining before the cut:** the host's written no-rollback statement, covering
  runners and serving workers together.

Two §4.3 items can follow the flip: ordering the rebuild by read volume (the per-connection rebuild
caps), and held fires. The rollback-window hold that §4.3 lists is not built.

**A rollback costs a full rebuild.** A rollback from 0.28.0 rebuilds every stored table on every cell
a second time, cold, and every incremental reseeds again. That cost is accepted (§4.4).

**Placement in 0.28.0.**

- Address 3, the flip, carries D6 and D15. D13 and D14 are not taken.
- K-E, which sets a stored table's generation to its build, lands with or after Address 3, never
  before. Generations are numbered per address (§5).
- Malloy stays pinned for the flip release (D5).
- DuckDB 2.0.1 ships in 0.29.0, never with the flip, so that rolling back the engine never forces a
  second cold rebuild.
- If a gate slips, the flip slips past 0.28.0.

**Not to be confused with** [persist-v2-native-design.md](persist-v2-native-design.md). That doc's G1–G3
gated the earlier persist flip, which shipped in #2085 and #2395.

---

> **Status:** design, revision 11 (round 7). No code yet. It records the maintainer's decisions of 2026-12-13.
>
> - The flip is a **cold rebuild**. Every stored table rebuilds once. Nothing carries old tables
>   across.
> - **The principal is never hashed.**
> - Malloy is pinned for 0.28.0.
> - 0.28.0 is gated on G1–G3, with a fallback to 0.29. _[2026-12-17 decision: G4 was added when D13 and D14 were approved on 2026-12-14. Neither is taken now, so the gates are G1–G3; see "Where it stands".]_
>
> The extract scheme is used for both mechanisms, which closes row 6 of
> `docs/binding-unification-design.md`. Revisions 1–5, with the adoption machinery and the reviews of
> it, are summarized in the changelog at the end.
>
> **References.** Code references are to `origin/main` at `deec2f85b` (line numbers re-checked at
> `f48061250`) and to the local skew branch `fix/contract-release-skew` (`scratchpad/skew`). Paths
> are under `packages/server/src/service/` unless they start with `docs/` or `packages/`. New public
> names are placeholders: the final names come with the PR (D7).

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
  Two exceptions are pending the maintainer:
  - incrementals that carry their ledger across (D13);
  - refuse-declared sources that keep serving their old table until rebuilt (D14).

  Without them, every incremental reseeds in full and every refuse-declared source is dark until
  rebuilt.
- From then on, a Malloy, driver or catalog-reader release that changes only the shape of the SQL or
  a type's spelling rebuilds nothing.

## 1. Address inputs

### 1.1 Inputs per mechanism

| Input | `#(materialize)` | `#@ persist` view or query | `#(rollup)` | `#(extract)` (unchanged) |
| --- | --- | --- | --- | --- |
| Scheme tag (§2) | `publisher-stored/1` | same | same | `publisher-extract/1` |
| Environment and package | yes (D2, required) | yes | yes | yes |
| Connection | the source's: name plus **stored identity** (§1.3) | the source's | the base's | `into=` plus each read connection's name and dataset identity |
| Text | the declaration body, canonical, without its own name; plus each ancestor's `[name, canonical text]` (extends, joins, `import` renames, named-query heads, `%{}` and `.sql()` text, `given:` declarations) | view or query text plus its source's closure | the author's grain and measures, plus the base's closure | query text plus ancestors |
| Table fold | `name=` where a same-build source names another table (as today) | as today | as today | n/a |
| Upstream fold (§1.2) | columns the compiled source reads, each type spelled by `addressSpelling/1` | same | same | none |
| Package files | a file inside the package: path, size and sha256; any other file: its path (D6, revised) | same | same | path, size and sha256 |
| Dialect epoch (§2) | only when not the default | same | same | same |

**Not inputs:**

- the Malloy version and the emitted SQL;
- the package version;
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

**D6 revised (pending the maintainer): a file inside an immutable published version is hashed by content.**
This closes a regression.

- **Today**, a package's own DuckDB sandbox is opened with `workingDirectory` set to the package
  path (`package.ts` l.593–598, `buildPackageSandbox`; `duckdb_lockdown.ts` l.299–313). For a
  published version, that path is the version's directory (`versions/version_store.ts` l.80,
  `versionPath`).
- The DuckDB digest hashes `digestWorkingDirectory` (`secret_free_digest.ts`, the `duckdb` branch).
  So today every version gets its own stored address for a source that reads a package file.
- **The regression.** The address drops both the version and the digest. With files hashed by path
  only, version 2 with a changed `data/orders.parquet` at the same path would get version 1's
  address, and serve version 1's table. Stored would not equal live.
- **The fix, for immutable published versions only.**
  - A file that resolves inside a published version's directory is hashed by path, size and sha256,
    reusing the extract's package-file hashing (`extract_binding.ts` l.1013–1132).
  - The hashes are computed **once, at publish**, and stored with the version. The version is
    immutable, so they never change, and no load re-reads the files.
  - A version whose files are unchanged still shares its tables with the previous one, which the
    control plane relies on (§1.1a). A changed file moves the address.
  - **Past the caps.** A version whose package files exceed the extract hashing caps (file count or
    total bytes) folds its **version id** into the address of each source that reads a package file,
    in place of the hashes. That gives up cross-version sharing for those sources, never
    correctness.
- **Unversioned, watch-mode and local-directory packages keep path hashing.** Their files are mutable
  and may be large. A data change there is freshness's job, as it is for any stored source over
  changing data. Path hashing loses nothing there, because such a package has one live copy and no
  second version to confuse it with.
- **Files outside the package** (an environment file, a URL) keep path hashing everywhere.
- **Specs:**
  - two published versions with one data file changed get different addresses;
  - two with identical files get the same address;
  - a version past the caps folds its version id;
  - a watch-mode package hashes paths.

### 1.1a Hard constraints from the control plane (G2, 2026-12-14)

Source: the service team's G2 answers. Each constraint holds,
and Address 2 adds a spec for each.

- **Shape.** A stored `sourceEntityId` stays 64 lowercase hex characters, `^[0-9a-f]{64}$`: the
  sha256 of the preimage, in hex (the control plane checks this shape when it
  retires anchors). Extract addresses stay `^[a-z0-9_]+__x[0-9a-f]{16}$`, and are byte-identical.
  Both fit varchar(255). The control plane's staging recognition reads 12 hex characters, and its
  readable names strip anything that is not hex. Neither is affected, since the alphabet does not
  change.
- **No version.** The package version is not an input (§1.1), so one source's address is equal
  across versions of a package. The control plane relies on this to share stored tables across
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
  - **Service gap:** the control plane does not replan after a connection edit. Under 0.28, a
    connection edit moves only that connection's addresses, so a replan is cheap and should be
    added. Today it is skipped.
  - **D15 (new, pending the maintainer): who supplies the per-connection identity.**
    - (a) **Publisher derives it** from the connection's own non-secret configuration, through the
      six classes of §1.3. This works in OSS with no host. **Recommended.**
    - (b) **The host sends a per-connection fingerprint**, and Publisher uses it as that connection's
      identity, verbatim, in place of (a). Under (b) the host fingerprint is the address input, not
      `metadata`.

    Under (a), `fingerprint` is classed `metadata` and ignored by the address. The host sends nothing
    new and has nothing to keep in step.
  - **Frozen normalisation: `storedIdentity/1`** (name comes with the PR). The way values are
    normalised is versioned, like `addressSpelling/1`. That covers key order, string case, URL
    canonical form, default dropping and number formatting. A change is a new version, and so an
    epoch bump.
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
- `addressSpelling/1` stops a mere respelling of the same type (`TIMESTAMPTZ` against
  `TIMESTAMP WITH TIME ZONE`) from counting as a retype.
- A column added or dropped beside the columns the source reads moves nothing.

**Columns.** The fold covers each upstream table's columns that the compiled source reads.

- These come from `sourceColumnReads(source)`. It is new code: today `column_reads.ts` works per
  model, and `source_reads.ts` gives tables, not columns. It reuses `column_reads`'s walk
  (`expandedFieldUsage`, `activeJoins`), restricted to one source.
- Where the walk cannot attribute a table, it folds every column. For a `.sql()` read, it folds the
  read's whole output schema. That is a new fold input, introduced at the flip.
- Field usage is computed by Malloy. So the fold is free of the SQL, but not of Malloy: a Malloy
  release that refines field usage moves the address. The `addresses.v0.28.0.json` fixture (§3.4)
  catches that. It is handled as an epoch bump.

**Types.** Each type is spelled through `addressSpelling/1`: a frozen, self-contained copy of the
skew branch's `releaseSpelling` (`domain/native_synonyms.ts`), taken together with the
`spelledType` it calls.

- Contracts keep extending `releaseSpelling` freely.
- The address copy changes only by a deliberate rebuild bump (§2).
- A spec pins its output over the skew fixtures.

### 1.3 Stored identity

Stored identity is deny-by-default over the connection's type and its configuration. Every
`Connection` field in the OpenAPI schema, for each type, falls into exactly one class. A spec fails
CI when a new field has no class.

| Class | Hashed? | Examples |
| --- | --- | --- |
| `identity` | yes | host, port, database, account, project, catalog, schema; connection-string query parameters such as `search_path`, minus secret parameters |
| `session` | yes | a Snowflake `TIMEZONE` or `WEEK_START`, a Databricks session time zone, a query timezone |
| `principal` | **never** (D10) | user, role, impersonated service account, auth client |
| `cost` | never | warehouse, HTTP path, billing project, `sessionLimit`, `buildStatementTimeoutMs`, `pooler`, pool sizes and timeouts |
| `metadata` | never | `configEtag`, `fingerprint`, `resource`, `withheldFields`, `managed`, `queryMetadata` |
| `secret` | never | passwords, keys, tokens, `setupSQL` (a known gap, as today) |

- A field is hashed only when it differs from its default. The table of defaults is frozen and
  versioned on its own (`connectionDefaults/1`), so a release that adds an option with a default
  moves nothing.
- Stored identity is a separate function from extract identity. Extract identity drops the whole
  query string, and stays unchanged.
- D3: a connection with no identity at all keeps today's secret-free digest, tagged `digest:`. That
  is the driver's own digest, never the host fingerprint (§1.1a). That
  covers BigQuery under application default credentials with no project, DuckDB or Databricks with
  `setupSQL`, and MotherDuck.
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
- **Proposed guard (pending the maintainer).** Record a fingerprint of the building principal on each manifest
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

### 1.5 Givens and caller-dependent values: no build depends on a caller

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

### 1.4 What dropping compiled SQL gives up

1. **Automatic invalidation when a compiler change alters results.** §2 and §3 replace it.
2. **The SQL's free coverage of every compile input.** §3.2 replaces it.
3. **`address == BuildID`.** Every entry is filed for the compiler under its BuildID through
   `manifestForCompiler` (`run/build_upstreams.ts` l.141). That path exists today for folded
   sources.
4. **Deduplication of sources whose text differs but whose SQL is the same.** They get separate
   addresses and tables, but share one compiler key (the `sameBuildStoredApart` gap, R2).
5. **Sharing across packages** (D2).

**Gains.**

- Releases that change only the shape of the SQL, or only type spellings, rebuild nothing.
- A connection edit no longer moves addresses hashed with a project-wide fingerprint.
- Resizing a warehouse or rotating a principal moves nothing.
- C3's as-of re-root reuses the address.

## 2. The scheme version

**Where the version lives.**

- **The hash preimage** holds `publisher-stored/1` and `publisher-extract/1`.
- **An epoch map** keyed by connection type (`{ postgres: 2 }`). An epoch is hashed only when it is
  not the default.
- **The wire** carries `PersistSourcePlan.addressScheme` and `ManifestEntry.addressScheme`, for
  example `stored/1+postgres.2`.

**When to bump.**

- A Malloy, driver or Publisher change that alters stored or extract rows on a dialect bumps that
  dialect's epoch. That includes a refined field usage (§1.2) and build DML, such as the
  `OR wm IS NULL` fix.
- A change to the walk, to `addressSpelling`, to `connectionDefaults`, or to the stored-identity
  classes bumps the scheme of that kind.
- Any bump rebuilds every table it moves, staggered as in §4.
- A change to the SQL's shape alone never bumps.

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

- On load, 0.28.0 computes each stored source's new address (A2). Nothing is carried across, except
  what D13 (incremental ledgers) and D14 (old tables of refuse-declared sources) would carry, if
  taken.
- **Serving.** No stored source has an entry at A2 until it is rebuilt. Until then:
  - A source answers **live**, which is the stored fallback. Rollups and persisted views fall back
    to their bases (K-B).
  - A stored source of **any** kind declared `freshness.fallback="refuse"` (or the retired
    `stale_ok`) is never live (`domain/never_live.ts`, `neverLiveOf`).
    - **Without D14**, it refuses its readers until rebuilt, so the flip is an outage window for it,
      not just a load window.
    - **With D14**, it keeps serving its old table, within its freshness bound, until the new table
      binds.
    - §4.3 schedules these first either way.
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
    - **Fix, in Address 3.** For the rename record only, the lookup also finds the prior entry by
      physical identity (environment, package, model and source) in the run store. The old table is
      then recorded as replaced, and the reclaimer drops it after the new build commits
      (`reclaimer.ts` l.2420–2470).
    - A spec pins both: the old sticky-named table is reclaimed, and only after the commit.
  - **Shared addresses that split.** Sources that share an address today but have different text
    each build their own table. Physical names come from each source's own identity, so the source
    that named the shared table keeps its name automatically. There is no decision here.
  - **`name=` tables** keep their author's name. Ownership is by package, so the build proceeds.
- **Incrementals.**
  - **Without D13**, they reseed in full. The ledger's `source_entity_id` no longer matches, so the
    run reports `lineage_changed` (`run/incremental_apply.ts` l.1305) and builds in full. A host's
    echoed A1 ledger is dropped as stale and seeds (#2557).
  - **With D13**, an incremental whose ledger passes D13's gate continues by delta.
  - No ledger migration is needed either way.
- **Staging and backup names** still derive from the address (`run/build_table_names.ts`). A backup
  stranded by a crash during a 0.27 swap sits under its A1 suffix.
  - For one release, 0.28's leftover sweep reads the run store's recorded entries for each physical
    table it builds, and drops the staging and backup names derived from their old keys.
  - The sweep runs **only after that source's A2 build commits**, never before. Until then, a
    stranded `_o<A1>` backup may be the last served copy. During a rolling deploy it may also be an
    in-flight 0.27 staging table. Dropping it is safe only because hosts build only from 0.28
    workers (§4.3).
  - This only reads old records. It does not adopt them.
  - Operators should still drain builds before upgrading.

### 4.2 Cost

**What one flip costs.** One full build per stored table, once.

- **Incrementals:** without D13, each reseeds in full, which is the largest share. With D13, each
  costs a copy of the old table plus a delta.
- **Refuse-declared sources:** without D14 they are dark until rebuilt. With D14 they keep serving
  within their freshness bound. Live answers during the window add query load on the
source warehouse.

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
- The opt-in scheduler fires at most 10 packages per sweep (`settings/registry/retired.ts` l.89),
  which staggers the work naturally.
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
- **Old tables are then dropped** by the superseded-drop sweep, at most 20 per
  tick.
  - It skips any table another anchor serves, or any name a serving row carries.
  - It holds while a manifest refusal is open, or until distribution is confirmed.
  - It acts only on fully bound versions.
- **Replan after upgrade:** at most 3 versions per 15 s, one per package, none with a run in flight.
  It waits until every serving worker reports the same release.
- **Reclaim** is by the control plane's row for each stored table, and its DROP goes by physical name and connection.
- **Ledger echoes** are looked up by the current plan's address, so no new-format ledger reaches a
  rolled-back worker.

**Not a risk today (confirmed by the service team, 2026-12-14).** Moving an anchor to a new address never sends an
old table under a new address. An author's edit is a new version with a new anchor. Reuse across
versions matches only the exact new address, plus scope, connection and destination, and the
contract check applies on top. So a pre-edit table is never served under a post-edit address.

**`builtAddress` (0.26.0, approved by the maintainer) and `builtAs` (D14 only).**

- **0.26.0 ships `builtAddress`.** It is the address a table was built at, recorded on the entry, and
  a bind declines an entry whose `builtAddress` does not match the key it is bound under.
  - It is **permanent**, and it replaces the `builtFor` field earlier revisions proposed, which meant
    the same thing.
  - At the 0.28 flip, it makes the cold rebuild safe by construction: an old table sent under a new
    address is declined.
- **D14 reuses `builtAddress`, and adds one narrow exception.**
  - For a refuse-declared source only, an entry whose `builtAddress` differs from its key may still
    bind when its `builtAs` equals the `builtAs` Publisher computes now.
  - `builtAs` is an opaque digest of the compiled build SQL and the connection digest: today's
    formula, the same value as `previousSourceEntityId`.
  - A 0.27-written entry's `builtAddress` is its original `sourceEntityId`, which is also its
    `builtAs`.
- **`builtAs` is transitional.** It exists only with D14, and is removed in 0.29 together with D14's
  exception. Without D14 it is not built.

**Rolling deploys** (service team, 2026-12-14):

- A plan read and its build run on the same worker within one attempt.
- A create that crosses releases is refused with `BUILD_INSTRUCTIONS_INVALID`.
- During a roll, replicas on the new release decline old-address entries (`NOT_IN_PLAN`) and answer
  live, while replicas on the old release keep serving the old tables.

**Gaps on their side, and what they offer to build** (the host's part of the rollout; recommended:
all five, before the 0.28 flip):

| Gap today | What they offer |
| --- | --- |
| Old tables have no retention, so a rollback rebuilds cold | **A rollback-window hold** on superseded drops _[2026-12-17 decision: not built]_ |
| No cap on replan runs in flight, and no per-warehouse pacing | **Per-connection (or per-database) rebuild caps**, ordered by read volume |
| Ordinary refresh fires, publishes and reruns rebuild cold outside the throttle | **Held fires** for versions awaiting replan |
| The build worker is chosen with no release check | **Release-gated build workers** (newest release only) _[2026-12-17 decision: not built; the replan after the roll is the accepted alternative (below)]_ |
| Refuse-declared sources and extracts go dark until rebuilt | **Refuse/extract priority** in the replan order (§4.3, items 2–3) _[2026-12-17: in progress on the host]_ |

Also from their list:

- FAILED, ERROR_STATE and unserved versions are not replanned.
- Cells with replan-after-upgrade off serve stale until their next build.
- Watch anchors moving to new addresses, the replan backlog, held drops and spend.

**Host: the general rules**, for any host:

- Spread the rebuild per package over the schedule window, rate-limited per warehouse connection.
- Order it as above, within and across packages.
- Run builds only from 0.28 workers once the flip starts.
  - During a rolling deploy, 0.27 and 0.28 workers compute different addresses for one physical
    table.
  - With Malloy pinned (D5) the SQL is the same, so either build's contents equal live.
  - But an incremental refreshed alternately by both versions reseeds on every alternation.
  - _[2026-12-17 decision: the control plane meets this a different way, accepted as an alternative to the rule above.]_
    - **The rule it replaces.** It does not gate build workers by release.
    - **What it does instead.** Its replan-after-upgrade pass waits until every serving worker
      reports the same release. Then it replans every version whose plan was stamped by a
      different release, where the stamp records the release of the worker that planned it.
    - **The result.** A table that an old-release worker builds during the roll is rebuilt once,
      after the roll. That costs one duplicate build for anything built during the roll, which takes
      minutes.
    - **The bound.** Reseeding on alternation, the concern above, lasts only as long as the roll.
- The host reclaims nothing until the A2 builds commit, and then only by physical table.
- **A host that reuses physical names across addresses** (as standalone Publisher does) must delete
  every A1 *entry* naming a table once that table's A2 build commits. Otherwise, once a 0.28.x
  release moves Malloy, a rollback would bind an A1 entry over a table built from other SQL.
  - The control plane does not reuse names: every address gets its own table, and its sweep marks
    the old rows DROPPED. So for Credible this rule is met by construction.

**Telemetry.** Each rebuild is reported under an existing step reason, extended with a value
`address_scheme_changed` (name with the PR). An operator can then watch the flip drain to zero.

### 4.4 Rollback to 0.27.x

**Rolling back means rebuilding again, under 0.27's addresses.**

- 0.27 computes the old addresses (A1) and finds no entry at them. That holds for every table 0.28
  built.
- So every stored source answers live and rebuilds on its next run.
- Every incremental reseeds: the ledger rows now name A2.
- The physical tables are the same names, so nothing is orphaned.

The cost equals the flip's. Roll forward again and the same holds a third time.

**Hosts.**

- _[2026-12-17 decision: superseded. The hold is not built, so on Credible a rollback rebuilds cold, with no window in which it is cheap. Rev 11's text follows.]_
  **With the offered rollback-window hold,** a rollback within the window costs little on Credible.
  The old tables still exist, and once anchors move back to the old addresses, 0.27 workers bind
  them again. They have not been
  refreshed since the flip, so their freshness bounds decide when they rebuild. Without the hold, a
  rollback rebuilds cold again.
- A host that reuses physical names must have deleted A1 entries as each A2 build committed (§4.3).
- 0.28's echoed ledgers name A2. The control plane looks echoes up by the current plan's address,
  so it sends none to a rolled-back worker. Any other host must either roll back to a 0.27.x that
  carries #2557, or stop echoing ledgers first. Otherwise a 0.27.x without #2557 answers **400** to
  every run that echoes one. _[0.28.0 retarget: #2557 shipped in 0.26.0, so every 0.27.x carries it; the caveat
  matters only for a rollback to a release before 0.26.0.]_

_[2026-12-17 decision: the rollback hold is not built. On Credible, as on any host, a rollback from 0.28.0 rebuilds every stored table cold, and every incremental reseeds a second time. No window makes it cheap. The cost is accepted.]_

The upgrade guide states all of this plainly. Plan the flip as one-way.

### 4.5 D13 and D14 (not taken, 2026-12-17)

**Decision (the maintainer, 2026-12-17): neither D13 nor D14 is taken.** The reasons are a small footprint, a one-time bounded rebuild, and no transitional protocol surface. This supersedes their 2026-12-14 approval. Rev 11's options follow for the record.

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
  - **Cost:** about +300 to +400 lines of source, plus specs. **Recommended: yes**, with this gate.
    It removes the largest cost of the flip, and its safety argument is SQL equality, which the gate
    checks rather than assumes.
- **D14 (option b): a refuse-declared source keeps serving its old table until the new address
  binds.**
  - **The problem.** These sources are never live, so under a cold rebuild they refuse their readers
    from the flip until their rebuild commits.
  - **The proposal.** For these sources only, the old table may be bound under the new address. This
    is the `builtAs` move rule (§4.3): it binds only when the old entry's `builtAs` (for a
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
  - **Recommended: yes.** It turns an outage window into a freshness-bounded one.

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
    values, by R4, so it must not trigger re-embedding. The host keeps reusing READY indexes across
    the replan, and re-embeds only when an index's own value-query fingerprint changes. A spec
    asserts that the index fingerprints in the plan are byte-identical before and after the flip on
    the corpus.
  - The host verifies that READY indexes are reused, which is item 7 on their own list.

- **K-E generations.** Generations are numbered per address, so A2 starts a new sequence. A host
  must not compare generations across the flip.
- **Drop guard and reclaim.** Both match by physical or leaf name (`reclaimer.ts` l.1550–1560).
  Archived manifests still hold A1 entries naming the same physical tables, and those still count as
  in use. No change is needed.
- **Freshness.** Every stored table's `builtAt` is new after its rebuild. Until then the source is
  answered live.
- **`builtFrom` and contracts.**
  - After the rebuild, every `builtFrom` names A2.
  - `contractDigest` (`domain/column_contract.ts` l.448) hashes each column's `spelledType`. An
    upstream rebuilt by a release that respells a type moves it, and its readers rebuild. That
    over-invalidates, which is safe.
  - A release-aware comparison is a possible later refinement. It is not part of this work.
- **The over-stored proof** (`plan/over_stored_proof.ts`). Its address-equality check becomes
  tautological under text addresses. The comparison of compiler key and SQL within the variant
  compile becomes the mandatory check.
- **`address_shared_across_connections`** stays, applied to compiler keys (`withheldKeysOf`).
- **Package planning (H).** There is no data dependency. Only separate golden windows are needed.
- **The delta planner's D2** (marker in the manifest entry) is independent. Incrementals reseed at
  the flip either way.

## 6. Wire, upgrade guide, PRs, size

**Wire changes** (names come with the PR):

- `addressScheme` on the plan and on manifest entries;
- the step-reason value `address_scheme_changed`.

**Changed meaning.** A stored `sourceEntityId` is package-scoped and Malloy-independent. The
build-plan route says "its connection's identity", not "digest".

**Upgrade-guide rows (`docs/upgrading-to-0.28.md`).**

| Who | Row |
| --- | --- |
| Authors | Every stored table rebuilds once after the upgrade. Incrementals reseed. Until rebuilt, a source answers live, and a source declared `freshness.fallback="refuse"` refuses. |
| Operators | Size and stagger the rebuild (§4.2, §4.3). Drain builds before upgrading. Rollback to 0.27.x rebuilds everything again. |
| Operators | The principal is no longer part of a stored table's identity. A connection whose principals see different rows must not use stored tables, or must be split into separate connections. |
| Hosts | Plan ids change. Stagger the rebuild per package and connection, in dependency order, with refuse-declared sources first. After each A2 build commits, delete that table's old-address entries; reclaim tables only by physical table. Do not run builds from 0.27 workers once the flip starts. Before rolling back to a 0.27.x without #2557, stop echoing ledgers. The `fingerprint` no longer feeds stored addresses. |
| Everyone | From now on, a Malloy upgrade rebuilds stored tables only when a release note names an epoch bump for that dialect. |

**PR sequence.** The release gates:

- **G1:** the skew branch is merged.
- **G2:** the service team has answered (below).
- **G3:** Address 2 is complete.
- **G4 (pending the maintainer; only if D13 or D14 is taken):** the control plane's rollback-window hold on superseded drops
  has shipped. D13's copy and D14's serving both need the old table to still exist.
  _[2026-12-17 decision: neither D13 nor D14 is taken, so G4 is not a gate, and the hold is not built. The gates are G1–G3.]_

If G1, G2 or G4 slips, the flip moves to 0.29. Nothing else in 0.28 depends on it.

1. **Address 1: one module** (0.27.x, no behaviour change).
   - Moves `connectionIdentityOf` and the extract hash into a shared module.
   - Pins extract addresses byte-identical.
   - Fixes `extract_name.ts`'s header.
2. **Address 2: computed, not used** (0.27.x).
   - Adds `sourceColumnReads`, `addressSpelling/1`, `connectionDefaults/1`, stored identity with
     its six classes, and the text address.
   - Adds the deletion oracle, the mutation specs, the golden CI rule, the givens invariant, the
     mandatory compiler-key check, and the corpus rebuild-count spec.
   - Adds a structural spec that **only the shared address module produces production addresses**:
     - no other module calls `makeDigest` or `createHash` to produce a `sourceEntityId` or an extract
       address;
     - every plan, build, bind and serve path takes the address from the plan.
     - The spec is an import and AST check over `packages/server/src` outside test helpers.
3. **Address 3: the flip** (0.28.0, breaking).
   - `sourceEntityId` becomes the text address. The digest and `namesColumn` fold code is deleted.
   - Adds the `address_scheme_changed` reason, the one-release leftover sweep, and the
     sticky-name reclaim spec.
   - Updates the operator-constraint docs, the upgrade guide and the README's "Connection identity"
     row.
   - Re-baselines the goldens once, and captures `addresses.v0.28.0.json` and `stored.v0.28.0/`.

There is no fourth PR: nothing transitional is left to delete. _[2026-12-17 decision: D13 and D14 are not taken, so their transitional pieces are never built, and no removal PR is needed.]_

**Net line estimate** (order of magnitude): about **+800 to +1,100 source**, +1,600 specs and
fixtures, and +350 docs.

| Counted | Source |
| --- | --- |
| `sourceColumnReads` | +200 |
| `addressSpelling/1` (`native_synonyms.ts` is 325 lines, plus `spelledType`) | +350 |
| Stored identity, the six classes, `connectionDefaults/1` | +250 to +350 |
| The text address for stored kinds (reusing the extract walk) | +150 to +250 |
| The mandatory compiler-key check in `over_stored_proof.ts` | +50 |
| `addressScheme` wire fields (`api-doc.yaml`, SDK types) | +50 |
| The `address_scheme_changed` reason, the leftover sweep, the rename lookup by identity | +100 |
| The proposed principal-mismatch warning (if taken) | +80 |
| D13, the ledger map and `seedFrom` copy (if taken) | +300 to +400 |
| D14, refuse sources keep serving their old table (if taken) | +150 |
| `builtAs` and its exception to `builtAddress` (only with D14) | +60 |
| Package-file content hashing (reusing the extract's) | +60 |
| Deleted: the `namesColumn` fold, `canonicalType`, the digest preimage | −150 to −250 |

The deletion is modest. The connection digest stays for the compiler key (BuildID) and for the D3
fallback, and `address_shared_across_connections` stays too.

The adoption design (revisions 2–5) was roughly 1,500 lines more source. All of that is gone.

## 7. Risks and decisions

| Id | Risk | Guard |
| --- | --- | --- |
| R1 | The walk misses an input | The deletion oracle and the mutation specs. Bump the scheme on any walk change |
| R2 | Sources whose text differs but whose SQL is the same share a compiler key | The fold-case handling; a `sameBuildStoredApart` spec |
| R3 | A release changes results without a bump | The CI rule, the two captures, nightly hammer |
| R4 | A host reclaims by entry and drops a rebuilt table that shares the physical name | G2 answer. Hammer fault injection |
| R5 | The flip's cost or live load is larger than planned | The corpus count spec and the per-deployment sizing (§4.2). Staggering (§4.3) |
| R6 | A principal-dependent connection serves one principal's rows to another | The operator constraint (§1.3) in the docs, release notes and OpenAPI; the proposed principal-mismatch warning; G2 question 6 |
| R7 | A rolling deploy alternates builds between 0.27 and 0.28 workers | Release-gated build workers and held fires (offered by the service team) (§4.3) |
| R11 | An environment-wide fingerprint makes any connection edit rebuild every table | Per-connection identity derived by Publisher (D15). The fingerprint is ignored by the address |
| R12 | A full reindex at the flip OOM-loops the host's index pipeline | Indexes are not re-embedded for `address_scheme_changed` rebuilds. Index fingerprints are pinned unchanged (§5) |
| R8 | A rollback doubles the cost, or binds a stale A1 entry | Stated plainly. The flip is planned as one-way. Hosts delete A1 entries after each commit |
| R9 | A Malloy change to field usage moves addresses | The address capture fails on the bump. Epoch bump |
| R10 | Engine semantics change under identical SQL | Not covered, as today |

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
   - incrementals reseed (D13);
   - `persist_dependency` is rewritten;
   - the extract generation counter restarts per address;
   - index identity is unaffected, but READY reuse must hold (§5);
   - C2's `upstream_entry_ids` is not implemented on their side.

**Still open with them:**

- adding a replan after a connection edit (their gap; cheap under per-connection identity);
- building the five offered items before the flip.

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
  - §1.5 (givens) added, with file and line references on `06f491099`.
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

## Decisions

**Taken** (the maintainer, 2026-12-13 and 2026-12-14):

- **D1** A cold rebuild at the flip. General adoption is out.
- **D2** Package scope. Required.
- **D3** A connection with no identity uses the driver's secret-free digest (`digest:`), never the
  host fingerprint.
- **D4** Epochs per dialect.
- **D5** Pin Malloy for 0.28.0.
- **D6** Files are hashed by path. The original form; see the pending revision below.
- **D7** Names come with the PR.
- **D9** Removed (moot under D1).
- **D10** The principal is never hashed; session fields are. The operator constraint is documented.
- **D11** Gated on G1–G3, with a fallback to 0.29.
- **D12** Dropped. A fold bump is a staggered rebuild.
- **D8** Not a decision any more: the namer keeps its physical name automatically.

**Pending the maintainer at rev 11.** D6 (revised), D15 and the warning were approved on 2026-12-14. G4, D13 and D14 were approved on 2026-12-14, then reversed on 2026-12-17: none is taken (§4.5). Each item keeps the author's recommendation as written:

- **D6 (revised).** Hash package files by content for immutable published versions, computed at
  publish, with the version id folded in past the caps. Other packages keep path hashing (§1.1).
  **Recommended: yes.** It closes the regression where version 2 serves version 1's table.
- **G4.** If D13 or D14 is taken, gate 0.28.0 on the control plane's rollback-window hold.
  **Recommended: yes**, if either is taken.
- **D13.** Carry incremental ledgers across the flip through `previousSourceEntityId`, with the full
  gate and a deep copy on hosts. It restores the ledger half of the rejected adoption (§4.5).
  **Recommended: yes**, knowingly. It removes the flip's largest cost.
- **D14.** Refuse-declared sources keep serving their old table until rebuilt, through
  `builtAddress` plus a `builtAs` exception, transitional (§4.5). **Recommended: yes.** It turns an
  outage into a freshness-bounded window.
- **D15.** Publisher derives the per-connection identity, under a frozen `storedIdentity/1`.
  **Recommended: yes**, rather than a per-connection fingerprint sent by the host.
- **The principal-mismatch warning** (`stored-built-by-other-principal`). **Recommended: yes**, as a
  warning only.
