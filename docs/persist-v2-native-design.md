# Planning `#@ persist` natively in the v2 planner

> **Status (2026-12-17): shipped.** The persist flip this page designs has landed:
>
> - #2085 planned `#@ persist` in the v2 planner and deleted the v1 walk.
> - #2395 made `#@ persist` on a source a synonym of `#(materialize)`; 0.28.0 fails the load on a
>   positive `#@ persist`. It also deleted the flip's parity specs.
>
> The parts marked "in progress on #2078" are on `main` as well.
>
> **Its gate labels are this flip's alone.** Step G1 and step G4 are steps of the 0.13 cutover. G3 is
> Credible's GC review, which is recorded below as confirmed. None of them is a gate of the 0.28.0
> **address flip**, whose gates G1–G3 are in [addressing-design.md](addressing-design.md).
>
> Below is the design as decided, unchanged.

Original status: **decided, not yet implemented.** Requested 2026-11-28. Decisions
D1–D10 were taken the same day; they are recorded in [Decisions (2026-11-28)](#decisions-2026-11-28).
Re-checked against `origin/main` at `35dcd26d2` (after #2072, #2073, #2075 and #2076). Code is
cited by file and symbol; a line number is given only where a symbol does not pin the spot, and is
correct at that commit. Paths are under `packages/server/src/service/materialization/` unless they
name another root.

Items marked **Signed off** are new contract values or behaviour changes approved with the
decisions. Section 7 lists all of them.

## Summary

`#@ persist` on a query-shaped source is still planned by the v1 walk. That walk is Malloy
core's persistence walk (`getBuildTargets`) run over each author file. Where a file lacks
`##! experimental.persistence`, it runs over a flagged build copy of the file
(`plan/v1_build_companion.ts`). Every other kind of table is planned by v2 legs: `#(materialize)`,
`#(rollup)`, and `#@ persist` on a view or a named query. Serving moved onto v2 in 0.13 (the
served copy and the rollup leg). Planning did not move.

This design moves `#@ persist` planning into a v2 **persist leg** and deletes the v1 code. The
persist leg follows one ownership rule for every leg:

- **One leg owns each `sourceID`.** An own `#@ persist` on a query-shaped source belongs to the
  persist leg. An own `#(materialize)` belongs to the materialize leg. Both on one source stays
  malformed.
- **An inherited-only `#@ persist` never creates a table.** Such a source is a chain over its
  base's table. It gets a table of its own only with its own `#(materialize)`, which the
  materialize leg builds over the base's stored table (the #2004 machinery).
- **An own `#@ persist` on a table-shaped source stays `persist-not-materializable`.** It is
  malformed and fails the package load, word for word as today.

The persist leg plans each source through its own **generated companion**, as the view, query and
rollup legs do. The companion is compiled over the author's files with source-level `#@` lines
blanked, and it declares one build source per persisted source, presented as the author's source.
The leg still asks Malloy for each build source's `BuildTarget` (D1), so content addresses and
physical table names stay as they are. Two parity gates prove that before the flip: every address is
unchanged, and every chained build still reads its persisted upstream's table. What goes is
everything core's walk decides today:

- which sources persist;
- that an extension claims its base's table;
- the refusal of a `#(materialize)` placed on that extension;
- the backstop that guesses which sources core dropped without saying so.

The flag stops mattering to authors. Planning failures are isolated per **source** (decision A): one
source that cannot be built never omits its siblings.

There is **no runtime switch** (D3). The v1-to-v2 comparison runs only in CI and in the service's
conformance job:

- the required `--plan-diff` on the managed host's PR that bumps `publisher_version`;
- a `publisher_ref` dispatch input for shadowing candidates;
- the daily job on Publisher `main` as the early warning.

The flip is a code change in one release, **the flip release**. The maintainers do not consider any part of
this design breaking, D9 included. Everything pending ships in that release: the gtme fixes
(#2075 and #2076, merged; #2077, open), the harness and containment from #2078, and the flip. That release also carries:

- lifting the `storage=` persist-over-`#(materialize)` refusal (D6);
- making `#@ preaggregate` a deprecated synonym of `#(rollup)`, read by the rollup leg, with the v1
  synthesis and classifier deleted (D8);
- removing `materialize.enabled`'s off position, which ships in this release and is not treated as
  a break (D9);
- one shape predicate everywhere (D10);
- deleting the v1 walk.

The one temporary piece is a bind rule for manifests named after inherited-only extensions (D4). It
ships in that release and is deleted once every cell has replanned. (It shipped in 0.18.7 and has
since been deleted; see step 3 of section 5.)

## 1. Where `#@ persist` is planned today

### The v1 walk

`collectModelBuildPlan` (`plan/build_plan.ts`) plans one compiled model in two stages:

1. `collectGeneratedTables` runs the v2 legs: the `#(materialize)` companion, the
   persisted views and queries, and the rollups. Each compiles a generated companion that
   carries the flag itself, so the author's file never needs it (its doc comment says so).
2. The v1 tail runs:
   - `v1PlanModel` chooses the model to walk: the author's file when it declares the
     flag, otherwise the build copy from `compileV1BuildCompanion` (`plan/v1_build_companion.ts:60`).
     Its comment says why: core's `getBuildTargets` throws on an unflagged model,
     which would abort the whole package's plan. The `##! experimental.persistence` check is in
     core (`node_modules/@malloydata/malloy/dist/api/foundation/core.js:1118`, Malloy 0.0.436).
   - `runtime.getBuildTargets(model)` walks every `#@ persist` source the model reaches.
     `plannedSources` (`plan/addressing.ts`) keeps them, including the unbuildable ones.
   - `reportPersistLineFindings` turns core's `tagParseLog` into findings. Then
     `detectDroppedPersistSources` names every source that carries a `#@ persist` line but
     is missing from core's targets. Each such source becomes a malformed `persist-not-materializable`
     finding (in `reportPersistLineFindings`). Its own doc comment calls it a backstop for a gap in
     core's walk.
   - `planV1PersistSources` records one `kind: "persist"` table per planned source. It
     records the annotation findings, the `storage=` over `#(materialize)` refusal and the gate
     classification (`classifyPersistSourceGate`).

`plan/README.md:17` still lists the `persist` kind as planned by "the v1 walk
(`collectModelBuildPlan`)".

### What the 0.13 cutover moved, and what it left

The cutover had three parts:

- **#1693** designed the cutover.
- **#1703** (steps 6a–6e) bound v1 database tables on the served copy, keyed by content address
  (step G1). Step 6d added the v1 build companion so that an unflagged file plans. The spec
  `plan/v1_build_companion_corpus.spec.ts` is the gate that pins that no address moved.
- **#1713** (6f–6g) turned the cutover on and deleted the storage serve shape.

The release notes record the result (`RELEASE_NOTES.md`, the three `[0.13.0]` v1-cutover sections). Serving became v2.
**Planning stayed on core's walk.** The cutover only extended the walk to unflagged files.
`docs/materialization-v2-plan.md:132` states the intent this design ends:

> A v1 `#@ persist` on a query-shaped source keeps core's meaning.

### What already exists in v2 for persisted upstreams

- `chainReachesPersisted` (`plan/materialize_plan.ts:2457`) treats an own `#@ persist`, and an own
  `#(materialize)`, as a stored upstream that a chain builds over. The cross-file walk uses it
  (`crossFileParents` and the stop rule of its walk, `plan/materialize_compile.ts`).
- #1998 builds persisted views, named queries and rollups from their upstream's stored table, or
  refuses them at plan (`upstream_table_unusable`). Addresses stayed the same, pinned in a test.
- #2004 builds a `#(materialize)` extension over its parent's stored table, or refuses it at plan.
  The link is made by `chainVerdict` (`plan/materialize_plan.ts:2158`). Today it only links to a
  parent that has a `MaterializePlan`.

### What core's walk costs

1. **Core decides membership.** Core reads `#@ persist` through the whole annotation chain. An
   `extend` of a persisted query source therefore inherits the line and is planned as its own
   persist source. Two consequences follow:
   - A `#(materialize)` on that extension is refused `inherited_persist`
     (`plan/materialize_plan.ts:1488-1500`). Credible's gtme `deals` is this case.
   - The extension inherits `name=` as well. The name comparisons in `foldDistinctTableNames`
     (`plan/addressing.ts:697`, comment at `:666-671`) must then sort out tables that two sources
     claim. The author's way out is a `name=` of their own on the extension.
2. **Core's silence needs a backstop.** Core plans nothing for a source shape it does not persist,
   and says nothing. `detectDroppedPersistSources` finds those sources by difference, reading
   `declares(...)` over the annotation chain. An inherited line therefore triggers it as well as an
   own one.
3. **The flag, and blast radius.** The build copy fixes the flag. If the copy fails to compile, the
   file's sources are omitted (`v1_build_companion_failed`, `OmittedSource.reason` in `api-doc.yaml`). Any throw
   in `collectModelBuildPlan` still discards the whole package plan:
   - On the load worker, one model's error becomes `planError` (`src/package_load/package_load_worker.ts`,
     where the model's plan is collected), and that error then fails the whole plan when the parts
     are merged.
   - On the main thread, `collectPackageParts` (`plan/build_plan_compile.ts`) has no
     per-model catch.
   - A package with no plan binds nothing (`serve/bind.ts:83`, `build_plan_unavailable`).
4. **Core cannot see v2 tables.** A `storage=` `#@ persist` over a `#(materialize)` table in its own
   destination is refused (`persistOverMaterializedReason`, `plan/downstream_upstreams.ts`;
   `RELEASE_NOTES.md`, the `[0.17.3]` fix for this shape). The refusal exists because core's walk cannot order the persisted
   source after that table.
5. **Three shape predicates disagree.**
   - Core persists `query_source` and `sql_select` (`isPersistableSourceDef`, `malloy/dist/model/malloy_types.js:518`).
   - `reachedUpstreams` (`plan/downstream_upstreams.ts`) counts only `query_source` by default. #2076
     (merged) added a `{ persistedSql: true }` option that also counts `sql_select`, used only by
     `chainedStringReads` (`plan/build_plan.ts`). Every other caller still misses a persisted
     `.sql()` upstream: a view or rollup over one does not see it as an upstream.
   - `detectDroppedPersistSources` uses a third rule: whatever core left out.

## 2. Fixed positions

These are the maintainers', and the design treats them as constraints:

- `#@ persist` on a query-shaped source, a named query and a view is correct and supported
  indefinitely. Sources are materialized with `#(materialize)`. Metrics roll up with `#(rollup)`.
  `#@ preaggregate` is deprecated. Since D8 (revised) it is a synonym of `#(rollup)` that warns; it
  does not fail the load. The authoring rule is unchanged: docs, skills and examples use `#(rollup)`
  only.
- `persist-not-materializable` keeps today's tier, message and load failure, and does not weaken.
  Only an **own** `#@ persist` on a table-shaped source produces it.
- One leg per `sourceID`. An inherited-only `#@ persist` never creates a table.
  `inherited_persist` goes away, except where ownership is genuinely ambiguous.
- The general rule: an invalid annotation fails publish and load. Only a valid declaration that
  cannot be built is refused.

## 3. The design

### 3.1 One ownership rule

A single function, `tableOwnerOf(sourceID)`, lives in `plan/declaration.ts`. That file is already
"the one reader of materialization's annotations" (`plan/README.md`). Every planner, and X1, reads
the function instead of its own copy of the rule. Today the rule is spread across five places:

- `declaresOwnPersist` and `inheritedPersist` (`plan/materialize_plan.ts:252-297`);
- `declaresOwnPersist` (`plan/addressing.ts:560`);
- `reachedUpstreams`;
- `chainReachesPersisted`;
- `detectDroppedPersistSources`.

The function reads only the source's **own** notes, through `declaredNotes` (governance
`declared_notes.ts`). It reads the shape with core's own predicate: `query_source` or
`sql_select`, as `isPersistableSourceDef` does.

Rows are tried in order, and the first that matches decides, so one leg owns each `sourceID`. The
unattributable row comes first: every row after it depends on attribution, so those rows apply only
when `tableOwnerOf`'s attribution is `own` or `inherited`. A `#(materialize)` source whose `#@ persist`
cannot be attributed is therefore refused as `inherited_persist` (D5), never taken by the
materialize row. The row also requires the chain to declare `persist`: a source with no `persist`
anywhere is never refused just because some other `#@` note, such as `#@ queryMetadata`, cannot be
attributed or throws on read. Such a source falls through to the later rows.

| Own notes, and the chain                                                                                                                                            | Shape        | Owner and outcome                                                                                                                                                             |
| ------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| the chain declares `persist` (`declares(chain, "@", "persist")`), and own and inherited notes cannot be told apart                                                  | any          | refused alone, answered live (see decision [D5](#decisions-2026-11-28))                                                                                                  |
| own `#(materialize)`, and no own `#@` note writing the word `persist`                                                                                               | any          | materialize leg (unchanged). This holds whatever other own `#@` keys it carries (`queryMetadata`, `name=`), even when its chain declares `persist`                            |
| own `#(materialize)`, and an own `#@` note writing the word `persist`                                                                                               | any          | malformed `materialize-invalid` ("declare one or the other", `plan/materialize_plan.ts:1482-1486`), keyed on the word `persist`, unchanged                                    |
| no own `#(materialize)`; the chain declares `persist`; an own `#@` note writes `persist` or a table-changing key (`name`, `storage`, `refresh`, an incremental key) | query-shaped | persist leg                                                                                                                                                                   |
| the same                                                                                                                                                            | table-shaped | malformed `persist-not-materializable`, which fails the load (unchanged)                                                                                                      |
| no own table-changing note, and the chain reaches a stored source                                                                                                   | any          | no table. The source is a chain over that table, served by the served copy re-rooting the stored source in its chain                                                          |
| anything else: own notes write only `queryMetadata` or nothing, and no stored source is reached                                                                     | any          | not a table: no leg claims it, and it loads unchanged. `queryMetadata` is read off the author's source on live queries (`composeDeclaredQueryMetadata` in `service/model.ts`) |

The "cannot be told apart" row is the only "genuinely ambiguous" case. It happens when an annotation can be read but
its notes cannot be attributed to the source's own statement. That is the identity rule in
`declared_notes.ts`, known limitation 4 in `docs/materialization-v2-plan.md`.

**A new signal.** Today nothing reports that case. `declaredNotes` has no "ambiguous" outcome: it
returns the notes it attributes to the source, so an unattributable note just goes missing.
`declaresOwnPersist` in `plan/addressing.ts` fails open on a throw, counting the source as
declaring. `tableOwnerOf` therefore needs a three-way attribution from `declared_notes.ts`: `own`,
`inherited` or `unattributable`. `unattributable` covers a chain note that matches neither the
source's own statement nor a declaring source's, and a read that throws. A throw no longer counts as
"declares".

**What makes a source own.** The persist test applies only to a source without its own
`#(materialize)`; a `#(materialize)` source is decided by the first two rows. A source is **own**,
and so the persist leg's, when both hold:

- its chain declares `persist`, tested with `declares(chain, "@", "persist")` in
  `plan/declaration.ts`. That is `routeHasKey`, the reader `inheritedPersist` and
  `notesDeclarePersist` already use. It is Malloy's own parse of the whole route (`parseAsTag`),
  so a `#@ -persist` is honoured as core honours it, and a line that reads the environment still
  counts. It is **not** `readRouteIfAny`: `parseRouteTag` (`service/motly.ts`) drops the whole
  `#@` route when any line has an `@env.` reference. A source with `#@ persist name=@env.X` would
  then read as not own, never be validated, and load, where v1 fails it
  (`persistDeclarationProblems` → `ENV_REFERENCE_REASON` → `persist-invalid`). `readRouteIfAny` is
  used only to read values;
- an own `#@` note writes `persist` or a key that changes the table: `name`, `storage`, `refresh`
  or an incremental key.

Route keys written without the word `persist` (`#@ name=x`, `#@ storage=y`) are top-level sibling
tags on the `#@` route, and in v1 they override the name and placement a source inherits. So an
extension that writes `#@ name=x` under an inherited `#@ persist` is own and keeps its own table,
exactly as in v1. `queryMetadata` never counts. Any source may carry `#@ queryMetadata`
(`docs/query-metadata.md`). It is read off the author's source on live queries and moves no
address, so writing it claims no table:

- a table-shaped source with `#@ queryMetadata.team=…` and no `persist` loads unchanged, and is never
  `persist-not-materializable`;
- a query-shaped source with only `#@ queryMetadata` gets no table;
- a `#(materialize)` source with an own `#@ queryMetadata` or `#@ name=` stays the materialize
  leg's, even when its chain declares `persist`, because the persist test never applies to it. The
  "both" row stays keyed on the word `persist`, as `declaresOwnPersist` in
  `plan/materialize_plan.ts` keys it today.

E1's "no own `#@` note" uses this same test: an extension is inherited-only when `tableOwnerOf` does
not find it own. Parity cases pin each bullet above, plus the `#@ name=x` extension (4.1, item 6).

**"Refused alone" must hold against address dominance (D5).** An unattributable source can share
its base's address. The database tier refuses an address any source on it is refused for
(`refuseDatabaseTablesSharedWithARefusal`, and the bind's per-address eligibility), which would
refuse the base too. So an unattributable source gets a `refusedSources` entry under its own
`sourceID` but no `TablePlan`: it holds no address and takes no part in address dominance. A spec
pins that the base stays planned and built.

The serve side does not read `refusedSources` for this. An unattributable extension is served the
way every inherited-only extension is: through the served copy's kept text over its base's re-rooted
table, with the same rows as live and its gate grafted and proven at read. "Refused alone" therefore
means it has no table of its own, not that its queries skip the base's table.

### 3.2 The persist leg

**Where it lives.** It gets its own planner, `plan/persist_plan.ts`, and a compiler,
`plan/persist_compile.ts`. That is the same split as `materialize_plan.ts` and
`materialize_compile.ts`, and as `persisted_view.ts` and `persisted_view_compile.ts`. It is called
from `collectGeneratedTables` beside the other legs. It is not gated on `materialize.enabled`, because that switch's off position is removed first, in the same release (D9). The `TableKind`
stays `persist`. Run, bind, telemetry and the wire read the kind off the table
(`plan/README.md`, "Nothing downstream derives a kind"), so none of them changes.

**What it plans, per model file.** Following the persisted-view leg's rule, a source is planned
only in the file that declares it (`plan/persisted_view.ts:33-35`). The declaring files are every
file that declares a selected source reachable from a listed model, not only the listed models.
`listPackageTree` (`src/utils.ts`) skips dot-directories, so a source declared in a dot-directory
file is in no model list. v1 still plans it when a listed model imports it, so v2 does too, as
follows:

- **Its own compile is the context.** The leg compiles the dot-directory file itself, the same way
  it compiles a listed declaring file. That compile's `modelDef` and materializer are what
  `classifyPersistSourceGate` reads, and its `##` layers give freshness and `queryMetadata`. Under
  decision B these are the declaring file's facts; where they differ from v1's last importer, that
  is `E10_declaring_file_layers`.
- **String reads stay as in v1.** v1 never runs `chainedStringReads` for such a source: it runs only
  when the walking model is the declaring one, and otherwise copies `parts.tables[sourceID]`
  (`planV1PersistSources`, `plan/build_plan.ts`), which for a dot-directory source is unset. So v1
  plans it with no string reads and leaves the judgment to the build. v2 keeps that: no string reads
  at plan for a dot-directory source.
- **If its own compile fails,** its sources are omitted as `persist_companion_failed`, never
  planned silently from an importer's compile.

The address-parity corpus gains such a case.

1. **Selection.** Take every source declared in this file that `tableOwnerOf` assigns to the
   persist leg. Report the table-shaped ones as `persist-not-materializable`, with the same message
   text as `reportPersistLineFindings` writes it today. The leg reports these itself, from the ownership rule.
   It no longer infers them from what core left out.
2. **Validation, before any compile.** Run the line checks the walk runs today:
   - `persistAnnotationFindings` and `persistDeclarationProblems` (in `planV1PersistSources`);
   - `persistNameProblems` read from the raw text (in `collectGeneratedTables`);
   - unparseable lines, reported through `plan/declaration.ts`'s `readNotes`, as the view and query
     legs report them. These replace core's `tagParseLog`.

   Each of these is malformed and fails publish and load, as now.

3. **Compile: the persist companion (D2), in the declaring file's own scope (decision A).** The leg
   generates one companion per declaring file, with one build source per selected source. Like the
   persisted-view companion, it is never on disk and never in the package's model list
   (`plan/persisted_view.ts:17-24`). It compiles in a compile of its own, so the served author model
   is untouched. **The companion is used only for each source's `BuildTarget`**, meaning its address
   and build SQL. Every other fact is read off the author's source (step 5).
   - **It is the declaring file itself, extended.** It is an overlay of the author's text, served
     over the file's own URL, as the v1 build copy and the `#(materialize)` build copy are. Every
     source-level `#@` line is blanked. `##! experimental.persistence` is put on the first line, and
     the generated build sources are appended at the end, after a newline the generator always
     emits. Without that newline, a last line `// c` with no trailing newline swallows the first
     build source: no targets and no error.
   - It does not go through `import { … }`. The appended text is in the file's own scope, so it
     names every source the file declares, exported or not; `export {}` curation limits only what
     importers see. Files the declaring file imports are read with their own source-level `#@`
     lines blanked too.
   - **Positions shift by one line.** The flag line moves every declaration down a line, as v1's
     build copy does. Blanking keeps every other position. A finding or diagnostic located in the
     companion is mapped back by subtracting one line, as `reportPersistLineFindings` does for the
     build copy today. Findings are read off the author's compile in the first place (step 5), so
     this applies only to the companion's own compile diagnostics.
   - **Build sources.** For each selected source `s`, it appends `source: s__persist is s`. A
     parameterized source forwards every parameter, with the same types and defaults:
     `source: q__persist(p::string) is q(p is p)` for `q(p::string)`. Without that, the build source
     fails with "Argument not provided". The parameterized case is in the address-parity corpus;
     §3.4 already requires it to plan.
   - **It carries `s`'s full effective `#@` note chain** above `s__persist`, inherited notes first and
     then own, each note verbatim and in order. This does **not** affect the address. Core reads
     only whether `persist` is present (`checkPersistAnnotation`), so a bare `#@ persist` gives the
     same `buildId` and SQL. Every fact the route carries (`name=`, `storage=`, `refresh=`,
     incremental keys) is read off the author's source (step 5). The copy and a route-equality
     check are a **defensive check against a generator copy error**. The companion's resolved `#@`
     route must equal the author's source's, compared over `deriveAnnotationFields` and
     `declaredStorage` in `plan/persist_source_fields.ts`. If they differ, the source is omitted as
     `persist_companion_failed`.
   - **Per-source isolation (decision A).** Most per-source failures never reach a compile error.
     `getBuildTargets()` reports a source it cannot key (an unbound parameter, a given with no
     value) in `unbuildable`, which the wire omits as `unkeyable`, as today. The leave-out loop
     handles the rest, mainly parameter-forwarding and name-collision failures. If the companion
     does not compile and the diagnostic is inside an appended build source, that build source is
     left out and the companion is compiled again. This is the loop the chained build already uses
     (`materialization_build_session.ts`, `leaveOutFailing`), with the same bound. The source left
     out is omitted as `persist_companion_failed`, and its siblings plan.
   - **Every build source is accounted for, both ways.** Each appended build source must come back
     as a target or as `unbuildable`; one that comes back as neither is omitted as
     `persist_companion_failed`. And every target must be an appended build source. A target that
     is not one means a source-level `#@` line the blanking missed, and the whole companion fails
     closed (`persist_companion_failed` for the file's persist-leg sources). This invariant replaces
     the deleted backstop, `detectDroppedPersistSources`: rather than guessing what core dropped,
     the leg checks what it asked for, and that it got nothing else.
   - **What still fails closed:**
     - an author file that does not compile: nothing in it plans, as today, and the load reports
       the compile error;
     - a diagnostic outside the appended text, or one past the leave-out bound: the file's
       persist-leg sources are omitted (`persist_companion_failed`), never built from anything else;
     - a generated name that collides with a name the file already declares: that source is refused
       alone, as a persisted query's generated-name collision is (`persisted_query.ts`).
   - **Addresses.** A target's `sql` compiles the source's `query`, or for a `.sql()` source its SQL
     (core.js `_compileSQL`). An alias adds nothing to either, so the `sql` is expected to equal the
     author's source's `sql` byte for byte. The **address-parity gate** (4.1) proves that before the
     flip, rather than taking it on trust.
   - Because source-level lines are blanked, core sees exactly the leg's selection and no
     inherited-only extension. The flagless/flagged split, `v1PlanModel` and `v1_build_companion.ts`
     all go.
4. **Build SQL over persisted upstreams (the chained case).** Blanking also hides an upstream's
   `#@ persist` from the first compile, so core's `buildSQL(manifest)` would not substitute its
   table. A persist source that reads stored upstreams therefore takes the second compile #1998
   built for views and queries (`plan/over_stored_proof.ts:1-26`):
   - over a `#@ persist` upstream, the second compile keeps that upstream's own `#@ persist` line,
     so `buildSQL(manifest)` reads its table and the downstream's address stays equal (checked);
   - over a `#(materialize)` upstream, the upstream is re-rooted on its generated build source
     (`plan/stored_base_copy.ts`). This is what lifts the D6 refusal and serves D10's `.sql()`
     upstreams.

   The plan records the proof, so a run only reads the decision, and a source the proof fails is
   refused at plan (`generated_build_failed`), never built from raw. The **chained-build parity
   gate** (4.1) shows that every chained persist build in the corpus reads the same upstream tables
   and writes the same rows as under v1.

5. **Facts per table: read off the author's source (W1).** Every fact other than the `BuildTarget`
   is read off the **author's** source, in the declaring file's own compile: the model the load
   compiled, with its notes and positions intact. The leg builds a `PersistSource` view of the
   author's source def there, and attaches the companion's `BuildTarget` to it for addressing.
   `presentAs` already does the reverse for `#(materialize)`'s build sources (`plan/addressing.ts`).
   Attaching registers the author's source in `addressing.ts`'s `buildTargets` and `unkeyable`
   WeakMaps, which `plannedSources` fills for the sources core returns. So `buildTargetOf`'s fallback
   lookup holds for it, and so does `isUnkeyable` for a source the companion reported
   `unbuildable`.
   Placement, eligibility, gates, string reads, findings and edges all read that view, never
   `s__persist`. The readers depend on the source's own position and node:
   - `inheritedGivenTerm` and `persistAnnotationAt` (`plan/persist_dynamic_terms.ts`) anchor on the
     statement's `location` and on the `#@` note's `at`;
   - `chainedStringReads` resolves `map.node(source.sourceID)`, which is undefined for `s__persist`;
   - `reachedUpstreams` reads the source's own `#@` notes, which the companion blanks;
   - the eligibility checks read `compiled.tables[id].source`, which is the author's source;
   - `classifyPersistSourceGate` needs the materializer that compiled `modelDef`. On the companion,
     its fresh annotation chain could flip `attributed` and `inheritedRowFilter`.

   So these are the same calls the walk makes, on the source the walk reads: `plannedFacts`, the
   declaring model path, `chainedStringReads`, the eligibility checks and
   `classifyPersistSourceGate`. The author model is the **declaring file**, including for an
   imported source (decision B). The `persistOverMaterializedReason` refusal
   (`plan/downstream_upstreams.ts`) is deleted (D6). The plan-diff compares the whole gate outcome,
   both keeping and refusal (`classification`, `attributed`, `inheritedRowFilter`), not only
   `gate.classification`.

6. **Edges: the nearest stored upstream.** Each planned source gets an edge to each stored upstream
   it reaches **without passing through another stored source**. Walking its definition, every
   path stops at the first `#@ persist` or `#(materialize)` source it meets. That is the rule core's
   `mkBuildTargets` applies, and the one `chainReachesPersisted` (`plan/materialize_plan.ts`) walks
   by. The transitive union `withDownstreamEdges` computes from `reachableSourceIDs`
   (`plan/addressing.ts`) would add `A → C` to an `A → B → C` chain, which v1 never lists. The
   persist leg therefore extends `withDownstreamEdges` with a nearest-stored cut, rather than using
   it as is. The edges among persist sources must equal core's `dependsOn` from the v1 walk
   (`sourceBuildsOf`). The plan-diff compares them.

   **Edges through an E1 source.** In v1, a downstream may name an inherited-only extension `E` as
   its upstream. In v2, `E` is not planned, and the nearest stored upstream on that path is its base
   `B`, at the same address. So the edge moves from `E` to `B`. That is expected and safe: `B`'s
   table is the table the edge always meant, since `E` was planned at `B`'s address. The plan-diff
   maps each E1 source's edges onto the retained source at its address, and requires that edge in
   the candidate.

7. **Isolation.** If the companion fails to compile or plan, the file's persist-leg sources become
   `omittedSources`, or the file goes in `omittedFiles` when the failure comes before selection.
   The failure is coded `persist_companion_failed` (**Signed off:** a new `OmittedSource.reason`
   value). `v1_build_companion_failed` becomes "retained, no longer produced". The leg catches its
   own throws, as `tryCompileMaterializeCompanion` does (`plan/materialize_compile.ts`), so no persist
   error can fail the package plan.

   **Per-leg containment, decided, in #2078** (`plan/leg_containment.ts`). Each leg runs against a
   checkpoint of the plan parts; a leg that throws is rolled back, its sources in that file are
   omitted under the leg's code, the error is logged once by its code, and a cancelled build still
   propagates:
   - `persist_companion_failed` ships now;
   - a failed `#(materialize)` leg also omits that file's views and rollups, which read its
     companion;
   - the model-level finding readers stay uncontained.

   **In progress on #2078** (not in `f00c7d5`): a malformed finding survives the rollback of a leg
   that threw, so an invalid annotation still fails the load; and `declaredPersistSourceIDs` lists
   only the file's own declarations as omitted, never imported names.

**What is still asked of Malloy core (D1).** Only `Runtime.getBuildTargets` over a generated,
flagged file, for each build source's `BuildTarget` (`sql`, `buildSQL`, `buildId`). Every v2 leg
already uses this primitive (`plan/materialize_compile.ts:890`, `:995`; `plan/rollup_compile.ts:710`;
`plan/persisted_view_compile.ts:1020`). Every address is a digest of `BuildTarget.sql`
(`plan/addressing.ts:376-411`). Publisher calls neither core's deprecated `Model.getBuildPlan` nor
`PersistSource.getSQL`. `Package.getBuildPlan` (`package.ts:1956`) is Publisher's own wire plan.
After the move, **the author's file never needs the flag**, and nothing core's walk decides about
the author's model reaches the plan.

### 3.3 Extensions of a persisted query source

This is the gtme shape, written as the model has it today. This is not authoring advice; new
sources use `#(materialize)`:

```malloy
#@ persist name="deals_including_deleted"
source: deals_including_deleted is crm.table('deals') -> { select: * }

#(materialize)
source: deals is deals_including_deleted extend { where: not is_deleted }
```

How the two planners treat it:

- **Today:** `deals` inherits `#@ persist`. Core plans it at `deals_including_deleted`'s address,
  because a query source's target compiles its `query` and an `extend` adds nothing to that
  (core.js `_compileSQL`; the `extend adds nothing` note in `run/shared_address_ownership.spec.ts`).
  The `#(materialize)` is then refused `inherited_persist`.
- **After:** `deals` is the materialize leg's. Its extension chain reaches `deals_including_deleted`,
  which the persist leg owns. `chainVerdict` then has to link to a parent that has no
  `MaterializePlan`.

**The change:** `chainVerdict` (`plan/materialize_plan.ts:2158`) and the cross-file parent walk
(`crossFileParents`, `plan/materialize_compile.ts`) take a narrow `StoredParent` record
instead of a full `MaterializePlan`. A `StoredParent` holds:

- `sourceID`;
- placement, meaning tier and destination;
- stored columns (`deriveColumns`, `plan/persist_source_fields.ts:27`);
- the incremental declaration;
- the parent `where:` terms left out of its build, which is always none for a persist parent,
  because its query is built whole;
- a pair layout, which is always absent for a persist parent.

Both legs produce a `StoredParent`, and the existing tier, incremental and term rules then apply
unchanged. The materialize build copy re-roots `deals_including_deleted` on its table (`materialize_build_copy.ts`).
`deals`'s `where:` is applied in its own build. **The new planning mechanisms are `StoredParent`,
the persist companion and its leave-out loop (3.2, step 3), the nearest-stored edge cut (step 6),
three-way attribution (3.1), the second compile over stored upstreams (step 4), and the D4 bind rule
(4.1, item 5). Everything else is selection.** It also removes the v1 trap: `deals` no longer inherits
its base's `name=` or claims its table. With `#(materialize)` it gets its own readable table or its
own `name=`. Without it, it has no table at all.

An extension with no annotation of its own (case 55 in the hammer suite,
`hammer/scenarios/mz-storage/55-extended-source-inherits-persist`) leaves the plan. It is served
the way `docs/materialization.md` already describes (an extension that inherits `#@ persist`
"builds nothing new … and is served from" its base's table; and the serve verdict's "read through
that base"): through its base's table, with
its own refinements applied at read. An extension with its **own** `#@ persist` (case 57,
`.../57-extend-persist-materializes-nothing-new`) is query-shaped and keeps its own table, unchanged.

### 3.4 `persist-not-materializable`, pinned

A parity spec, `plan/persist_not_materializable_parity.spec.ts`, comes with phase 0 (#2078),
written against today's planner. It must pass on the flip with only the changes this table marks. It
asserts the finding's code, tier `malformed`, the exact message text, the load failure, and the
build refusal (`run/materialization_service.ts:1360-1363`). The message branches on
`getMaterializeEnabled()`, and the spec runs both branches today. D9 deletes the off branch, so
"word for word" holds for the on branch only, and the flip deletes the spec's
`materializeOn: false` cases. It covers each case below:

| Case                                                                                    | Expected                                                                                                                                                                                                                                                                                    |
| --------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| own `#@ persist` on `t extend { where: … }` (hammer case 19)                            | malformed, load fails                                                                                                                                                                                                                                                                       |
| own `#@ persist` on `t extend { dimension: … }`                                         | malformed, load fails                                                                                                                                                                                                                                                                       |
| own `#@ persist` on `t` (a bare table source)                                           | malformed, load fails                                                                                                                                                                                                                                                                       |
| own `#@ persist` on a table-shaped unbound parameterized source                         | malformed, load fails                                                                                                                                                                                                                                                                       |
| own `#@ persist` on `q extend { dimension: … }` where `q is t -> { … }`                 | persists (query-shaped)                                                                                                                                                                                                                                                                     |
| own `#@ persist` on `t -> { … } extend { dimension: … }`                                | persists                                                                                                                                                                                                                                                                                    |
| own `#@ persist` on `conn.sql("…")` (hammer cases 62, 63)                               | persists: it stores the SQL's result                                                                                                                                                                                                                                                        |
| own `#@ persist` whose line has an `@env.` reference                                    | malformed `persist-invalid`, load fails, message word for word as today (`ENV_REFERENCE_REASON`). Ownership is tested with `declares`, which keeps the line (3.1)                                                                                                                           |
| own `#@ persist` on a query-shaped source with a parameter                              | a parameter its pipeline reads cannot be left unbound: Malloy does not compile it. One the pipeline does not read plans normally on the database tier, which is correct. On `storage=`, eligibility refuses an unbound one `free_parameter` (`plan/materialization_eligibility.ts:145-160`) |
| inherited-only `#@ persist` on a table-shaped extend of a table-shaped persisted source | **v1:** a second finding on the extend. **v2:** the finding is on the declaring source only, and the load still fails (expected class E5)                                                                                                                                                   |
| `#(materialize)` on an unbound parameterized table source                               | today refused `generated_build_failed`, which is a bug. Phase 1 changes it to `free_parameter` and updates this spec                                                                                                                                                                        |

### 3.5 Deleted in the flip release

These are deleted:

- `v1PlanModel`, `reportPersistLineFindings`, `planV1PersistSources`, `detectDroppedPersistSources`,
  `declaredPersistSourceIDs` and `sourceIDsWithNoteAt` (`plan/build_plan.ts`);
- `plan/v1_build_companion.ts`. Its corpus spec becomes the address-parity spec;
- `persistOverMaterializedReason` (D6);
- the internal `droppedPersistSources` field (`domain/compiled_build_plan.ts:94`,
  `domain/package_plan.ts`) and its golden key;
- the `inherited_persist` refusal, apart from decision [D5](#decisions-2026-11-28);
- the five copies of the ownership rule;
- the v1 `#@ preaggregate` synthesis, classifier and validation (D8). The line itself is still read,
  by the rollup leg, as a `#(rollup)` synonym;
- the off position of `materialize.enabled` (D9).

The D4 bind rule is added in that release and deleted in a later one.

## 4. Parity inventory

Every row is something the v1 walk does today, with its v2 home. "Unchanged" means the persist leg
calls the same function on the **author's** `PersistSource`, in the declaring file's compile (3.2,
step 5). The companion's build source supplies only the `BuildTarget`. There is one caveat. v1 walks a source once per model that reaches it,
and the **last** model to walk it wins: `planV1PersistSources` overwrites `parts.tables[sourceID]`.
The declaring model path is pinned to the declaring file. But freshness, `queryMetadata` and the
gate classification read the walking model's `##` layers and materializer. **Decision B, signed
off:** v2 takes them from the declaring file, a behaviour change for an imported source (class
`E10_declaring_file_layers`, section 7). The rows that are not "unchanged" are marked.

| What                                                                                                      | Where today                                                                                                                                                                                                                                | v2 home                                                                                                                                                                                                                                                                                                                                                                                                                            |
| --------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `name=`, `storage=`, database tier                                                                        | `placementOf` (`plan/declaration.ts:150`), `deriveAnnotationFields` and `declaredStorage` (`plan/persist_source_fields.ts:51`, `:61`), `persist.storageMode` (`settings/registry/storage.ts:119`)                                          | Unchanged: read off the planned `PersistSource`                                                                                                                                                                                                                                                                                                                                                                                    |
| `name=` validity                                                                                          | `persistNameProblems` (`plan/persist_annotation_validation.ts:103`), `tableNameProblem` (`:69`)                                                                                                                                            | Unchanged (step 2 of 3.2)                                                                                                                                                                                                                                                                                                                                                                                                          |
| Incremental: `refresh=`, watermark, `merge_key`, rolling terms                                            | `resolveIncrementalDeclaration` (`plan/incremental_declaration.ts:163`), `incrementalPolicyRejections` and `incrementalUnbuildableReason` (`plan/incremental_policy.ts:161`, `:178`), ledger keyed by address (`run/incremental_build.ts`) | Unchanged. The `incremental-shared-address` advisory (`plan/incremental_policy.ts:516`) no longer fires where an inherited-only extension was the other sharer (expected diff E3)                                                                                                                                                                                                                                          |
| Partitions                                                                                                | Retired: `partition=` is `persist-retired-key` (#1758/#1759, `docs/publisher-v1.md:1050`)                                                                                                                                                  | Unchanged, nothing to port                                                                                                                                                                                                                                                                                                                                                                                                         |
| Freshness                                                                                                 | `resolveFreshness` (`plan/plan_layers.ts:115`), read from the source tag, model tags and the package                                                                                                                                       | Unchanged for a source no other model imports. **Changed (decision B, signed off):** an imported source takes its declaring file's `##` layers, not the last importer's (`E10_declaring_file_layers`)                                                                                                                                                                                                                              |
| Schedule, refresh cadence                                                                                 | Package level only (`materialization.schedule`, `run/materialization_scheduler.ts`). Per-source `schedule=` and `sharing=` are retired (`docs/publisher-v1.md:1048`)                                                                       | Unchanged, nothing per source                                                                                                                                                                                                                                                                                                                                                                                                      |
| Query metadata                                                                                            | `resolveQueryMetadata` (`plan/plan_layers.ts:166`), kept out of the address                                                                                                                                                                | Unchanged for a source no other model imports. **Changed (decision B, signed off):** an imported source takes its declaring file's `##` layers (`E10_declaring_file_layers`). `queryMetadata` is a wire field, added to the plan-diff's comparison so the change is visible                                                                                                                                                        |
| Givens                                                                                                    | `buildSubstitutesAGiven` (defined in `plan/persist_dynamic_terms.ts`, called from `plan/materialization_eligibility.ts`), `inherited_where_with_given` (`:321`), `admitGivenPositions` (`plan/persist_dynamic_terms.ts:418`)               | Unchanged: eligibility is per `PersistSource` and does not depend on kind                                                                                                                                                                                                                                                                                                                                                          |
| Current time                                                                                              | `storedAsOfBuild` (`plan/persist_dynamic_terms.ts:229`), read for `kind: "persist"` (`:233`)                                                                                                                                               | Unchanged                                                                                                                                                                                                                                                                                                                                                                                                                          |
| Gates                                                                                                     | `classifyPersistSourceGate` (`plan/build_plan.ts`), gate-policy row `persist` (`domain/gate_policy.ts:133`, `:187`), `materialize.gatedSources`                                                                                            | Unchanged for planned sources. **Changed:** an inherited-only extension is no longer classified at plan; its gate is grafted and proven at read by the served copy, through its base's table. A base is no longer refused because such an extension's gate was refused (`refuseDatabaseTablesSharedWithARefusal`, `plan/build_plan.ts`; expected class E6, **Signed off**, D7). A security review of that read path gates the flip |
| Content address                                                                                           | `computeSourceEntityId` (`plan/addressing.ts:376`): connection digest over `BuildTarget.sql`, plus the folds                                                                                                                               | Unchanged, proven by the address-parity gate over the persist companion. See [4.1](#41-addresses-and-table-names-do-not-move)                                                                                                                                                                                                                                                                                                      |
| Compiler key                                                                                              | `compilerBuildId` (`plan/addressing.ts:479`)                                                                                                                                                                                               | Unchanged: the target's `buildId`, covered by the address-parity gate                                                                                                                                                                                                                                                                                                                                                              |
| Folds (distinct `name=`, projection, twins)                                                               | `foldDistinctTableNames` (`plan/addressing.ts:697`), decided over the whole plan                                                                                                                                                           | Unchanged for every retained source (argued in 4.1)                                                                                                                                                                                                                                                                                                                                                                                |
| Upstream schema fold                                                                                      | `upstreamFoldOf` (`plan/addressing.ts:426`)                                                                                                                                                                                                | Unchanged                                                                                                                                                                                                                                                                                                                                                                                                                          |
| Physical table names                                                                                      | `readableTableName` (`domain/table_name.ts:269`), `namingSources` (`run/run_instructions.ts:327`), sticky by address (`tableNameDecision`, `:603-670`)                                                                                     | Unchanged for retained sources. A shared address that an inherited-only extension named keeps its recorded name through the sticky rule. Hosted names are not sticky; reuse is by address, and only the next generation may be renamed (4.1)                                                                                                                                                                                       |
| Table ownership (author `name=`)                                                                          | `hasAuthorTableName` (`run/table_ownership.ts:174-187`), table claims, reclaimer                                                                                                                                                           | Unchanged: they read the kind and the annotation                                                                                                                                                                                                                                                                                                                                                                                   |
| GC: standalone                                                                                            | Reclaimer, the rename rule (`docs/materialization.md`, "The rename rule")                                                                                                                                                                  | Unchanged. An inherited-only extension had no table of its own: it shared its base's address, so nothing is orphaned                                                                                                                                                                                                                                                                                                               |
| GC: hosted                                                                                                | The control plane retires an anchor that is absent from a complete plan                                                                                                                                                                    | **Changed on the wire:** the inherited-only extension's anchor leaves the plan and retires as `absent_from_complete_plan`. It drops no physical table that its base's anchor still holds at the same address: confirmed by the service review (the control plane's collector counts references to both the serving table and the address; gate G3)                                                                                 |
| Run telemetry                                                                                             | `buildKindOf` (`run/run_telemetry.ts:89`) reads `table.kind`                                                                                                                                                                               | Unchanged: the kind stays `persist`                                                                                                                                                                                                                                                                                                                                                                                                |
| Refusal and finding codes                                                                                 | `persist-invalid`, `persist-not-built`, `persist-unparseable`, `persist-unknown-key`, `persist-retired-key` (`annotation_reader.ts:444-767`), `persist-not-materializable`, `incremental-*`, `persist-reads-current-time`          | Unchanged codes. `persist-unparseable` comes from the leg's own `readNotes` rather than from core's `tagParseLog`; the plan-diff compares the finding sets                                                                                                                                                                                                                                                                         |
| Wire: `PersistSourcePlan` (`origin`, `name`, `sourceID`, `sql`, `sourceEntityId`, `refresh`, `freshness`) | `deriveBuildPlan` and `wireSourceOf` (`plan/build_plan.ts`), `origin: originOfTable` (`domain/table_plans.ts`), `sql: addressSQL`                                                                                                          | Unchanged: `origin` stays `persist` (`PersistSourcePlan.origin` in `api-doc.yaml`), and the control plane's `Materialization.origin` default `persist` stays true                                                                                                                                                                                                                                                                  |
| Wire: `buildPlan.graphs` and `dependsOn`                                                                  | `sourceBuildsOf` (`plan/addressing.ts:106`)                                                                                                                                                                                                | Unchanged among retained sources. Inherited-only extensions leave the graph. New edges to `#(materialize)` upstreams (D6) and persisted `.sql()` upstreams (D10)                                                                                                                                                                                                                                                                   |
| Wire: `refusedSources`                                                                                    | Per-table verdicts                                                                                                                                                                                                                         | Unchanged reasons. **Changed:** no entry for an inherited-only extension. `inherited_persist` stops being produced (`RefusedSource.reason` in `api-doc.yaml`); the control plane does not branch on it (service review)                                                                                                                                                                                                            |
| Wire: `omittedSources` and `omittedFiles`                                                                 | `v1_build_companion_failed`, `unkeyable` (`deriveBuildPlan`, `plan/build_plan.ts`)                                                                                                                                                         | **New value** `persist_companion_failed` (**Signed off**). `unkeyable` is unchanged                                                                                                                                                                                                                                                                                                                                                |

### 4.1 Addresses and table names do not move

This needs to be shown, not assumed, because a moved address rebuilds a table across the whole
fleet and re-seeds every incremental source on it.

1. **`BuildTarget.sql` is byte-identical, by gate.** Under D2 the target comes from the persist
   companion rather than the author's file, so equality is proven, not inherited. The
   **address-parity gate** (item 6) checks every corpus source's address, compiler key and wire SQL
   against v1's. It is the successor of `v1_build_companion_corpus.spec.ts`, which proved the
   same thing for the build copy. Selecting from the targets cannot change a target.
2. **Folds do not change for any retained source.** `foldDistinctTableNames` groups sources by
   unfolded address and folds only when the group's members have different keys: name, stored
   projection or tier (`plan/addressing.ts:763-826`). An inherited-only extension takes its name
   (`deriveAnnotationFields`), its stored projection ("an extension that inherits a declaration is
   on its table", `:782-801`) and its tier all from its base's declaration. Its key therefore always
   equals its base's key, so removing it never changes whether the group folds or what any other
   member folds to. An extension whose own `#@` note writes a table-changing key without the word
   `persist` (`#@ name=x`, `#@ storage=y`) is **not** inherited-only (3.1). Its key can differ from
   its base's, and it keeps its own table and its own fold, as in v1. So this argument covers only
   the extensions `tableOwnerOf` does not find own, the ones v2 drops. An own `#@ queryMetadata`
   alone does not make an extension own, and it moves no address.
3. **Upstream-schema folds** are per source (`upstreamFoldOf`), so a retained source is unaffected.
4. **Physical names.**
   - A retained source's readable name hashes (environment, package, declaring model path, source
     name, version) (`domain/table_name.ts:269-300`), and none of those changes.
   - For an address several sources share, `namingSources` picks the smallest (model path, label).
     If an inherited-only extension sorted first, it named the table. The run keeps a recorded
     readable name for the same address (`keepsReadableName` through `tableNameDecision`,
     `run/run_instructions.ts:603-670`, "a source that comes to share the address, does not rebuild
     it under another"), so the base keeps that table under its existing name.
   - Hosted naming is **not sticky by address, and that is harmless** (Credible's service review of
     this PR). The control plane's `BuildPlanClassifier.namingSources` recomputes the name from the
     current plan on every classify, taking the smallest (`authorModelPath`, `sourceLabel`). Reuse
     is keyed by content address, so a READY generation keeps its physical name. Only the next
     generation built at that address may take the base-derived readable name. Making hosted names
     sticky is an optional service change, not a gate.
5. **Manifest entry names. This is a real risk, and it needs a step.**
   - A standalone manifest entry is keyed by address and carries one `sourceName`
     (`run/source_build.ts`, the manifest entry's `sourceName`).
   - A hosted manifest is composed by the control plane. `ManifestPublisher.foldSharedAddress` takes
     a shared address's table identity from the entry with the smallest source name. For gtme,
     `deals` sorts before `deals_including_deleted`, so the hosted entry names the inherited-only
     source.
   - The bind declines an entry when no plan source with that `sourceName` sits at its address
     (`bindStorageEntries` in `serve/bind.ts`, from #1713).
   - So, in both modes: once an inherited-only extension that names a shared entry leaves the plan,
     the base's table is declined and serves live until a replan rewrites the manifest.
   - The fix is decision [D4](#decisions-2026-11-28), signed off: a temporary bind rule that accepts an
     entry whose named source is absent from the plan when a persist-leg source holds the entry's
     address. It needs no control-plane change, and it covers standalone and hosted manifests alike.
     It ships in the flip release and is deleted once every cell has replanned. **Deleted:** it
     shipped in 0.18.7 and has since been removed with its counter (rollout step 3, section 5); the
     bind is back to #1713's same-name check.
   - **How it bound (deleted).** For an entry whose named source had left the plan, the binding was
     keyed under the `sourceIDs` of the plan sources that held the entry's address. Those sources had
     to pass `eligibility.eligible`, as any binding's do. If none did, the entry was declined. The
     rule never bound a source the plan did not hold, and never skipped eligibility.
6. **Pins. These are flip gates.** The three parity specs come with phase 0 (#2078), written
   against today's planner. The corpus planner and fixed-digest addressing they share live in
   `src/test_helpers/corpus_plan.ts`. As built at `f00c7d5`, they compare what is listed below;
   the parts marked **in progress on #2078** are being added there before the flip.
   - **Whole packages** (in progress on #2078). The address-parity and chained-build specs plan the
     **whole package**, not one model at a time. v1 plans a source from every model that imports it:
     golden `92-…/cim__agg.plan.json` holds `daily@cim/base.malloy` from `agg.malloy`'s import walk.
     Run per model, v2 would wrongly report it "no longer planned" and drop `rollup@agg`'s edge.
   - **Address parity** (`plan/persist_v2_address_parity.spec.ts`). For each of the corpus's 218
     persist sources, over `test_helpers/persist_corpus.ts` (fixture models and every hammer model),
     it checks `sourceEntityId` (folds included), the compiler key (so the wire `sql` byte for byte)
     and the declaring model path against the goldens in
     `tests/goldens/materialization/corpus/hammer/`. Those record each address under a fixed
     connection digest, so they hold v1's addresses after the v1 code is gone. The only allowed
     difference is E1: a missing source whose recorded address a retained source holds. Phase 2 adds:
     - physical table names;
     - the stored tier;
     - `annotationFields`, the full chain's `name=`, `storage=`, `refresh=` and incremental keys;
     - `queryMetadata`, as a fact of its own. It is resolved by `resolveQueryMetadata`
       (`plan/plan_layers.ts`), not held in `annotationFields`.

     Phase 2 also adds these corpus cases: a parameterized source (3.2, step 3); an extension with an
     own `#@ name=x` and no `persist` word (3.1); a table-shaped source with `#@ queryMetadata`, which
     loads unchanged; a `#(materialize)` source with an own `#@ queryMetadata`, which is unchanged; an
     own `#@ persist` whose line has an `@env.` reference, which still fails the load as
     `persist-invalid`, word for word;
     and a dot-directory declaring file (3.2).

   - **Chained-build parity** (`plan/persist_chained_build_parity.spec.ts`). As built, it checks 43
     chained persist sources in 35 scenarios for the same build edges and the same chained build SQL
     as the goldens. 39 of them read `built.<upstream>`, meaning their persisted upstream's table is
     substituted. In progress on #2078: it runs in **both directions** (every golden chained source
     planned and substituted under v2, and every v2 chained source in the goldens), and it measures
     the **plan's recorded over-stored build SQL** (the proof the plan records, 3.2 step 4), not SQL
     the harness derives again. Equal answers from those tables are the conformance runner's
     served-versus-live check.
   - **`persist-not-materializable` parity** (`plan/persist_not_materializable_parity.spec.ts`):
     see 3.4.
   - **Unexported sources (decision A).** A file with `export { r }` and persisted `q` and `r` plans
     both, at their v1 addresses. A file where one source's build source cannot compile still plans
     its siblings, and omits only that source as `persist_companion_failed`.
   - **Goldens:** the plan goldens (148 hammer cases) are regenerated on the flip branch, only after
     address parity is green there. They must differ only by the expected classes in
     [5](#5-rollout).

## 5. Rollout

### No runtime switch (D3)

There is no `persist.planner` setting, no shadow mode on the fleets, no release that carries both
planners, and no per-cell ConfigMap step. The flip is a code change in one release, the flip
release. The
v1-to-v2 comparison runs where the two releases already meet: in Publisher CI, against the goldens
and the parity gates, and in the service's conformance job, between the pinned release and the
candidate.

### The plan-diff

The service's `v1-cutover-conformance` job runs Publisher's
`packages/server/scripts/v1-cutover-conformance.ts` over the service fixtures
(`e2e/conformance/v1-cutover/`: `persist-dag`, `persist-storage`, `preaggregate-v1-colocated`,
`preaggregate-v1-storage`, `unflagged-persist`). The runner gains a `--plan-diff` mode, which plans
each fixture with a base and a candidate Publisher.

**The interface, as built in #2078 at `f00c7d5`:**

- **Command:** `bun scripts/v1-cutover-conformance.ts --plan-diff --base-publisher <root> --package <dir> [--json]`,
  run from the candidate's `packages/server`.
- **How it runs:** each side runs its own checkout's runner with `--plan-snapshot --package <dir>
--stage <dir>`, in its own process, over one staged copy of the package, so both read it at the
  same path and addresses compare as they are. The base checkout needs its dependencies installed.
  `--help` lists both modes, which is how support is detected.
- **Exit codes:** `0` means only expected classes, `1` means at least one `unexpected` row, and `2`
  means it could not run, including when the base has no `--plan-snapshot`.
- **Output:** with `--json`, a list of `{sourceID, class, detail}`, sorted by `sourceID`. A
  `sourceID` names a source (`name@<pkg>/<file>`), an omitted file, a finding's subject, or `""`
  for the package. The class slugs are
  `E1_inherited_only_left_plan` … `E9_preaggregate_warning_text`, plus `unexpected`.
  `E10_declaring_file_layers` (decision B) is in progress on #2078.

**The bases for the flip.** No released Publisher carries `--plan-snapshot` before the flip, so the
flip's bump PR diffs against two bases:

- **A `main` commit.** The managed host's plan-diff check reads `.github/publisher-plan-diff-base`, a file
  holding one line: a 40-hex SHA. That commit is a `main` commit after #2078 merges and before the
  flip lands.
- **The pinned release tag, with `--plan-snapshot` cherry-picked onto it.** The `main` base alone
  hides every plan change between the pinned release and that SHA: #2072, #2076, #2077 and phase
  1's `free_parameter` change. This second diff shows them. Phase 1's change is a refusal reason
  moving from `generated_build_failed` to `free_parameter`. It is no E-class, so it appears as an
  `unexpected` row. The rows accepted by hand on this diff are an exact allowlist of
  `(sourceID, class, detail)` triples, checked in beside the base file; any other `unexpected` row
  fails. The release notes list each accepted change.

Later bump PRs diff against the pinned release as usual.

**Under every settings profile** (in progress on #2078). Each diff runs under each combination of
`persist.storageMode` (`off`, `write-only`, `on`) and `persist.addressIncludesDestination` (`true`,
`false`), six profiles, not one. Both settings change which tables are planned and what they are
addressed by. The mechanism is a `--profile <name>` option on `--plan-snapshot` and `--plan-diff`.
A profile name such as `storage-on.dest-false` names one combination, and the runner sets those two
settings in each side's process. That replaces today's hardcoded `PERSIST_STORAGE_MODE=on`.
`--plan-diff` with no `--profile` runs all six and reports each row with its profile.

**E1–E10 only across the flip** (in progress on #2078). After the flip, a regression that happens
to look like E1–E10 would exit `0`. So the snapshot reports a capability, the planner that produced
it (`persistLeg: v1` or `v2`). E1–E10 are accepted only when the base is `v1` and the candidate is
`v2`; on any other pair, every difference is `unexpected`. Both flip bases report it: the
post-#2078 `main` SHA, and the pinned tag with `--plan-snapshot` cherry-picked. A snapshot with no
`persistLeg` reads as `v1`, since every Publisher before the flip is v1. The classes and the
capability check are deleted in the release after the flip.

**What it compares** (as built in #2078), per package and keyed by `sourceID`:

- the planned sources;
- per source: origin, kind, model path, `sourceEntityId`, compiler key, wire `sql`, the auto-run
  table name with no prior entry, the `name=` and `storage=` fields, freshness, refresh and gate
  classification;
- `dependsOn` among the sources both plans hold;
- `refusedSources` by reason;
- `omittedSources` and `omittedFiles`;
- warnings, or the malformed findings when the load fails, by code, subject and exact message.
  `persist-not-materializable` must match byte for byte.

Phase 2 adds comparisons of its own:

- the auto-run table name given the base's recorded entry;
- the incremental declaration and fold, as facts of their own;
- the whole gate outcome, keeping and refusal (`classification`, `attributed`,
  `inheritedRowFilter`), not only `classification`;
- the eligibility marks `gateKept` and `ungated`;
- `stringReads`;
- the stored tier and `annotationFields`;
- `queryMetadata`, as resolved by `resolveQueryMetadata`, so decision B's change is visible, not
  silent. Before the flip, a self-diff of a
  checkout is `[]`, and a spec runs it. `packages/server/scripts/README.md` documents the runner.

It prints classed rows per fixture, and the Python wrapper fails on any diff outside the expected
classes. **Each class matches its definition, not something near it.** The maintainers accepted imprecision
about own versus inherited, not classes that ignore their definitions; #2078 is being tightened to
match:

| Class                                    | What it matches                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         | Verdict  |
| ---------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------- |
| `E1_inherited_only_left_plan`            | A base-only `sourceID` that is an inherited-only extension (not own by `tableOwnerOf`'s test, 3.1) whose address equals a retained source's address. Its edges are mapped onto that retained source, and must be in the candidate; the retained source's freshness may move to the fold of its own and the left sources' (narrowest window, the stamping rule's fallback)                                                                                                                                                               | expected |
| `E2_materialize_on_inherited_planned`    | An `inherited_persist` refusal replaced by a planned `#(materialize)` chain over the base's table                                                                                                                                                                                                                                                                                                                                                                                                                                       | expected |
| `E3_shared_address_advisory_gone`        | `incremental-shared-address` gone where the only other sharer was an inherited-only extension at the **same** address                                                                                                                                                                                                                                                                                                                                                                                                           | expected |
| `E4_omission_code_renamed`               | `v1_build_companion_failed` reported as `persist_companion_failed`                                                                                                                                                                                                                                                                                                                                                                                                                                                                      | expected |
| `E5_not_materializable_on_declarer_only` | A `persist-not-materializable` finding lost on an extension of a declarer whose own finding stayed, identical; the load fails either way                                                                                                                                                                                                                                                                                                                                                                                                | expected |
| `E6_base_unrefused`                      | A base refused in v1 only through `refuseDatabaseTablesSharedWithARefusal` against an inherited-only extension (D7), matched on the refusal's structured fields (reason and the sibling's `sourceID`), never on a message substring                                                                                                                                                                                                                                                                                                     | expected |
| `E7_persist_over_materialize_planned`    | A `storage=` `#@ persist` over a `#(materialize)` table in its destination, refused `upstream_table_unusable` by the base, now planned over that table, with its new edge (D6)                                                                                                                                                                                                                                                                                                                                                          | expected |
| `E8_sql_upstream_stored`                 | A view, query, rollup or persist source **over a persisted `.sql()` upstream** that now has an edge to that table and builds over it, or is refused at plan as `upstream_table_unusable` or `generated_build_failed` (D10). A root source whose companion build fails is not E8                                                                                                                                                                                                                                                         | expected |
| `E9_preaggregate_warning_text`           | A finding a `#@ preaggregate` line raises (its deprecation warning, or a `rollup-*` code about a measure such a line annotates, never one a `#(rollup)` line raised) with the same code, subject and tier, and the same load outcome, whose **text or count** changed (D8 as decided: the synonym text, `#(rollup)`'s wording for an invalid line, one warning per line). The rollup plans, addresses and tables are identical                                                                                             | expected |
| `E10_declaring_file_layers`              | An imported persisted source whose freshness, `queryMetadata` or gate outcome changed to exactly what its declaring file's `##` layers give, recomputed by the classifier from that file, from what the last importing model's gave (decision B). Its address, name and table are unchanged. **A loosening is never E10**: a gate going `rejected` → `row_level`, `attributed` `false` → `true`, or `inheritedRowFilter` `true` → `false` is `unexpected`                                                                               | expected |
| `E11_preaggregate_judged_as_rollup`      | A `#@ preaggregate` line judged by `#(rollup)`'s rules alone (D8, as decided 2026-11-28): a base-only finding of one of v1's four spelling-only rules (a grain through a join, conflicting destinations or containers at one grain, a `storage=` with a quote or backslash, a fan-out join), the base's `join_not_in_grain` refusal of that source's rollups, those rollups now planned with their placement advisories, and, when the base's load failed for those findings alone, the load row and everything the candidate now plans | expected |
| `E12_incremental_judged_on_refused`      | The candidate's load newly failing only on an incremental-declaration rejection (`refresh="incremental"` with no `watermark=`, and the other keys judged without the build's columns) of a source the base refused `free_parameter`, with the rows that failure takes away                                                                                                                                                                                                                                                              | expected |
| `unexpected`                             | Everything else: any moved address, name or edge; a changed refusal reason; a new or missing finding; any gate loosening; a plan that fails on one side                                                                                                                                                                                                                                                                                                                                                                                 | **bug**  |

E11 and E12 are proven by twins the candidate also plans: E11's package with each `#@ preaggregate`
line written as its `#(rollup)` line must plan exactly as the package, apart from the deprecation
warning, and a new rollup counts only at a grain a `#@ preaggregate` line on its base declares; when the base's load failed only on those rules, the base also plans the package without its `#@ preaggregate` lines, so every source but a rollup is still compared with v1's;
E12's package with the rejected sources' incremental keys removed is compared, source by source,
with the base's plan, so a load the candidate now fails still compares every other source.

An E1 whose address does **not** equal a retained source's would mean the extension had a table of
its own that v2 drops. It is a bug until shown otherwise.

The two `preaggregate-v1-*` service fixtures keep their `#@ preaggregate` lines and must plan exactly
as before: the same rollups, names, addresses and tables. Only their deprecation warning's text
differs (E9). Any other diff on them is a bug (see
[`#@ preaggregate` as a synonym of `#(rollup)`](#-preaggregate-as-a-synonym-of-rollup)).

Both spellings of `#(rollup)` have since been retired: a `#@ preaggregate` or `#(preaggregate)`
note fails the load as `preaggregate-retired`. So E9 and E11 no longer arise, the plan-diff
classifier expects neither, and a package that keeps those lines, these two fixtures included,
fails on the candidate. Compare such a package only after rewriting each line as the `#(rollup)`
line its finding names.

The runner's existing served-versus-live check runs on the candidate too. Every `served_equal` must
stay `served_equal`. An inherited-only extension that is now served through its base's table is
therefore checked for equal answers, not only equal plans.

**Where it runs** (settled by Credible):

- **The gate is the bump PR.** The plan-diff runs in the managed host's PR that bumps `publisher_version`
  in `infrastructure/malloy-versions.json`. The base is the version being replaced and the candidate
  is the new one, so it runs exactly the release under test. It is required on every PR that touches
  that file.
- **Before a release.** `v1-cutover-conformance.yml`'s `workflow_dispatch` gets an optional
  `publisher_ref` input. It takes an npm version, an image tag or a git ref, and defaults to
  `publisher_version`, so a candidate can be diffed before it is released.
- **Early warning.** `v1-cutover-conformance-main.yml` stays daily on Publisher `main`.

**Rule:** a cell takes the flip release only after that release's bump-PR plan-diff is green. The
service owns pinning the release in each cell.

### Phases

Phases 1 and 2 are in progress, on `feat/persist-v2-phase1` and `feat/persist-v2-flip`.

The critical path is marked ★. Phases 0, 1 and 2 all ship in the one flip release. Nothing here is
treated as breaking. The behaviour changes are phase 0's containment, phase 1's `free_parameter`
refusal, and phase 2.

0. **★ Harness and groundwork: #2078** (`feat/persist-v2-phase0`, open). Planning does not change,
   except that a file whose planning throws no longer blanks the package's plan. It ships:
   - the rollup helper moves to `plan/rollup_base.ts` and `plan/rollup_container.ts` (see the
     preaggregate section);
   - per-leg containment, `plan/leg_containment.ts` (3.2, step 7), with `persist_companion_failed`
     documented in `api-doc.yaml` and `docs/materialization.md`;
   - the three parity specs (4.1, item 6), on the shared `src/test_helpers/corpus_plan.ts`;
   - the conformance runner's `--plan-diff` and `--plan-snapshot` (the interface above).

   On the service side: the required bump-PR check, the `publisher_ref` input and
   `.github/publisher-plan-diff-base` (the managed host's plan-diff check).

1. **★ `StoredParent`, the persist companion generator, and two baselines.** `chainVerdict` and the
   cross-file walk take `StoredParent` (3.3); with no persist parent planned yet, this changes
   nothing. The companion text generator lands with its unit tests, unused until the flip.
   - The preaggregate-synonym parity spec (`plan/preaggregate_synonym_parity.spec.ts`) lands here,
     written against today's v1 reader, so phase 2 has a fixed baseline.
   - `#(materialize)` on an unbound parameterized table source is refused `generated_build_failed`
     today. That is a bug. This phase changes it to `free_parameter` and updates the
     `persist-not-materializable` parity spec (3.4) to match. **This is a behaviour change**: a
     refusal reason on the wire changes. It is listed in section 7 and in the release notes, and the
     pinned-tag plan-diff shows it.
2. **★ The flip release.** It holds, in this order on its branch:
   1. removing `materialize.enabled`'s off position (D9; it ships in this release and is not treated
      as a break);
   2. `tableOwnerOf` with core's shape predicate (D10);
   3. the persist leg through its companion (D2), replacing the walk;
   4. the `StoredParent` link that plans a `#(materialize)` on an inherited-only extension;
   5. `inherited_persist` narrowed (D5);
   6. lifting the D6 refusal;
   7. the D4 bind rule;
   8. `#@ preaggregate` read as a `#(rollup)` synonym, with its new warning text, and the v1
      synthesis, classifier and validation deleted (D8);
   9. deleting the v1 walk and everything in 3.5;
   10. the docs: `plan/README.md`'s `persist` row and `docs/materialization-v2-plan.md:132` are
       rewritten. `docs/publisher-v1.md:1049`, which still calls `persist-not-materializable` "never
       refused", and `:1320`, the 1.0.0 plan for `#@ preaggregate`, are corrected.

   **Order on the branch:** run the address-parity spec on the flip branch **before** regenerating
   the goldens. Regenerate them only once it is green; the regenerated set must then differ only by
   E1–E10.

   Its gates:
   - **Address parity:** every persist address, compiler key, wire `sql` and physical table name is
     unchanged under the companion (4.1, item 6). Physical table names are asserted in the
     address-parity spec itself, not only through the goldens.
   - **Auto-run table name with the base's recorded entry:** the name the run would choose, given
     the base release's recorded manifest entry, is unchanged for every retained source. This
     covers the sticky-name path (4.1, item 4), not only a fresh build.
   - **Incremental declaration and fold, as facts of their own:** each retained source's resolved
     incremental declaration and its table fold are compared one by one, not only through the
     address they feed.
   - **Chained-build parity:** persisted upstreams still substitute (4.1, item 6).
   - **D7 security review:** an adversarial review of the read path for a gated inherited-only
     extension over an ungated base's stored table. After the flip, a shared address binds, and core
     substitutes the base's table by `buildId` in **any** author-model compile given the pinned
     manifest. So the review covers every path that hands a compile that manifest:
     - the served copy;
     - the view and query legs (`serve/leg.ts`, through `withoutRollups`, and `model_serving.ts`);
     - the case where `runManifestOf` returns undefined and Malloy falls back to the runtime's own
       manifest;
     - the rollup leg: `runManifestOf` in `serve/leg.ts` returns the full pinned manifest for
       `leg === "rollup"`;
     - the bind's marks. After the flip, the base's binding can become `holdsOnlyUngatedRows: true`,
       and `ungatedTableAddresses` and `keptTableAddresses` change (`serve/bind.ts`).

     Within those paths, the review covers in particular:
     - an ungated extension of a gated extension that inherits the row filter. The served copy
       cannot graft an inherited row filter (`inheritedRowFilterRefusal` in
       `plan/materialization_eligibility.ts`);
     - a gate reached through a join, judged under the entry-points-only rule;
     - `materialize.gatedSources` off.

     The live leg compiles with `EMPTY_BUILD_MANIFEST`, so it is safe.

   - **Goldens:** regenerated only after address parity is green, and differing only by E1–E10.
   - **Heuristic classes get a human look.** E1, E3, E5 and E8 are matched heuristically, and that
     was accepted. Any flip-time diff in those four classes is reviewed by a person before it is
     accepted.
   - **Unexported sources (decision A):** the `export { r }` case plans `q` and `r`, and one
     unbuildable source does not omit its siblings (4.1, item 6).
   - **Every build source accounted for:** each appended build source comes back as a target or as
     `unbuildable`, or is omitted (3.2, step 3). This is pinned on the no-trailing-newline file.
   - **#2078's classifier matches the definitions:** before the flip, its classes match the
     tightened definitions in §5, including E10's loosening exclusion and the E1 edge mapping, and
     it reports `persistLeg`. That work is in progress on #2078.
   - **Preaggregate parity:** every `#@ preaggregate` case plans the same rollups under the synonym
     as under the v1 reader (see the preaggregate section).
   - **Service, already confirmed** (G3, Credible's review): retiring an inherited-only anchor
     (`AnchorRetirementPolicy.REASON_ABSENT`) drops nothing its base holds.
     `MaterializationGarbageCollector.isCollectible` drops a table only when
     `countByServingTableId == 0` and no binding remains at the content address. Retirement teardown
     passes the same refcount, so same-name dedup and the package-wide refusal still hold
     (`MaterializationCommandService`, around lines 1738–1830). Hosted names are not sticky, which
     is harmless (4.1, item 4).
   - **Before cells take it:** a green bump-PR plan-diff for the release.

   The release notes name every **Signed off** item in section 7.

   **Rolling deploys.** Pods on the release before the flip and pods on the flip release will serve
   the same package version at once. A post-flip pod reads a pre-flip manifest through the D4 rule.
   A pre-flip pod reads a post-flip manifest normally, since its plan holds the base at the same
   address. The inherited-only anchor may retire and come back while both report plans. By G3 that
   drops nothing; the service confirms the churn is bounded.

3. **Delete the D4 bind rule** in a later release, once the service confirms that every cell runs
   the flip release and has replanned. A standalone server that upgrades straight past the flip
   release to that one serves an affected base live until its next build. That build writes the
   entry under a name in the current plan, so it recovers without action. The deletion release's
   notes say so. **Done:** the rule and its counter are deleted, before the counter was confirmed
   at zero everywhere. In its place, a standalone run that carries a `storage=` `#@ persist`
   table re-stamps an entry naming a source the plan no longer holds under the first
   `#@ persist` source at its address in build order (`underHolder`, `run/run_instructions.ts`),
   so the base recovers at the next run, not only at a rebuild. The same carry covers a source
   renamed with its SQL unchanged and a deleted twin, which reach the same state. A
   host-orchestrated deployment is served once the control plane recomposes its manifest.

### `#@ preaggregate` as a synonym of `#(rollup)`

**Signed off ([D8](#decisions-2026-11-28), revised):** `#@ preaggregate` is not retired and
does not fail the load. It becomes a pure synonym of `#(rollup)`. It behaves identically and shares
one implementation, the v2 rollup leg, and using it warns. The authoring rule is unchanged: docs,
skills and examples write `#(rollup)` only.

**How the synonym is read.** The rollup leg already reads a measure's `#@ preaggregate` lines as its
own declarations. It builds and serves them under the `#(rollup)` rollup's name
(`plan/rollup_plan.ts:892-920`, step G4 of the 0.13 cutover). It still reads them through v1's own
reader (`readPreaggregateAnnotation`) and v1's validation. Under the synonym, each `#@ preaggregate`
note is read by `#(rollup)`'s declaration reader (`readDeclaration`, `plan/rollup_plan.ts:499`),
through a small normalizer for the spellings v1 accepts and `#(rollup)` does not:

- `grain="a, b"`, a comma-separated string, is read as `grain=["a", "b"]`;
- `#@ -preaggregate` clears the grains declared above it on that measure, as it does today
  (`plan/preaggregation_annotation.ts:24-46`);
- `namespace=` is `name=`'s deprecated spelling on both routes already.

Everything else is `#(rollup)`'s. That covers the key set, the grain rules, and the refusal and
malformed codes (`rollup-unknown-key`, `rollup-unknown-grain`, `rollup-not-mergeable`,
`rollup-invalid`, `rollup-not-built` and the rest). `preaggregateViolationCode` already maps v1's
violations onto those codes (`plan/load_gate_text.ts:387-402`). `PREAGG_WARN_ONLY`'s two refusals
are `#(rollup)`'s own reasons, `hidden_field` and `join_not_in_grain` (`:372-382`). A v1 line that
fails today therefore fails the same way, and a valid one plans the same rollup.

**Deleted with the v1 walk:**

- the v1 synthesis (`preaggregation_synthesis.ts`);
- the classifier (`preaggregation_classifier.ts`);
- v1's validation (`preaggregation_validation.ts`, `preaggregateGateLines` and `PREAGG_WARN_ONLY` in
  `plan/load_gate_text.ts:372-420`, `v1RollupRefusals` in `plan/build_plan.ts`, and the
  model-level import of `preaggregation_validation` in `service/model.ts`);
- v1's reader (`preaggregation_annotation.ts`), whose two rules above move into the normalizer.

The helpers `rollup_plan.ts` took from those modules move out first, in phase 0 (#2078, a pure
move): `hasFanoutJoin`, `isFanoutJoin` and `basePersistNamespace` go to `plan/rollup_base.ts`, and
`preaggregation_namespace.ts` (`nameContainer`, `readRollupContainer`, `namespaceRewrite`) is renamed
`plan/rollup_container.ts`. `basePersistNamespace` reads the base's `#@ persist` `name=` container,
so at the flip it uses `tableOwnerOf`.

**The warning (superseded 2026-12-08).** Both spellings are now retired: a note in either fails
the load as `preaggregate-retired`, naming the exact `#(rollup)` line to write, and the deprecation
warning, its lint and its usage counter are gone. What follows records the warning as designed. It
was emitted by `deprecated/lints.ts:84-97`. Today it is shown only with `materialize.enabled` on
(`:111-117`); with D9 it is always shown.

Today's message is:

> Measure M on source S uses #@ preaggregate, which is deprecated: its v2 spelling is #(rollup) grain=[…] (see …). Until you switch, #@ preaggregate still builds and serves its rollups.

**The message (signed off 2026-11-28).** It names the exact rewrite and drops "until you switch",
since the synonym is not retired:

> Measure `total` on source `orders` uses `#@ preaggregate`, a deprecated synonym of `#(rollup)`: it is read and built exactly as `#(rollup) grain=["category", "order_day"]`. Write `#(rollup)` instead (see docs/materialization-migration.md#preaggregate).

The `#(rollup)` text in the message is the normalized declaration, with `storage=` or `name=` added
when the line has one. There is one warning per measure and line, with `subject` the source.

`#(preaggregate)`, the existing route alias of `#(rollup)` (`plan/rollup_plan.ts:877-884`), keeps
working the same way under the same code. Its text says "one release", which is no longer true, so it
is reworded to match. **Signed off** (2026-11-28): `#(preaggregate)` stays a synonym under the
same code, with its "one release" wording replaced, rather than being retired on its own.

**Addresses stay the same, and how that is proven.** A rollup's name, and so its readable table
name and address, derives from its plan: the base, the canonical grain, placement and measures
(`plan/preaggregation_synthesis.ts`, "Determinism is a correctness property"). Since the 0.13
cutover, v1 lines are already planned as `#(rollup)` plans by the rollup leg. The synonym changes
only the reader that produces the declaration. When the normalizer yields the same grain, placement
and measure set, the plan is the same, and so are the name, address and table. Three things prove
it:

- `plan/v1_rollup_plan.spec.ts:24-35` already shows that a `#@ preaggregate` line and a `#(rollup)`
  line of the same grain plan one rollup;
- a new `plan/preaggregate_synonym_parity.spec.ts` plans every `#@ preaggregate` case under the v1
  reader (on `main`, before the change) and under the synonym. The cases come from the hammer
  `preaggregation` scenario group and `preaggregation_*` specs, and from the service's
  `preaggregate-v1-colocated` and `preaggregate-v1-storage` fixtures. The spec asserts equal rollup
  names, grains, measures, placements, addresses and auto-run table names, and equal findings apart
  from the warning text;
- the bump-PR plan-diff on the two service fixtures allows only E9.

`PersistSourcePlan.origin` (in `api-doc.yaml`) no longer lists `preaggregate`, and a synonym
rollup's entry stays `origin: rollup`.

## 6. Sequencing with X1

X1, a separate item not yet approved, re-roots joined stored sources onto their tables and touches
chain re-rooting. It overlaps this design in four places:

1. **The stored-source predicate.** X1 needs to know which joined sources are stored. Today that
   rule has five copies and disagrees on `.sql()` sources (§1, item 5; #2076 aligned one caller). `tableOwnerOf` is that
   predicate. It lands in the flip release, together with D10's shape change. **X1 consumes it and lands after the flip release.** This is the one hard dependency.
2. **Build edges.** X1 adds join edges. The persist leg takes its edges from `withDownstreamEdges` instead of core's walk. Both should end up in one edge function in
   `plan/addressing.ts`. Whichever lands second extends it.
3. **The re-root text.** `chainVerdict` and the materialize build copy's parent re-root
   (`materialize_build_copy.ts`, `stored_base_copy.ts`, `pair_reroot.ts`) are touched by both:
   - this design passes them a `StoredParent` for a persist parent;
   - X1 re-roots joins in the same copies.

   `StoredParent` lands in phase 1, before the flip branch merges; both ship in the flip release,
   and X1 builds on it either way.
   They are **not to be changed in parallel on one branch**.

4. **Addresses.** X1 must follow #1998's rule: a build reads upstream tables, but its address is the
   digest of the un-substituted `BuildTarget.sql`. Otherwise X1 moves addresses. Its release goes through the same bump-PR plan-diff. X1 changes build
   SQL, not plans, so the diff should be clean; the chained-build parity and served-versus-live runs
   are repeated for it.

The order is:

1. Phases 0 and 1 here.
2. The flip release (phase 2).
3. X1.

X1 does not block the flip. The flip blocks X1 only through `tableOwnerOf`.

## 7. Contract and behaviour changes (signed off)

All of these ship in the flip release. Item 4 is already in #2078, which is part of that release.
None is treated as breaking.

1. An inherited-only `#@ persist` source leaves `buildPlan.sources`, `graphs` and `refusedSources`.
   It gets no table of its own and is served through its base's table. Hosts retire its anchor.
   That is the only change the control plane sees, and the service review confirmed the retirement
   drops nothing its base holds.
2. A `#(materialize)` on an extension of a persisted query source is planned as a chain over the
   base's stored table. Today it is refused `inherited_persist`. This is the gtme fix.
3. `inherited_persist` is produced only where own and inherited notes cannot be told apart. That
   source is refused alone and answered live (D5).
4. New `OmittedSource.reason` value `persist_companion_failed` (ships in #2078, phase 0).
   `v1_build_companion_failed` is retained and no longer produced.
5. `persist-not-materializable` is raised on the declaring source only. An inherited-only extension
   no longer gets a second finding, and the load fails as before.
6. A base is no longer refused because an inherited-only extension's gate was refused. The
   extension's gate is enforced at read (D7). A security review gates the flip.
7. A `storage=` `#@ persist` over a `#(materialize)` table in its destination is built over that
   table, view-style, instead of refused `upstream_table_unusable` (D6).
8. A persisted `.sql()` source is a stored upstream. Views, queries, rollups and persist sources
   over it build over its table or are refused at plan, never built from raw (D10). On `main`,
   #2076 already counts it for chained string reads only.
9. For one release window, the bind accepts a manifest entry whose named source is absent from the
   plan when a persist-leg source holds the entry's address (D4). This is a temporary relaxation of
   #1713's same-name check, deleted once every cell has replanned. **Deleted:** it shipped in 0.18.7
   and has since been removed, with its counter (rollout step 3, section 5).
10. `#@ preaggregate` is a deprecated synonym of `#(rollup)`: it is read by the rollup leg, and
    plans, refuses and loads exactly as the `#(rollup)` line it rewrites to, keeping none of the
    four rules v1 applied to the spelling alone (decided 2026-11-28; plan-diff class
    `E11_preaggregate_judged_as_rollup`). It warned with a deprecation warning and the
    signed-off message text (D8, revised); since 2026-12-08 either spelling fails the load as
    `preaggregate-retired`. `#(preaggregate)` stays a synonym under the same
    code, with its "one release" wording replaced (signed off).
11. `materialize.enabled` loses its off position (D9).
12. `#(materialize)` on an unbound parameterized table source is refused `free_parameter`, not
    `generated_build_failed` (phase 1; a bug fix that changes a wire refusal reason).
13. A table takes the narrowest freshness of every source served through it, including an
    inherited-only extension or parameter application the leg no longer plans (E1): its effective
    freshness is folded into its base's wire `freshness` (narrowest window, the stamping rule's
    fallback), so a run's stamp, a host's stamp from the plan, and the serve agree, and the stamped
    windows are v1's (decided 2026-11-28, option (c)). A source with no fallback votes as no fallback means, stale answers live, so another's `stale_ok` never loosens the table (option (b)); there v1 stamped `stale_ok`. The plan-diff classes the base's freshness
    moving to that fold as E1.
14. An imported persisted source takes freshness, `queryMetadata` and its gate classification from
    its **declaring file's** `##` layers, not the last importing model's (decision B). The flip's
    release notes say so, and the plan-diff shows it as `E10_declaring_file_layers`.

## Decisions (2026-11-28)

Several choices differ from this doc's earlier recommendations. The design above follows the
choices.

**D1. Keep Malloy's `BuildTarget` as the per-source SQL and key primitive: (a), keep it.** Only
core's walk is deleted. Addresses stay digests of `BuildTarget.sql`, and the persist leg asks core
for targets over a generated, flagged file, as every v2 leg does.

**D2. The compile vehicle: (b), the per-source generated companion, at the flip.** Source-level
`#@` lines are blanked and each build source is presented as the author's source (3.2). The build
copy is not used. Two parity runs gate the flip itself: address parity (every persist address
unchanged under the companion) and chained-build parity (persisted upstreams still substitute).

**D3. The switch: (b), none.** There is no `persist.planner` setting, no shadow mode, no per-cell
ConfigMap step and no release that carries both planners. The comparison runs only in CI and in the
service's conformance job:

- the required `--plan-diff` on the PR that bumps `publisher_version`;
- the `publisher_ref` dispatch input for candidates;
- the daily job on `main` as the early warning.

The flip is a code change in one release. A cell takes it only after a green bump-PR plan-diff.

**D4. Manifest entries named after an inherited-only extension: (b), the temporary bind rule.** The
bind accepts an entry whose named source is absent from the plan when a persist-leg source holds the
entry's address. It ships in the flip release and is deleted once every cell has replanned. The maintainers
signed off on this temporary relaxation of the bind's same-name check. The alternatives, (a) with a
control-plane `inheritsPersist` flag and (c) accepting live serving, are not taken.

**D5. What remains of `inherited_persist`: (a).** It stays only where own and inherited notes
cannot be told apart. That source is refused alone and answers live. "Alone" holds against address
dominance because such a source gets no table plan (3.1).

**D6. A `storage=` `#@ persist` over a `#(materialize)` table in its destination: (b), lift the
refusal in the flip.** It builds over the stored table, view-style (3.2, step 4). Those plans are
expected class E7. There is no "lift after" follow-up.

**D7. The gate coupling: (a), accept the decoupling.** A base is no longer refused through an
inherited-only extension's gate refusal. An adversarial security review of the read path, a gated
extension over an ungated base's stored table, is a flip gate.

**D8. `#@ preaggregate`: revised, a synonym, not a retirement.** `#@ preaggregate` does
not fail the load. It is a pure synonym of `#(rollup)`: it behaves identically and shares the v2
rollup leg's implementation. The line is read as `#(rollup)`, and the v1 synthesis and classifier
are deleted with the v1 walk. Using it warns that it is deprecated and to write `#(rollup)`, with the
message text in the preaggregate section (signed off). Superseded on 2026-12-08: either spelling
fails the load as `preaggregate-retired`, with the exact `#(rollup)` rewrite. `#(preaggregate)` stays a synonym under the same code, its "one release"
wording replaced (signed off). The authoring rule is unchanged: docs, skills and examples use
`#(rollup)` only. This replaces the earlier choice of `rollup-retired-annotation` and its
counter-triggered fallback.

**D9. `materialize.enabled`: (a).** Its off position is removed first, in the flip release. It is
not treated as a break.

**D10. One shape predicate: (a), in the flip.** Core's `query_source` or `sql_select` is used
everywhere. A persisted `.sql()` source becomes a stored upstream, and the plans that moves are
expected class E8. The narrow, early part is on `main` already: #2076's `{ persistedSql: true }`
option on `reachedUpstreams`, used only by `chainedStringReads`, so a chained `storage=` query over a
persisted `.sql()` source records its string reads. The flip makes the same rule every caller's,
through `tableOwnerOf`, and removes the option. #2077 (open, stacked on #2076) adds `compareFrom` provenance
and the run-time `upstream_contract_unread` failure. Those are run-time `SourceFailure` codes, never a
plan refusal, so they move no plan and need no plan-diff class.

## Review items decided (2026-11-28)

An independent review raised two items that needed a maintainer's call. Both were decided.

**A. Exports and isolation granularity: (a).** The companion is compiled within the declaring
file's own scope, not through `import { … }`, which `export {}` curation can hide (3.2, step 3).
v1's per-source isolation is kept. A source that cannot be built is left out alone, and its
siblings plan. What still fails closed is listed in step 3. A parity case and a phase 2 gate pin a
file with `export { r }` and persisted `q` and `r`.

**B. Whose `##` layers apply to an imported source: (b), signed off.** An imported persisted source
takes freshness, `queryMetadata` and its gate classification from its **declaring** file's `##`
layers. **Why:** last-importer-wins depends on load order. The same package can give one source
different freshness, query metadata or gate outcomes depending on which importing model the planner
happened to walk last. The declaring file is one fixed answer. This is a behaviour change, listed in
section 7 and the flip's release notes. It has its own plan-diff class,
`E10_declaring_file_layers`, and `queryMetadata` is now a compared fact, so the change is visible
rather than silent.

## Critical path, in one line

1. **Phase 0:** harness, parity specs against v1, the service's required bump-PR plan-diff and
   `publisher_ref` input, per-leg containment, and the helper moves.
2. **Phase 1:** `StoredParent`, the companion generator, the preaggregate-synonym parity spec
   against today's reader, and the `free_parameter` fix for `#(materialize)`.
3. **Phase 2:** D9, D10, the persist leg through its companion, D5, D6, the D4 bind rule, the D8
   synonym, deleting v1, and the doc fixes. Gated on whole-package address parity (with tier and
   `annotationFields`), two-way chained-build parity, the D7 security review across every manifest
   path, the goldens, preaggregate parity, and the plan-diff against both bases under all six
   profiles. Phases 0–2 ship together as the flip release, with the gtme fixes. Cells take it after
   a green bump-PR plan-diff.
4. **Phase 3:** delete the D4 bind rule once every cell has replanned.

Review items A and B are decided: A as a phase 2 gate, B as class `E10_declaring_file_layers`.

X1 follows phase 2.
