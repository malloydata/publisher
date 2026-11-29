# `packages/server/scripts`

## `v1-cutover-conformance.ts`

The conformance runner Credible's service CI runs over its staged fixture
packages. It has three modes; `--help` lists them.

### `--plan-diff`: compare two Publishers' build plans

```bash
# from the CANDIDATE checkout's packages/server
bun scripts/v1-cutover-conformance.ts --plan-diff \
  --base-publisher <base checkout root> \
  --package <staged fixture package dir> \
  [--profile address-dest=<true|false>] \
  [--allow <accepted rows.json>] \
  --json
```

It plans the package twice: with the base checkout at `--base-publisher` and
with this checkout. Each side runs its own runner with `--plan-snapshot`, in its
own process, over one staged copy of the package, one side after the other. Both
read the package at the same path, so connection digests, and therefore content
addresses, are comparable as they are. The base checkout must have its
dependencies installed.

**What it compares,** keyed by `sourceID`:

- the planned sources;
- each source's origin, kind, declaring model path, `sourceEntityId`, compiler
  key, wire `sql`, auto-run table name (with no prior manifest entry),
  `name=`/`storage=` fields, freshness, refresh, `queryMetadata` and the whole
  gate outcome (classification, `attributed`, `inheritedRowFilter`), its tier,
  the string reads its build compares, its resolved incremental declaration,
  and the eligibility marks `gateKept` and `ungated`;
- `dependsOn` among the sources both plans hold;
- `refusedSources` by reason;
- `omittedSources` and `omittedFiles`;
- the package's warnings, and, when the load fails, its malformed findings, by
  code, tier, subject and exact message.

Each snapshot also records which sources the package's files declare as
extensions of others (`source: name is base extend …`, read from the text so it
is there when the load fails). E1 and E5 are claimed only for an extension, so
two unrelated sources that compile to one address never pass as E1.

**Output.** With `--json`, stdout is a JSON list of rows, sorted by `sourceID`:

```json
[
   {
      "sourceID": "ext@<pkg>/m.malloy",
      "class": "E1_inherited_only_left_plan",
      "detail": "…",
      "digest": "<sha256 of the whole difference>"
   }
]
```

`sourceID` names a source (`name@<pkg>/<file>`, the staged path written
`<pkg>`), an omitted file, a finding's subject, or `""` for the package. Every
fact names the staged package as `<pkg>`, a base's snapshot included (one from
before string reads were normalized is rewritten as it is read). A string read
with no `held` names (one from before #2092) compares as holding its `names`,
so only a `held` that differs from them moves.

One limitation remains: a source's `sourceEntityId` and `compilerKey` hash
the stage path, which is a new temp directory on every run. A row whose digest
includes an address (a `sourceEntityId moved` or `compilerKey moved` row, or a
detail or finding that quotes an address) therefore gets a different digest
every run, and cannot be allowlisted if it is ever `unexpected`. The planned
follow-up is for `diffPlans` to replace each address and compiler key in the
digest input with a stable token, such as `addr(<sourceID>)`.

Without `--json` the same rows print as a Markdown table under a line naming
both releases. Log lines go to stderr.

**Classes.** Each difference is one of the changes the native `#@ persist`
planner is expected to make, or `unexpected`:

| `class`                                  | The expected difference                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| ---------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `E1_inherited_only_left_plan`            | a base-only `persist` source that owns no table of its own by the ownership rule (the candidate's `tableOwners` records `none`) and extends a source both plans hold at its address; a downstream's edge to it that moved to that source; or that source's freshness moving to the fold of its own and the left sources' (narrowest window, the stamping rule's fallback)                                                                                                     |
| `E2_materialize_on_inherited_planned`    | an `inherited_persist` refusal now planned as a `#(materialize)` chain over its base's table                                                                                                                                                                                                                                                                                                                                                                                  |
| `E3_shared_address_advisory_gone`        | `persist-incremental-shared-address` gone for an address an E1 source shared                                                                                                                                                                                                                                                                                                                                                                                                  |
| `E4_omission_code_renamed`               | `v1_build_companion_failed` now reported as `persist_companion_failed`                                                                                                                                                                                                                                                                                                                                                                                                        |
| `E5_not_materializable_on_declarer_only` | a `persist-not-materializable` finding gone from a source that extends a declarer whose finding is unchanged, the load failing either way                                                                                                                                                                                                                                                                                                                                     |
| `E6_base_unrefused`                      | a source refused only for another source at its address with the same reason (the refusal's `sharedWith`), which left the plan; now planned                                                                                                                                                                                                                                                                                                                                   |
| `E7_persist_over_materialize_planned`    | a `storage=` `#@ persist` over a `#(materialize)` table, once refused `upstream_table_unusable`, now planned                                                                                                                                                                                                                                                                                                                                                                  |
| `E8_sql_upstream_stored`                 | a new edge to a persisted `.sql()` source, or a refusal at plan whose message names one the candidate plans                                                                                                                                                                                                                                                                                                                                                                   |
| `E9_preaggregate_warning_text`           | only the text or count of a finding a `#@ preaggregate` line raised changed (its deprecation warning, or a `rollup-*` code about a measure such a line annotates): same code, subject and tier, same load outcome                                                                                                                                                                                                                                                             |
| `E10_declaring_file_layers`              | a persisted source another file imports whose freshness or `queryMetadata` moved, where that importer's `##` layer text for the fact differs from the declaring file's; never a gate move, and never a freshness that loosened                                                                                                                                                                                                                                                |
| `E11_preaggregate_judged_as_rollup`      | a `#@ preaggregate` line now judged by `#(rollup)`'s rules alone: a base-only finding of one of v1's four spelling-only rules (a grain through a join, conflicting destinations or containers at one grain, a `storage=` with a quote or backslash, a fan-out join), the base's `join_not_in_grain` refusal it made, the rollups of the source it names now planned, and, when the base's load failed for those findings alone, the load row and what the candidate now plans |
| `E12_incremental_judged_on_refused`      | the candidate's load newly failing only on an incremental-declaration rejection (`refresh="incremental"` with no `watermark=`, and the other keys judged without the build's columns) of a source the base refused `free_parameter`, with the rows that failure takes away                                                                                                                                                                                                    |
| `E13_unbound_parameter_refused`          | a source with an unbound parameter newly refused `free_parameter` (a database `#@ persist` query the base planned, or a rollup the base left out as `rollup_companion_failed`), its `*-not-built` warning, and its refusal message reworded, each only for a source either side's compiled models record with an unbound parameter (`unboundParameters`); holds from a v2 base too                                                                                            |
| `E14_unkeyable_refused_by_name`          | a source the base omitted `unkeyable` (an extension of a bound invocation of a source that reads the parameter it binds), now refused `bound_invocation_unkeyable` with its `*-not-built` warning; only for a source the base omitted so; holds from a v2 base too                                                                                                                                                                                                            |
| `E15_storage_over_pair_table_planned`    | a `storage=` persisted view, named query or `#@ persist` source the base refused `upstream_table_unusable`, now planned with an edge to a `#(materialize)` pair table (`kind: "pair"`) stored in the same destination, which its build reads with the join put back; its `*-not-built` warning gone, and its table's storage advisory; holds from a v2 base too                                                                                                               |
| `unexpected`                             | anything else: a moved address, key, SQL, name or edge, a changed reason, a new or missing finding, a one-sided load failure                                                                                                                                                                                                                                                                                                                                                  |

**E11 and E12 are proven, not assumed.** A diff with an E11 row also plans, with the candidate, the
package with each `#@ preaggregate` line written as its `#(rollup)` line: every difference between
the two plans but the deprecation warning is an `unexpected` row, and a new rollup is E11 only at a
grain a `#@ preaggregate` line on its base declares. When the base's load failed only on the rules v1 applied to that spelling, the base also plans the package with its `#@ preaggregate` lines removed, and every source but a rollup is compared with the candidate's. A diff with an E12 row plans, with the
candidate, the package with the rejected sources' incremental keys removed, and compares every
other source with the base's plan there.

**Only across the planner change.** Each snapshot records `persistLeg`, the
planner that planned its `#@ persist` sources (`v1`, Malloy core's walk; `v2`,
the native persist leg). E1 to E12 are accepted only when the base is `v1` and
the candidate `v2`. On any other pair every difference is `unexpected`, and the
row's detail names the class it resembles.

**Profiles.** `--profile` is the settings profile both sides plan under:
`address-dest=` sets `persist.addressIncludesDestination` (default the
deployment's), which changes how tables are addressed, so a flip gate runs the
diff once per profile.

**Hand-accepted rows.** `--allow` names a JSON list of
`{package, sourceID, class, digest}` (`package` is the fixture's
`publisher.json` name, `digest` as the row prints it; a `detail` may be kept
for the reader and is not matched). A row matching an entry on all four is
printed with `"accepted": true` and does not fail the diff. The digest covers
the whole difference, not the cut detail, and the package keeps one fixture's
acceptance from matching another's row: a reviewed change that no class
describes, such as a refusal reason that moved between a pinned release and the
base commit.

**Exit codes:** `0` when every row is an expected class or accepted (or there are
none), `1` when a row is `unexpected` and not accepted, `2` when the diff could not run: a missing package
or checkout, a base whose runner predates `--plan-snapshot`, or a side that
crashed. The reason is on stderr.

Two plans from the same planner do not differ, so before the native planner
lands a clean diff is `[]`.

### `--plan-snapshot`: one side of a plan-diff

```bash
bun scripts/v1-cutover-conformance.ts --plan-snapshot --package <dir> --stage <dir>
```

It copies the package to `<stage>/env/pkg` (the stage is emptied first), loads
it as the cutover runner does (`storage=` on, materialization v2 on, the package
sandbox standing in for a warehouse), and prints the plan as JSON. Exits `3`
when it cannot plan.

### `--package … --queries …`: live against served

```bash
bun scripts/v1-cutover-conformance.ts --package <dir> --queries <file.json> [--json]
```

It answers each query of a DuckDB package snapshot live and served, and prints
one row per query. Exits `0` when no verdict is `bug`, `1` when one is, `2` on a
usage error, and `3` when the run fails.
