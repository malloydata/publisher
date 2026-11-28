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
  `name=`/`storage=` fields, freshness, refresh and gate classification;
- `dependsOn` among the sources both plans hold;
- `refusedSources` by reason;
- `omittedSources` and `omittedFiles`;
- the package's warnings, and, when the load fails, its malformed findings, by
  code, subject and exact message.

**Output.** With `--json`, stdout is a JSON list of rows, sorted by `sourceID`:

```json
[
   {
      "sourceID": "ext@<pkg>/m.malloy",
      "class": "E1_inherited_only_left_plan",
      "detail": "…"
   }
]
```

`sourceID` names a source (`name@<pkg>/<file>`, the staged path written
`<pkg>`), an omitted file, a finding's subject, or `""` for the package. Without
`--json` the same rows print as a Markdown table under a line naming both
releases. Log lines go to stderr.

**Classes.** Each difference is one of the changes the native `#@ persist`
planner is expected to make, or `unexpected`:

| `class`                                  | The expected difference                                                                                                      |
| ---------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------- |
| `E1_inherited_only_left_plan`            | a base-only `persist` source whose address a source both plans hold still has                                                |
| `E2_materialize_on_inherited_planned`    | an `inherited_persist` refusal now planned as a `#(materialize)` chain over its base's table                                 |
| `E3_shared_address_advisory_gone`        | `persist-incremental-shared-address` gone, where an inherited-only source (an E1) was the other sharer                       |
| `E4_omission_code_renamed`               | `v1_build_companion_failed` now reported as `persist_companion_failed`                                                       |
| `E5_not_materializable_on_declarer_only` | a `persist-not-materializable` finding gone from an extension, the load failing on the declaring source either way           |
| `E6_base_unrefused`                      | a source refused only because a source sharing its table was refused, now planned                                            |
| `E7_persist_over_materialize_planned`    | a `storage=` `#@ persist` over a `#(materialize)` table, once refused `upstream_table_unusable`, now planned                 |
| `E8_sql_upstream_stored`                 | a new edge to a persisted `.sql()` source, or a refusal at plan over one                                                     |
| `E9_preaggregate_warning_text`           | `deprecated-preaggregate-annotation`'s message changed for the same subject                                                  |
| `unexpected`                             | anything else: a moved address, key, SQL, name or edge, a changed reason, a new or missing finding, a one-sided load failure |

**Exit codes:** `0` when every row is an expected class (or there are none), `1`
when a row is `unexpected`, `2` when the diff could not run: a missing package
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
