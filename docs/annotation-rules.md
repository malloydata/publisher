# Annotation rules

Every annotation Publisher reads, and every code it reports about one, follows the rules on this
page. Each rule names where the code enforces it. Where Publisher does not yet follow a rule, the
rule says so under **Not yet**, rather than leaving the exception for a reader to find.

The routes themselves, and what each one does, are documented where they are used:
[materialization](materialization.md), [rollups](preaggregation.md), [extracts](extracts.md),
[`#(authorize)` and `#(access_filter)`](authorize.md), [`#(classification)` and
`#(carries)`](classification.md), [givens](givens.md), and [reports](reports.md). Each route's
placement, payload, keys and codes are in the generated [annotation reference](annotation-reference.md).
The near-miss warnings are in [Annotations that do nothing](packages.md#annotations-that-do-nothing),
and the old key forms with their rewrites in [Old key forms](packages.md#old-key-forms). The format
every checker prints its findings in is the [check format](check-format.md).

**Terms.** A _route_ is the word in an annotation's prefix: `#(materialize)` is on route
`materialize`, `#@ persist` on Malloy's `@` route, and a bare `# x` on the empty route. The
_registry_ is `PUBLISHER_ROUTES` in `packages/server/src/service/core/annotations/annotation_reader.ts`, which lists
each route Publisher reads, where it attaches, how its payload reads, and, for a closed route, its
accepted and retired keys. _Fails the load_ means the publish answers 4xx and the package does not
serve (it is listed in `loadErrors`). _Refused alone_ means one item is not built or not served,
and the rest of the package loads. _Warns_ means the package loads and serves, and a package warning
carries the code.

## The rules, one per decision

Each row is one rule, with the code it reports and its outcome. `<route>` is the route's code word:
its name with `_` written `-` (`access-filter`), `persist` for `#@`, and the route an alias spells
for an alias (`markdown` for `#(text)`, `rollup` for the retired `#(preaggregate)`).

Each route's findings fail the load unless the route's `enforcement` is `warn` (`PUBLISHER_ROUTES`
in `annotation_reader.ts`), which reports the same codes as warnings while deployed packages still
write the route: `#(filter)`, `#(agent-hidden)` and `##(filters)` today. A route deprecated as a
whole (`replacedBy`) has its own switch, `deprecation`: `warn` reports `deprecated-<route>`, still
read; `fail` fails the load as `<route>-retired`, with the rewrite. Moving a route to failing is
one line in its registry entry.

| Rule                                                                                                                                                                                                                                                                                                                                                                   | Code                                                                                                                                                                                                                                         | Outcome                                                                  |
| ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------ |
| A note on an owned route where the route does not attach (a `#(classification)` on a source, an `#(index)` on a measure, view or join)                                                                                                                                                                                                                                 | `<route>-invalid`                                                                                                                                                                                                                            | fails the load                                                           |
| A note on an owned route whose tag payload does not parse                                                                                                                                                                                                                                                                                                              | `<route>-unparseable`                                                                                                                                                                                                                        | fails the load                                                           |
| A key a closed route does not take                                                                                                                                                                                                                                                                                                                                     | `<route>-unknown-key`                                                                                                                                                                                                                        | fails the load                                                           |
| A deletion (`-key`) of a key the route neither takes nor has retired (`#(index) -bogus`, `# drill { -bogus }`); deleting a key it takes or has retired (`#(materialize) -storage`, `-sharing`) declares nothing                                                                                                                                                        | as that key: `<route>-unknown-key`                                                                                                                                                                                                           | as that key: fails the load, or warns on a route or owned tag that warns |
| A plain `key=` (or a bare `key`) written after a `-key` deleted it on the same route of the same object, on a route Publisher reads (on the `#` route, a tag it owns; never a render tag). Malloy keeps the deletion, so the key stays deleted; only `key:=` sets it again, and a key written into a deleted group (`-freshness`, then `freshness.window=`) is set     | `annotation-deleted-key-reset`, naming both lines                                                                                                                                                                                            | warns                                                                    |
| A note on a route deprecated as a whole, where it attaches                                                                                                                                                                                                                                                                                                             | `deprecated-<route>` while its `deprecation` is `warn` (`deprecated-agent-hidden`, `deprecated-filter`, `deprecated-filters`); `<route>-retired` once it is `fail` (`text-retired`, `preaggregate-retired`, `dbt-retired`, `ingest-retired`) | warns, or fails the load                                                 |
| A key a tag Publisher owns on the `#` route does not read: on a given, any key that is not a control's; on `# drill`, any but `to` and `given`; on the model's `## dashboard`, any but `columns`                                                                                                                                                                       | `given-control-unknown-key`, `drill-unknown-key`, `dashboard-unknown-key`                                                                                                                                                                    | warns                                                                    |
| A key a route has retired (`partition=`, `sharing=`, `schedule=`, `realization=`)                                                                                                                                                                                                                                                                                      | `<route>-retired-key`                                                                                                                                                                                                                        | fails the load                                                           |
| `namespace=` on `#(rollup)`, in any case                                                                                                                                                                                                                                                                                                                               | `rollup-retired-key`, with the `name=` to write                                                                                                                                                                                              | fails the load                                                           |
| A bare `#` or `##` tag whose first word is an owned route, reserved routes (`test`, `pipeline`, `contract`) and the `text` alias included: `# doc Revenue`, `# index`, `# authorize …`                                                                                                                                                                                 | `<route>-invalid`, with the bracketed rewrite                                                                                                                                                                                                | fails the load                                                           |
| A bare `#` or `##` tag whose first word is `dbt` or `ingest`, routes retired for `#(pipeline)`                                                                                                                                                                                                                                                                         | `dbt-retired`, `ingest-retired`, with the `#(pipeline) dbt=…` or `#(pipeline) dlt=…` rewrite                                                                                                                                                 | fails the load                                                           |
| `# persist` and `# preaggregate` (a bare tag for a `#@` directive)                                                                                                                                                                                                                                                                                                     | `materialization-near-miss`                                                                                                                                                                                                                  | fails the load                                                           |
| A route note before a statement (`dimension:`, `measure:`, `join_one:`, `view:`, `rename:`, `select:`, `group_by:`, `aggregate:`, `calculate:`, `nest:`, …) or an include list (`public:`, `private:`, `internal:`) that covers two or more fields                                                                                                                     | `<route>-invalid`                                                                                                                                                                                                                            | fails the load                                                           |
| The same note before a statement or list that covers one field (`#(column) compare="exact"` before a one-field `select:` included)                                                                                                                                                                                                                                     | none: it is that field's note                                                                                                                                                                                                                | read                                                                     |
| A near miss of a materialization route or directive (`#(materialise)`, `#(extrct)`, `#@persist`, `#@ persits`)                                                                                                                                                                                                                                                         | `materialization-near-miss`                                                                                                                                                                                                                  | fails the load                                                           |
| A near miss of another owned route (`#(clasification)`, `# (doc)`)                                                                                                                                                                                                                                                                                                     | `annotation-near-miss`                                                                                                                                                                                                                       | warns                                                                    |
| A prefix Malloy cannot route (`#percent`)                                                                                                                                                                                                                                                                                                                              | `annotation-malformed-route`                                                                                                                                                                                                                 | warns                                                                    |
| An old key form: a comma-string `merge_key=`, `queryMetadata.*` (and `## materialization.queryMetadata.*`), keys inside `#@ persist { }`, a quoted number, a word-unit duration                                                                                                                                                                                        | `annotation-old-key-form`, with the rewrite                                                                                                                                                                                                  | fails the load                                                           |
| A `query_metadata` property that is not a plain name with a string value (a number, a boolean or a date), on `#(materialize)`, `#(extract)`, `##`, `#@` or in publisher.json                                                                                                                                                                                           | `query-metadata-invalid`, with the value quoted exactly as written on a `##` or `#@` line                                                                                                                                                    | fails the load                                                           |
| `#(index_values)`, the retired spelling of `#(index)`                                                                                                                                                                                                                                                                                                                  | `index-values-retired`, with the rewrite to `#(index)`                                                                                                                                                                                       | fails the load                                                           |
| A note on `#(dbt)` or `#(ingest)`, wherever it is written and in any case (`#(DBT)`): reserved routes retired for `#(pipeline)`, which dbt and dlt share, each by its own key                                                                                                                                                                                          | `dbt-retired`, `ingest-retired`, with the rewrite to `#(pipeline) dbt=…` or `#(pipeline) dlt=…`                                                                                                                                              | fails the load                                                           |
| A near miss of `#(dbt)` or `#(ingest)` (`#(dbtt)`)                                                                                                                                                                                                                                                                                                                     | `annotation-near-miss`, pointing at `#(pipeline)`                                                                                                                                                                                            | warns                                                                    |
| The index rule: only `#(index)`, exactly, on a line of its own, on a dimension, with `freshness.window=` (`refresh=` and `freshness.fallback=` pass this check, and the load then fails on them as `freshness-key-unknown` and `freshness-fallback-not-allowed`); a spaced or glued spelling, a bare word, text after it on the line, or a value its key does not take | `index-invalid` (`index-unparseable`, `index-unknown-key`, `index-retired-key` as above)                                                                                                                                                     | fails the load                                                           |
| `#(column)` on any field, outputs included: only `compare="exact"`                                                                                                                                                                                                                                                                                                     | `column-unparseable`, `column-unknown-key`, `column-invalid`                                                                                                                                                                                 | fails the load                                                           |
| `#(dbmeta)` with a key other than `description=`, or a path under it (`description.lang=`)                                                                                                                                                                                                                                                                             | `dbmeta-unknown-key`                                                                                                                                                                                                                         | fails the load                                                           |
| `freshness.fallback` other than `live` or `refuse` (the retired `"fail"` and `"stale_ok"` included, each named with its fix), or a `freshness.window` or `freshness.max` that is not a whole number above zero and one unit, on any route that takes them                                                                                                              | the route's `-invalid` (`persist-invalid`, `materialize-invalid`, `rollup-invalid`, `index-invalid`); `materialize-invalid` on a model file's `##`                                                                                           | fails the load                                                           |
| `#@ persist` with a Publisher key (`name=`, `refresh=`, `freshness.*`, `watermark=`, `merge_key=`, `lookback=`, `query_metadata`) on a view or named query                                                                                                                                                                                                             | `persist-retired-key`, with the `#(materialize)` rewrite                                                                                                                                                                                     | fails the load                                                           |
| Any other positive `#@ persist`, bare or keyed, on a source, a view or a named query                                                                                                                                                                                                                                                                                   | `persist-retired`, with the `#(materialize)` rewrite carrying the same keys                                                                                                                                                                  | fails the load                                                           |
| `#@ -persist`                                                                                                                                                                                                                                                                                                                                                          | none                                                                                                                                                                                                                                         | read, everywhere                                                         |
| `#(materialize)` on a view or named query: `inline=`, an incremental key, or beside `#@ persist` on the same object                                                                                                                                                                                                                                                    | `materialize-view-invalid`, `materialize-query-invalid`                                                                                                                                                                                      | fails the load                                                           |
| `#(materialize) storage=` on a view or named query                                                                                                                                                                                                                                                                                                                     | `materialize-retired-key`, with the `#(extract) into=` rewrite                                                                                                                                                                               | fails the load                                                           |
| `#@ persist storage=` on a view or named query                                                                                                                                                                                                                                                                                                                         | `persist-retired-key`, with the `#(extract) into=` rewrite                                                                                                                                                                                   | fails the load                                                           |
| `storage=` on a source (`#(materialize)` or `#@ persist`)                                                                                                                                                                                                                                                                                                              | `storage-retired`, with the `#(extract) into=` rewrite                                                                                                                                                                                       | fails the load                                                           |
| `storage="<dest>"` on a rollup                                                                                                                                                                                                                                                                                                                                         | `storage-retired`: remove it, the rollup is built in its base's warehouse                                                                                                                                                                    | fails the load                                                           |
| `storage=""` on a rollup                                                                                                                                                                                                                                                                                                                                               | `rollup-invalid`                                                                                                                                                                                                                             | fails the load                                                           |
| `#(extract)` beside `#(materialize)` or `#@ persist` on the same object                                                                                                                                                                                                                                                                                                | `extract-and-stored`                                                                                                                                                                                                                         | fails the load                                                           |
| An annotation walk that ran out of budget, so some notes were not checked                                                                                                                                                                                                                                                                                              | `annotation-walk-incomplete`                                                                                                                                                                                                                 | fails the load                                                           |
| `#@ preaggregate`, `#@ -preaggregate` or `#(preaggregate)`, the retired spellings of `#(rollup)`                                                                                                                                                                                                                                                                       | `preaggregate-retired`, saying to write `#(rollup)` with the same keys                                                                                                                                                                       | fails the load                                                           |

**Held: renderer and report tags.** The quoting of report, given and drill values (`layout=grid`,
`kind=text`, `control=select`, `drill given=X`), a boolean written `autorun=false`, and `break=false`
or `# break=@false` keep loading, with no warning. The builders and these docs write the quoted
forms (`layout="grid"`, `autorun=@false`, no `break` when it is off), which every release reads the
same.

## 1. The prefix rule

**Every tag Publisher gives meaning to is written `#(route) key=value` (or `##(route)` on a model
file). A bare `#` or `##` tag is presentation: the renderer's, the Console's, a report's.**

The bracket is how a reader knows who owns a tag. Malloy routes a note by its prefix
(`routeOf` in `@malloydata/malloy`), and Publisher asks Malloy rather than matching text:
`declaresRoute` and `routeOfNote` in `annotation_reader.ts` are the only way a reader asks "is this
a `#(materialize)` note", and the annotation ratchet in `layer_rules.spec.ts` fails a reader that
uses a regular expression of its own.

Malloy's own sigil routes are not bare tags and keep their spelling: `#@` (persistence:
`#@ persist`, `#@ -persist`), `##!` (compiler flags) and `#"`
(a doc string).

Where it is enforced (`packages/server/src/service/model/annotation_near_miss.ts`):

- **A bare tag named for an owned route fails the load.** A bare `#` or `##` tag whose first word is
  a route Publisher owns or reserves is a render tag nothing reads, so it fails with the route's
  `-invalid` code and the bracketed rewrite: `# doc Revenue` becomes `#(doc) Revenue`, and
  `# materialize { name="t" }` becomes `#(materialize) name="t"`. A reserved word (`# test`) says the
  route is reserved and not read yet. The one exemption is `column`, because the renderer reads
  `# column { … }` as its own tag. A longer word (`# documentation`), a capitalized one (`# Doc`)
  and the renderer's tags (`# bar_chart`) are untouched.
- **A note that reaches for an owned route but misses it is reported.** A near miss of a
  materialization route fails the load (`materialization-near-miss`); any other is an
  `annotation-near-miss` warning, because a route that merely looks like one of Publisher's may be
  another app's. A misspelled gate (`#(authorise)`) is refused by the gate check itself.

**Given helper text follows the rule.** A given's description is presentation, so it is the bare
tag `# description="…"`, which the server returns as `Given.description` and the report builder
writes. `#(description="…")` is an app route that does not exist: for a value of more than one word
Malloy reports `malformed-route`, and it is listed as deprecated in
[publisher-v1.md](publisher-v1.md#model-annotations). See [givens](givens.md#annotations) for
which spelling the Console's given control renders today.

**Not yet.**

- Model-file tags that change behaviour are bare: `## query_metadata.*`, read by `model.ts`
  ([query-metadata.md](query-metadata.md)); `## queryMetadata.*` is an old key form. A model
  file's `## freshness.*` (and `## materialization.freshness.*`) is no longer read since 0.26.0,
  and warns `freshness-key-unknown` ([freshness.md](freshness.md#22-where-a-window-comes-from)).
- Route names mix casing: `access_filter` is snake_case and `agent-hidden` is kebab-case.
- `#(agent-hidden)` is deprecated, warns, and has no effect: nothing reads it, so a marked source
  appears in agent retrieval and the agent catalog like any other (`ignored` in its registry entry).
  The way to keep a source from agents is `index.malloy` curation, which also makes it unqueryable
  by name.
- The unknown-key findings on the `#` route's owned tags warn: failing the load on them is a later
  decision, after a scan of deployed packages. The artifact tag's keys are the report lint's
  (`does nothing in Publisher`), read from the registry, with no code yet.

## 2. Casing

| What                                                                                                                                                                                                                           | Casing          | Examples                                                                                                                                                                                       | Where                                                                                                                                                                                                                                     |
| ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | --------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| A code an author or agent reads: a package warning's `code`, a load line's `[code]`, an `ExtractFinding.code`, a check problem's `code`                                                                                        | kebab-case      | `persist-unknown-key`, `extract-origin-unreachable`, `annotation-old-key-form`                                                                                                                 | `codesOfLines` in `annotation_reader.ts` reads a load line's trailing `[code]` as `[a-z][a-z0-9-]*`, so a code spelled any other way is not carried into `loadErrors[].codes`; `extract_findings.ts` states the same for extract findings |
| An HTTP error `reason`, a path-report reason, and every v1 `reason`                                                                                                                                                            | SCREAMING_SNAKE | `EXTRACT_AWAITING_BUILD`, `PACKAGE_IS_VERSIONED`, `MANIFEST_UNAVAILABLE`, `READ_FAILED`, `STALE` (`SkipReason`), v1's `EXTRACT_READER_STORED`                                                  | `errors.ts`; `SkipReason` in `api-doc.yaml`; reasons in `api-doc.v1.yaml`                                                                                                                                                                 |
| A v0 refusal reason, a state, an enum value an author writes, a log code, a v1 enum value other than a `reason` (but see publisher-v1.md A31's exceptions), and, as an exception to the kebab-case row, a `SourceFailure.code` | lower_snake     | `free_parameter`, `extract_reader_stored` (`RefusedSource.reason`), `awaiting_build`, `bound`, `live_fallback`, `ducklake_catalog_unavailable`, `table_owned_elsewhere` (`SourceFailure.code`) | `RefusedSource` and `SourceFailure` in `api-doc.yaml`; the enum rule in [publisher-v1.md](publisher-v1.md) (decision A31)                                                                                                                 |

A reason has one spelling per API: v0 spells a refusal reason lower_snake and v1 spells the same
reason SCREAMING_SNAKE (`extract_reader_stored` / `EXTRACT_READER_STORED`, as
[extracts.md](extracts.md#findings) lists them side by side). v1's other enum values are
lowercase snake_case, with the exceptions [publisher-v1.md](publisher-v1.md) names.

**A value added to an existing enum follows that enum's case.** An existing enum is one field's set
of values, such as `SourceFailure.code`; a new family is a new field or a new value set. One enum
never mixes two casings, so a new value takes the spelling its enum's older values share, even
where the table above would choose another. `SourceFailure.code`'s values shipped in snake_case
and keep that spelling, so a new value such as `tests_failed` is snake_case too (not
`tests-failed`). Kebab-case is the rule for a code that starts a new family, not for a value
joining an existing one.

## 3. Keys and values

Inside a route's payload:

- **Keys are snake_case**: `merge_key`, `freshness.window`, `query_metadata`. A name the author
  chooses is exempt: a given's name under `givens { }`, and each property name under
  `query_metadata.<name>`.
- **A group is dotted**: `freshness.window="24h"`, never a camelCase or separate key.
- **A string or an enum value is quoted**: `refresh="incremental"`, `compare="exact"`,
  `freshness.fallback="live"`.
- **A number is unquoted**: `lookback=100` on an extract, `columns=3`, `rowspan=2`. A quoted number
  on a numeric key is an old form.
- **A duration is a quoted whole number and one letter unit**: `"90s"`, `"30m"`, `"6h"`, `"2d"`,
  `"1w"`. A word unit (`"2 days"`) is an old form.
- **A list is a bracketed list of quoted strings**: `grain=["category", "order_day"]`,
  `merge_key=["order_id", "region"]`. A single value stands for a one-item list
  (`merge_key="order_id"`); a comma-separated string is an old form, never split.
- **A bare word is a flag, and a flag means true**: `#@ persist` is read as `tag.has("persist")`.
  A bare word is a key like any other, so on a closed route an unknown bare word is an unknown key.
- **Each key has one home.** `#(materialize) name=…`, never a key inside `#@ persist { }`.

Where it is enforced: the closed key sets are `MATERIALIZE_KEYS`, `ROLLUP_ROUTE_KEYS`,
`EXTRACT_KEYS`, `INDEX_KEYS`, `COLUMN_KEYS`, `DBMETA_KEYS` and the `@` route's keys in
`annotation_reader.ts`, checked by `readRouteTag`, which also checks the keys inside a `freshness`
group (`FRESHNESS_KEYS`); `#(dbmeta)`'s are checked by `dbmeta_note.ts`.
The old forms are found by `old_key_forms.ts`, which reads each note with MOTLY's own statement
parser, because the parsed tag cannot tell `"100"` from `100`; each fails the load as
`annotation-old-key-form` and prints its rewrite. On `#(extract)` an old form can fail first as
`extract-invalid` or `extract-unknown-key`.

**Not yet.**

- Quoting a string or an enum is a writing rule, not a check: an unquoted enum on a materialization
  route (`refresh=incremental`, `freshness.fallback=live`) parses as the quoted one and loads. So do
  the held renderer and report tags (see [the rules](#the-rules-one-per-decision)).
- Below the top level, only the `freshness` group, `#(index)`'s keys and `#(dbmeta)`'s `description`
  are checked. Any other
  dotted key under an accepted key is not.

## 4. Suffix to outcome

A code's suffix (or prefix) tells its outcome:

| Code                                                              | Outcome                                                                                                                             | Severity                                    |
| ----------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------- |
| ends `-invalid`, `-unknown-key`, `-unparseable` or `-retired-key` | fails the load; never a warning on a serving package                                                                                | appears in the load error, not as a warning |
| ends `-not-built`                                                 | refused alone: that item is not built, its queries answer live, the package loads, and a `refusedSources` record carries its reason | `warn`, never `error`                       |
| starts `deprecated-`                                              | warns: the old spelling is still read as before, and the message names the rewrite                                                  | `warn`                                      |

Where it is enforced: the taxonomy is written down beside the codes in `annotation_reader.ts`
(above `MATERIALIZE_INVALID_CODE`), and every finding `readRouteTag` makes for an unknown or
retired key is `outcome: "malformed"`, which fails the publish and the load. The codes the load
counts, grouped by outcome, are `ANNOTATION_FINDING_CODES` in `materialization_metrics.ts`. The table
in [materialization.md](materialization.md#fails-the-load-or-refused-alone) lists the codes.

The rule runs one way. A code with one of these suffixes always has its outcome, but a code without
one is not therefore a warning: `annotation-old-key-form`, `annotation-walk-incomplete`,
`materialization-near-miss`, `materialization-table-collision`,
`rollup-not-a-measure`, `rollup-unknown-grain`, `rollup-not-mergeable` and `extract-and-stored` fail
the load too. A `-near-miss` code has both outcomes: `materialization-near-miss` fails the load and
`annotation-near-miss` warns.

**The extract family is the exception.** An `extract-*` code's outcome is set by what the finding is
about, and for some findings by whether a generation is already bound, not by its suffix
([extracts.md, the outcome rule](extracts.md#findings)):

- A declaration finding fails the load: `extract-invalid`, `extract-unparseable`,
  `extract-unknown-key`, `extract-not-query`, `extract-into-invalid` and the rest of the
  declaration table.
- An author's or configuration's finding fails the load whether or not a generation is bound.
- An origin-state finding (`extract-origin-unreachable`, `extract-type-unmapped`,
  `extract-origin-incompatible` and the others in that row) refuses that extract alone when nothing
  is bound (409 `SOURCE_REFUSED` with its own `extract-*` finding), and the rest of the package serves. With a generation bound it
  holds: it keeps serving that generation, warned. Whether its next build is attempted, and what a
  run then serves, is in [extracts.md](extracts.md#findings). A query that cannot compile against its
  origin, with no generation bound at its address, fails the load instead when a file reads its
  target's columns.
- `extract-upstream-refused` always refuses that extract alone, whatever is bound.
- `extract-merge-key-invalid` is a `merge_key=` list of more than one column, and fails the load
  (compound keys are not supported on extracts yet). A key that is not unique or null in a delta
  fails that one build instead, as `extract-merge-key-not-unique` or `extract-merge-key-null`.

There is no `extract-not-built`, because whether a finding refuses alone depends on the bound
generation, so a suffix would mislead. There is no `extract-retired-key`. How an extract's output
column compares is `#(column)`'s, with its own codes.

**Not yet.**

- `filter-unparseable`, `filter-unknown-key` and `filter-invalid`, on the deprecated `#(filter)`
  route, warn while the route's enforcement is `warn`. A malformed `required` or `implicit` note
  also makes its source refuse queries, and a second `filter-invalid`, an `error` that does not fail
  the load, says so (`filter_note_warnings.ts`).
- "Retired" has two outcomes in this release. `partition=`, `sharing=`, `schedule=`,
  `realization=`, and `storage=` on a `#(materialize)` view or named query, are retired keys and fail
  the load, and `storage=` everywhere else fails it as `storage-retired`
  ([extracts.md](extracts.md#retired-storage-declarations)). A positive `#@ persist` is a retired
  directive and fails the load (`persist-retired`).

## 5. Line base and severity

- **An API object counts lines from 0**: `ExtractFinding.location.line`, a compile problem's
  `at.range`, a render log message's `range`, and v1's `Range`, as Malloy and LSP do. The
  `ExtractFinding.location.line` description in `api-doc.yaml` states the rule for every structured
  line field.
- **Anything a tool prints counts lines from 1**: an annotation finding's load line and package
  warning, which lead with the place, `model.malloy line 3: <the note>: <what is wrong>; <the fix>.
[index-invalid]`; `publisher --check`'s `file:line:col` text and its GitHub annotation (`check.ts`
  adds one to the compiler's 0-based position); and the [check format](check-format.md)'s JSON
  document.
- **A finding's severity is `error` or `warn`**, and nothing else: `PackageWarning.severity` is
  `error | warn`, and `ExtractFinding.severity` is always `error`. Compiler problems and render log
  messages keep the compiler's own levels (`info`, `debug`), which v1's `Severity` also lists.
  Printed text uses the compiler's words, `error:` and `warning:` (and `publisher --check`'s
  `note:` for a materialized item's state), while the JSON and the API spell it `warn`.

**Not yet.** Lines the materialization planner writes outside the annotation scan, such as an
extract's load line, still lead `<file>:<line>:`. Both forms count from 1.

## 6. Placement

Two keys name where a stored table goes, and they mean different things:

- **`into=`** names a table that readers address by name. `#(extract) into="credible.orders"`
  builds the copy that `credible.table('orders')` reads, and that the target answers from
  ([extracts.md](extracts.md#readers-are-bound-at-load)).
- **`name=`** names a table that stands in for a source, view or query. Queries name the source,
  never the table, and Publisher reads the table in its place. `name=` is optional on
  `#(materialize)` (on a source, a view or a named query) and on `#(rollup)`; without it Publisher
  picks a readable name ([materialization.md](materialization.md)). On `#@ persist` it is a
  Publisher key: it fails the load on a view or named query, and warns on a source, with the
  `#(materialize) name=` rewrite. A source moved from `#@ persist name=` to `#(materialize) name=`
  rebuilds once, under the same table name; a view or query moves with no rebuild.

`#(extract)` takes `into=` only: `name=` and `storage=` on it are `extract-unknown-key`
(`EXTRACT_KEYS`). `#(extract) into=` is the one spelling to write for a copy in a managed DuckLake
database; `storage=` is retired (see [the rules](#the-rules-one-per-decision)).
