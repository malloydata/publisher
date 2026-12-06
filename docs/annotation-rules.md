# Annotation rules

Every annotation Publisher reads, and every code it reports about one, follows the rules on this
page. Each rule names where the code enforces it. Where `main` does not yet follow a rule, the
rule says so under **Not yet**, rather than leaving the exception for a reader to find.

The routes themselves, and what each one does, are documented where they are used:
[materialization](materialization.md), [rollups](preaggregation.md), [extracts](extracts.md),
[`#(authorize)` and `#(access_filter)`](authorize.md), [`#(classification)` and
`#(carries)`](classification.md), [givens](givens.md), and [reports](reports.md). The near-miss
warnings are in [Annotations that do nothing](packages.md#annotations-that-do-nothing). The
format every checker prints its findings in is the [check format](check-format.md).

**Terms.** A *route* is the word in an annotation's prefix: `#(materialize)` is on route
`materialize`, `#@ persist` on Malloy's `@` route, and a bare `# x` on the empty route. The
*registry* is `PUBLISHER_ROUTES` in `packages/server/src/service/annotation_reader.ts`, which lists
each route Publisher reads, how its payload reads, and, for a closed route, its accepted and
retired keys. *Fails the load* means the publish answers 4xx and the package does not serve (it is
listed in `loadErrors`). *Refused alone* means one item is not built or not served, and the rest of
the package loads.

## 1. The prefix rule

**Every tag Publisher gives meaning to is written `#(route) key=value` (or `##(route)` on a model
file). A bare `#` or `##` tag is presentation: the renderer's, the Console's, a report's.**

The bracket is how a reader knows who owns a tag. Malloy routes a note by its prefix
(`routeOf` in `@malloydata/malloy`), and Publisher asks Malloy rather than matching text:
`declaresRoute` and `routeOfNote` in `annotation_reader.ts` are the only way a reader asks "is this
a `#(materialize)` note", and the annotation ratchet in `layer_rules.spec.ts` fails a reader that
uses a regular expression of its own.

Malloy's own sigil routes are not bare tags and keep their spelling: `#@` (persistence:
`#@ persist`, `#@ -persist`, the deprecated `#@ preaggregate`), `##!` (compiler flags) and `#"`
(a doc string).

A note that reaches for an owned route but misses it is reported
(`packages/server/src/service/annotation_near_miss.ts`): `# persist`, `# (doc)`, `#(clasification)`
and `#@persist` are each an `annotation-near-miss` warning, or a `materialization-near-miss` load
failure for a materialization route.

**Given helper text follows the rule.** A given's description is presentation, so it is the bare
tag `# description="…"`, which the server returns as `Given.description` and the report builder
writes. `#(description="…")` is an app route that does not exist: for a value of more than one word
Malloy reports `malformed-route`, and it is listed as deprecated in
[publisher-v1.md](publisher-v1.md#model-annotations). See [givens](givens.md#annotations) for
which spelling the Console's given control renders today.

**Not yet.**

- Model-file tags that change behaviour are bare: `## freshness.window=` /
  `## freshness.fallback=` (and the same keys inside `## materialization { … }`), read as the
  model layer of a stored table's freshness ([materialization.md](materialization.md#freshness-a-window-and-a-fallback)),
  and `## queryMetadata.*` (with its deprecated `## materialization.queryMetadata.*`), read by
  `model.ts` ([query-metadata.md](query-metadata.md)).
- The scan has no general rule for a bare `#` whose first word is an owned route's name
  (`# classification …`); it catches `# persist`, `# preaggregate` and a bracketed word after a
  space only.
- Route names mix casing: `access_filter` is snake_case and `agent-hidden` is kebab-case.
- Not every route Publisher reads is in the registry: `column` (found by a regular expression in
  `extract_scan.ts`), `agent-hidden` (retrieval's catalog), `filter` (deprecated) and the
  `index_values` spelling are read outside it, so the near-miss scan, which is built from the
  registry, does not know them.

## 2. Casing

| What | Casing | Examples | Where |
|---|---|---|---|
| A code an author or agent reads: a package warning's `code`, a load line's `[code]`, an `ExtractFinding.code`, a check problem's `code` | kebab-case | `persist-unknown-key`, `extract-origin-unreachable`, `annotation-near-miss` | `codesOfLines` in `annotation_reader.ts` reads a load line's trailing `[code]` as `[a-z][a-z0-9-]*`, so a code spelled any other way is not carried into `loadErrors[].codes`; `extract_findings.ts` states the same for extract findings |
| An HTTP error `reason`, a path-report reason, and every v1 enum | SCREAMING_SNAKE | `EXTRACT_AWAITING_BUILD`, `PACKAGE_IS_VERSIONED`, `READ_FAILED`, `STALE` (`SkipReason`), v1's `EXTRACT_READER_STORED` | `errors.ts`; `SkipReason` in `api-doc.yaml`; enums in `api-doc.v1.yaml` |
| A v0 refusal reason, a state, an enum value an author writes, a log code | lower_snake | `free_parameter`, `extract_reader_stored` (`RefusedSource.reason`), `awaiting_build`, `bound`, `stale_ok`, `live_fallback`, `ducklake_catalog_unavailable` | `RefusedSource` in `api-doc.yaml` |

A reason has one spelling per API: v0 spells a refusal reason lower_snake and v1 spells the same
reason SCREAMING_SNAKE (`extract_reader_stored` / `EXTRACT_READER_STORED`, as
[extracts.md](extracts.md#findings) lists them side by side).

## 3. Keys and values

Inside a route's payload:

- **Keys are snake_case**: `merge_key`, `freshness.window`.
- **A group is dotted**: `freshness.window="24h"`, never a camelCase or separate key.
- **A string or an enum value is quoted**: `refresh="incremental"`, `compare="exact"`,
  `freshness.fallback="live"`.
- **A list is a bracketed list of quoted strings**: `grain=["category", "order_day"]`,
  `inline=["carriers"]`.
- **A bare word is a flag, and a flag means true**: `#@ persist` is read as `tag.has("persist")`.
  A bare word is a key like any other, so on a closed route an unknown bare word is an unknown key.

Where it is enforced: the closed key sets are `MATERIALIZE_KEYS`, `ROLLUP_ROUTE_KEYS`,
`EXTRACT_KEYS` and the `@` route's keys in `annotation_reader.ts`, checked by `readRouteTag`, which
also checks the keys inside a `freshness` group (`FRESHNESS_KEYS`). An unquoted value parses the same
as a quoted one (MOTLY), so quoting is a writing rule every doc follows, not a check.

**Not yet.**

- `queryMetadata` (on `#@ persist` and `#(materialize)`) is camelCase.
- `merge_key=` takes a compound key as one comma-separated string, `merge_key="order_id,region"`
  ([materialization.md](materialization.md#incremental-refresh)), not a list.
- Only the `freshness` group is checked below the top level. Any other dotted key under an accepted
  key is not checked.
- `#(index)` and `#(dbmeta)` have no closed key set: an unknown key there does nothing. `#(index)`
  refuses only `sharing=` and `schedule=`. `#(column)` is read outside the registry, by
  `extract_scan.ts`, and checks only `compare=`'s value (`extract-compare-invalid`).

## 4. Suffix to outcome

A code's suffix tells its outcome:

| Suffix | Outcome | Severity |
|---|---|---|
| `-invalid`, `-unknown-key`, `-unparseable`, `-retired-key` | fails the load; never a warning on a serving package | appears in the load error, not as a warning |
| `-not-built` | refused alone: that item is not built, its queries answer live, the package loads, and a `refusedSources` record carries its reason | `warn`, never `error` |

Where it is enforced: the taxonomy is written down beside the codes in `annotation_reader.ts`
(above `MATERIALIZE_INVALID_CODE`), and every finding `readRouteTag` makes for an unknown or
retired key is `outcome: "malformed"`, which fails the publish and the load. The table in
[materialization.md](materialization.md#fails-the-load-or-refused-alone) lists the codes.

The rule runs one way. A code with one of these suffixes always has its outcome, but a code without
one is not therefore a warning: `persist-not-materializable`, `rollup-not-a-measure`,
`rollup-unknown-grain`, `rollup-not-mergeable`, `materialization-table-collision` and
`materialization-near-miss` fail the load too.

**The extract family is the exception.** An `extract-*` code's outcome is set by what the finding is
about, and for some findings by whether a generation is already bound, not by its suffix
([extracts.md, the outcome rule](extracts.md#findings)):

- A declaration finding fails the load: `extract-invalid`, `extract-unknown-key`,
  `extract-not-query`, `extract-into-invalid`, `extract-compare-invalid` and the rest of the
  declaration table.
- An author's or configuration's finding fails the load whether or not a generation is bound.
- An origin-state finding (`extract-type-unmapped`, `extract-origin-incompatible` and the others in
  that row) fails the load when nothing is bound, and holds when a generation is bound: it keeps
  serving that generation, warned, and its next build fails.
- `extract-origin-unreachable` with nothing bound, and `extract-upstream-refused` always, refuse that
  extract alone (409 `EXTRACT_REFUSED`), and the rest of the package serves.
- `extract-merge-key-invalid` is a build failure: it fails one build and is never a load finding.

There is no `extract-not-built`, because whether a finding refuses alone depends on the bound
generation, so a suffix would mislead. There is no `extract-unparseable` or `extract-retired-key`
either: a parse problem is `extract-invalid`.

**Not yet.**

- `filter-annotation-invalid`, on the deprecated `#(filter)` route, is a serving warning (`warn`, or
  `error` when a malformed `required` or `implicit` note makes its source refuse queries), not a
  load failure (`filter_note_warnings.ts`).
- "Retired" has two outcomes. `partition=`, `sharing=`, `schedule=` and `realization=` are retired
  keys and fail the load. `storage=` is described as retired but loads: it is rewritten into an
  extract with a `storage-rewritten` warning ([extracts.md](extracts.md#rewritten-storage-declarations)).

## 5. Line base and severity

- **An API object counts lines from 0**: `ExtractFinding.location.line`, a compile problem's
  `at.range`, a render log message's `range`, and v1's `Range`, as Malloy and LSP do. The
  `ExtractFinding.location.line` description in `api-doc.yaml` states the rule for every structured
  line field.
- **Anything a tool prints counts lines from 1**: a load line's `<file>:<line>:`,
  `publisher --check`'s `file:line:col` text and its GitHub annotation (`check.ts` adds one to the
  compiler's 0-based position), and the [check format](check-format.md)'s JSON document.
- **A finding's severity is `error` or `warn`**, and nothing else: `PackageWarning.severity` is
  `error | warn`, and `ExtractFinding.severity` is always `error`. Compiler problems and render log
  messages keep the compiler's own levels (`info`, `debug`), which v1's `Severity` also lists.
  Printed text uses the compiler's words, `error:` and `warning:` (and `publisher --check`'s
  `note:` for a materialized item's state), while the JSON and the API spell it `warn`.

## 6. Placement

Two keys name where a stored table goes, and they mean different things:

- **`into=`** names a table that readers address by name. `#(extract) into="credible.orders"`
  builds the copy that `credible.table('orders')` reads, and that the target answers from
  ([extracts.md](extracts.md#readers-are-bound-at-load)).
- **`name=`** names a table that stands in for a source. Queries name the source, never the table,
  and Publisher reads the table in its place. `name=` is optional on `#(materialize)`, `#(rollup)`
  and `#@ persist`; without it Publisher picks a readable name
  ([materialization.md](materialization.md)).

`#(extract)` takes `into=` only: `name=` and `storage=` on it are `extract-unknown-key`
(`EXTRACT_KEYS`). `storage=` on a materialization route is rewritten into an extract, so
`#(extract) into=` is the only spelling to write for a copy in a managed DuckLake database.
