<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Schema drift: keep serving what still works (design)

> **A design, partly built.** The tolerant load ships in #2372 (PR A): the finding, the two query
> reasons, model-file and source-level refusal, the dependency rules, type and gate collation checks,
> `strict`, the column record and the `checks` endpoint. Query-time drift
> ([section 8](#8-drift-caught-at-query-time)) and the periodic re-check are PR B, pending.
> [Section 12](#12-phases) marks each part. Phases and dependencies only, no estimates. It is the
> Publisher half of the hosted service's schema-drift design
> (ms2data/service#8601, `docs/schema-drift-design.md`, its §5), and owns what that design asks of
> Publisher. Findings follow the [shared check format](check-format.md) and the
> [annotation rules](annotation-rules.md).
>
> **Decided (2026-12-08, recorded in the service design):** the rule in [section 1](#1-the-rule).
> **Settled first, because the service builds against it:** the finding
> ([section 2](#2-the-finding)) and the two new query reasons ([section 3](#3-two-new-query-reasons)).
> **Agreed with the service** (ms2data/service#8601, its §7 and §8, 2026-12-08), and recorded
> below:
> - a built table whose definition no longer compiles is refused, copy and all
>   ([section 10](#materialization-extracts-and-the-load-versus-refused-policy));
> - a Malloy type change refuses everywhere; a collation change refuses only where a gate compares
>   the column, fail-closed ([section 10](#collation-and-type-changes)). Collation on Snowflake and
>   BigQuery is an accepted risk until covered (the service's D-B4);
> - a refused `index.malloy` parks the version; a version whose every part is refused for drift stays
>   loaded as degraded, nothing served (the service's D-B3);
> - **422 versus degraded:** 422 `VERSION_LOAD_REFUSED` means the package's own content cannot serve,
>   and its fix is a republish; degraded means the environment under it is missing, and it recovers
>   on the next reload or re-check ([section 3](#3-two-new-query-reasons));
> - `strict` is a host or gateway control: tolerance keys on it, never on the route, and a manifest
>   bind refuses `strict=true` ([section 7](#7-strictness));
> - the drift baseline is the `columnRecord` the accepting publish returns, which the host stores and
>   sends back on every placement; never a file in the package's tree
>   ([section 10](#the-baseline-columnrecord));
> - a whole-version refusal on a load answers a status and code of its own; 404 stays for query
>   routes ([section 3](#3-two-new-query-reasons));
> - Publisher has no periodic timer: the re-check is an endpoint the control plane calls
>   ([section 9](#9-recovery));
> - a lost managed table refuses only its readers, and a version every source of which reads one
>   stays loaded and degraded (D-B3);
> - a drift-refused stored-table declaration stays in the build plan's `refusedSources`, so absence
>   still means gone ([section 10](#materialization-extracts-and-the-load-versus-refused-policy));
> - `degraded` is per version;
> - on an accepted version the control plane treats every finding as drift, whatever its `cause`.
>
> **Open:** the questions in [section 14](#14-open-questions), each with a recommendation.

## 1. The rule

A package depends on databases it does not control. A column can be dropped or renamed, a table
dropped, a type or collation changed, a grant revoked or a managed database deleted at any time,
without anyone publishing anything.

- **Publishing a new version is strict.** Any finding rejects it. The hosted control plane rejects
  such a publish; OSS Publisher's upload path does the same, behind a setting that is strict by
  default ([section 7](#7-strictness)).
- **A version already published degrades.** When its databases change underneath it, only the
  broken parts stop answering, each with a named error. Every other query keeps working. This holds
  for plain Malloy models reading live tables, not just for extracts.
- **Drafts are strict.** A draft checkpoint with any finding fails to load.
- **Degrade by refusing, never by relaxing.** A broken part answers an error. It never answers from
  something weaker: a model compiled against a schema that is gone, a source with its gate removed,
  an extract's origin.

**422 versus degraded.** The two outcomes say who fixes it:

- **422 `VERSION_LOAD_REFUSED`: the package's own content cannot serve.** A `model_text` finding
  under a strict load, or a refused `index.malloy`. Retrying fails the same way; the fix is a
  republish.
- **Degraded (200, `load-nothing-servable` when nothing serves): the environment under it is
  missing.** Drift, a revoked grant, a lost managed table or storage destination. The version stays
  loaded, listed under `/status` `degraded`, and recovers on the next reload or re-check once what
  it reads is back. A lost managed table that every source reads leaves the version loaded and
  degraded, never refused (the service's D-B3).

**Out of scope:** a Publisher release that changes the rules (a retired annotation, a rewritten
key). A published version's text cannot change, so its own text can only stop being accepted
through a release, and that is caught before a host takes the release.

## 2. The finding

Every refusal, and every finding that fails a load, is reported as one finding. A finding is a
problem in the [check format](check-format.md#a-problem) with `scope`, `cause`, `phase`,
`detectedAt` and `id` added, and the `location` an `ExtractFinding` carries, so the shapes stay one.

| Field | Required | What it is |
|---|---|---|
| `id` | yes | stable across loads, restarts and replicas, so a host de-duplicates the same finding reported by many loads ([below](#the-id)) |
| `scope` | yes | what is refused: `package` (the whole version), `model`, `source` or `extract`. `field` is reserved for [field-level refusal](#11-field-level-refusal-later). An open set: read an unknown value as "something in this package is refused" |
| `cause` | yes | `model_text` (the package's own text does not compile or does not check), `origin` (a table or column the text reads is gone or changed) or `connection` (a connection cannot be opened, or refuses to read what the text reads) |
| `code` | yes | kebab-case, from the shared namespace: a `load-*` code below, an `extract-*` code, or any code that already fails a load (the annotation codes, `package-load-failed`, the extract declaration and configuration codes) |
| `severity` | yes | `error` refuses something; `warn` refuses nothing and reports a fact about the version's baseline (`baseline-from-first-load`, `column-record-unused`, a tolerant `column-record-conflict`). Any other notice is a package warning, never a finding |
| `message` | yes | what is wrong, for a person, in model names only (below) |
| `why` | yes | why it is refused and what fixes it |
| `fix` | no | the alternative fixes, first preferred, in the `ExtractFix` shape; absent when there is no edit to offer, with the advice in `why` |
| `location` | no | where, in model names, as `ExtractFinding.location` has it: `file` (package-relative), `line` and `character`, the refused part (`sourceName`, `queryName`, `viewName`, or an extract's target form), and `column` only in its shipped meaning, an output column of an extract's target. Absent for a `package`-scope finding |
| `phase` | yes | `load` or `query`: whether a load found it or a query's check did ([section 8](#8-drift-caught-at-query-time)) |
| `detectedAt` | yes | when this server process found it, an RFC 3339 timestamp. Not persisted: a restart or another replica reports its own time. A host that wants first-seen keeps it, keyed by `id` |
| `detail` | no | operator-only: `table` and `connection` (physical names), the table column it read (`tableColumn`), `compilerCode`, `at` (the compiler error's 0-based `line` and `character`), `dependsOn` and `via` |

**`line` is the declaration's line.** `location.line` and `location.character` are the 0-based
position (LSP's names) of the refused part's declaration (the `source:` or `query:` statement, not
its annotations), as an `ExtractFinding`'s `location.line` is. `location.column` keeps
`ExtractFinding`'s shipped meaning, an output column name, and is never a position. A `model`-scope
finding gives `file` alone. The compiler error's own position goes in `detail.at`. One rule, so two
findings on one source share a `location` and a host groups by it.

### The id

`id` is the first 16 characters of the lowercase hex SHA-256 of the UTF-8 bytes of this JSON array,
serialized with no whitespace and with non-ASCII characters written as themselves, never escaped as
`\uXXXX` (what JavaScript's `JSON.stringify` and Python's
`json.dumps(a, ensure_ascii=False, separators=(",", ":"))` both produce). Every position is always
present, in this order; an absent value is JSON `null` in its position, so the array always has
eleven elements:

```json
["<environment>", "<package>", "<versionId>", "<scope>", "<code>", "<subject>",
 "<location.file>", <location.line>, <location.character>, "<location.column>", "<connection>"]
```

- `subject` is the canonical name of the refused part: the source name, `source.view`, the query
  name, the model's file path, the extract's target (`<connection>.<name>`), or the package name.
- `connection` is the connection's name for a finding about a connection (`load-connection-unavailable`,
  a configuration finding), so two `package`-scope findings on different connections differ;
  `null` otherwise.
- `cause`, `message`, `phase` and `detectedAt` are left out: they can differ between two reports of
  the same finding (`cause` depends on whether the text compiled earlier in this process).

**A worked example.** The source `orders`, declared at line 8, character 0 of `orders.malloy`, in
version `1.4.0` of package `sales` in environment `prod`, refused as `load-compile-failed`: no
output column and no connection, so the last two positions are `null`. The serialized array is

```json
["prod","sales","1.4.0","source","load-compile-failed","orders","orders.malloy",8,0,null,null]
```

and its SHA-256 begins `3f8966d3fcfcbad3…`, so the `id` is `3f8966d3fcfcbad3`.

The `id` values in the examples below are illustrative, not computed.

**Model names only, outside `detail`.** `message`, `why`, `fix` and `location` name files, sources,
queries and fields as the model writes them, never a physical table, a table's column, a connection,
a physical file or a source curation hides. A message names the refused part and what kind of thing
went wrong ("source orders reads a column its table no longer has"), never which column: a gate's
column in a message would tell any viewer what the gate compares. A `load-dependency-refused` message
names only the refused part, never what it depends on. The physical table, column, connection and
file, and the dependency, go in `detail`, which only operator surfaces carry.

**`cause`** is decided this way:

- `connection` when a connection could not be opened or authenticated, its database is gone, or a
  read of a table was refused for permission; also for a configuration finding that fails a load.
- `origin` when text that compiled in this version stops compiling, a schema read finds a table
  gone, a column the text reads changes Malloy type, or a column a gate compares changes Malloy type
  or collation ([section 10](#collation-and-type-changes)). A published
  version's text never changes, so every new finding on a published version is `origin` or
  `connection`.
- `model_text` otherwise: text that has never compiled in this version (a first publish, a draft
  checkpoint, an edited watch-mode file), and every annotation finding.

A load cannot tell whether a published version's text ever compiled here, so `cause` keys on
`strict` ([section 7](#7-strictness)): a strict load (a publish) reports a compile failure as
`model_text`; a tolerant load, every load after the publish included, reports `origin`, or
`connection` for a table its connection may not read or a connection that cannot be opened.

`cause` is informational for a host: on an accepted version, the hosted control plane treats every
finding as drift, whatever its `cause`.

### Mapping to the other shapes

- **To a check-format problem:** `location.file` is `file`; `location.line` plus one is `line`;
  `location.character` plus one is `column` (the check format's 1-based position); the refused part
  is `subject`; `scope`, `cause`, `phase`, `detectedAt`, `id` and an extract's output `location.column`
  go in `detail`. An absent `fix` stays absent.
- **To a v1 `Problem`** (decision A45, R4: one diagnostic shape): `severity`, `message` and `code`
  carry over; `location.file` is `modelPath`; `location.sourceName` is `sourceName`; a named
  query (`queryName`) or a view (`source.view`) is `subject`; `range.start` is `location.line` and
  `location.character`, and `range.end` is the end of the declaring statement (exclusive, as v1's
  `Range` is), so the range spans the refused declaration. A `model`- or `package`-scope finding has
  no `range`. `id`, `scope`, `cause`, `phase`, `detectedAt`, `why`, `fix`, an extract's target and
  output `location.column` are extension members on that `Problem`, not a new type.
- **From an `ExtractFinding`** (pending: not in #2372): its `code`, `severity`, `message`, `why` and `location` carry over.
  Its `fix: []` maps to an absent `fix`. `ExtractFinding` gains `scope` (always `extract`) and
  `cause` as additive fields, so a reader of today's shape is unaffected; an extract finding is
  also copied, as a finding, into its package's `findings` on `/status` (`degraded`, or `loadErrors`
  when the version did not load), so a host reads one list.

### Codes

The `load-` family. Like the extract family, its outcome is set by `scope`, not by a suffix
([annotation rules §4](annotation-rules.md#4-suffix-to-outcome) gains a row).

| Code | Scope | What it says |
|---|---|---|
| `load-compile-failed` | `model` or `source` | the text does not compile; `detail.compilerCode` carries the compiler's code |
| `load-table-missing` | `model` or `source` | a table or view the text reads does not exist |
| `load-table-unreadable` | `model` or `source` | a read of a table was refused for permission (a revoked grant) |
| `load-connection-unavailable` | `model` or `source` | a connection cannot be opened or authenticated, or its database is gone; also a lost managed table or storage destination, which refuses only its readers (the destination in `detail`) |
| `load-import-refused` | `model` or `source` | the file imports a refused file, or a refused definition by name |
| `load-dependency-refused` | `source` | the definition depends on a refused one; `detail.via` is `join`, `extend`, `query` or `gate` |
| `load-gate-compare-changed` | `source` | a column a gate compares changed collation or Malloy type, so it may compare differently |
| `load-type-changed` | `source` | a column the text reads changed Malloy type (a string became a number, say) although the text still compiles |
| `load-refusal-unbounded` | `model` | source-level refusal did not converge within its bound, so the whole file is refused ([section 5](#5-source-level-refusal-the-target)) |
| `load-curation-refused` | `package` | `index.malloy` is refused, so the version is refused on its load and parked ([section 6](#6-refusing-never-widens-access)) |
| `load-nothing-servable` | `package` | every part is refused for drift; the version stays loaded as degraded (200), nothing served, and the next reload or re-check brings it back |

The baseline family ([section 10](#the-baseline-columnrecord)). Each is a `warn` finding unless
the table says otherwise, and refuses nothing:

| Code | Scope | What it says |
|---|---|---|
| `baseline-from-first-load` | `package` | a table the version reads has no accepted record, so its baseline is a load's read; one per table, the table in `detail`, on every load until a placement carries a record holding it |
| `column-record-conflict` | `package` | a placement's `columnRecord` disagrees with the accepted one on a column, one per column; the accepted record is kept. Under `strict` an `error` that refuses the placement (424 `COLUMN_RECORD_REFUSED`) |
| `column-record-unused` | `package` | a placement's record holds a well-formed key for a table the version does not read; it is ignored |

`column-record-ignored` is a package warning, not a finding: the package's tree carries a
`publisher.columns.json`, which is never read.

### Where it appears

- **The load response** (operator): `findings` on the package resource every load returns, the
  publish (`POST …/packages`), the reload (`GET …/packages/{pkg}?reload=true`, `reload_package`), and
  a manifest bind that recompiles. Each finding with its `detail`.
- **`/status`** (operator), with `detail`. **Every entry is per version**, keyed by `package` and
  `versionId`, since a server can hold several versions of one package:
  - **`degraded`, a new array** beside `loadErrors`: one entry per version that loaded with
    findings, `{ environment, package, versionId, message, codes, findings }`, a version with
    nothing served (`load-nothing-servable`) and one whose only findings are `warn` ones
    (`baseline-from-first-load`) included. A version refused on its load (422) is listed here too,
    by its version, until it loads again or is deleted. Present only when some version is listed.
  - **`loadErrors`:** an entry without `stale` is a package that did not load. A refused version is
    named here only when no version of its package serves; its entry gains `versionId` and
    `findings`, both additive. There is at most one stale entry per version.
  - **The package reads as absent only when no version of it serves.** One refused version beside a
    serving one leaves the package listed, and the refused one under `degraded` alone; requests for
    the refused version answer 404. A reader that takes a `loadErrors` entry as "package absent"
    stays right.
  - A version can appear in both: a `stale` entry (a transient bind, say) in `loadErrors`, and its
    refused parts in `degraded`.
  - **Why a separate array:** an entry in `loadErrors` without `stale` means "did not load", and
    today's readers act on that. Putting a serving version there would make every such reader drop
    it. A new array is invisible to today's readers, which then see a degraded version as serving,
    its true state, and miss only the new detail.
- **MCP `get_status`** (operator): the same `degraded` and `loadErrors`.
- **The 409 body** (caller): the finding without `detail`. MCP `get_context` marks are pending:
  #2372 does not carry findings there yet.
- **The build plan** (operator): a refused stored-table declaration stays in `refusedSources`
  ([section 10](#materialization-extracts-and-the-load-versus-refused-policy)).

### Examples

A dropped column in a published version, refusing one source. The location is the `source:`
statement; the compiler's position is in `detail.at`, and the physical table and column only in `detail`:

```json
{
  "id": "f3c1a9e04b7d2a65",
  "scope": "source",
  "cause": "origin",
  "code": "load-compile-failed",
  "severity": "error",
  "message": "source orders reads a column its table no longer has",
  "why": "What it reads changed after this version was published (a column dropped or renamed, a type changed). Restore it, or publish a version that does not read it. The next reload re-checks it, and it answers again once it compiles.",
  "location": { "file": "orders.malloy", "line": 8, "character": 0, "sourceName": "orders" },
  "phase": "load",
  "detectedAt": "2026-12-08T14:02:11Z",
  "detail": {
    "compilerCode": "field-not-found",
    "at": { "line": 11, "character": 18 },
    "connection": "warehouse",
    "table": "analytics.public.orders",
    "tableColumn": "discount"
  }
}
```

A source refused because its gate reads a refused source. The message names only the refused part, never what it depends on or which column:

```json
{
  "id": "0b98e2d4c1f7a336",
  "scope": "source",
  "cause": "origin",
  "code": "load-dependency-refused",
  "severity": "error",
  "message": "source regional_orders is refused: its gate reads a definition that is refused",
  "why": "A gated source is never served without its gate. It answers again once what its gate reads does.",
  "location": { "file": "regional.malloy", "line": 4, "character": 0, "sourceName": "regional_orders" },
  "phase": "load",
  "detectedAt": "2026-12-08T14:02:11Z",
  "detail": { "dependsOn": "sales_regions", "via": "gate", "at": { "line": 2, "character": 22 } }
}
```

The `/status` `degraded` entry that carries them:

```json
{
  "environment": "prod",
  "package": "sales",
  "versionId": "1.4.0",
  "message": "2 parts of sales 1.4.0 are refused: source orders (orders.malloy), source regional_orders (regional.malloy)",
  "codes": ["load-compile-failed", "load-dependency-refused"],
  "findings": ["…the two findings above…"]
}
```

## 3. Two new query reasons

Beside the existing `EXTRACT_REFUSED`, two reasons answer a query that reaches a refused part of a
package that loaded. Both are 409, as `EXTRACT_REFUSED` is: the version's state refuses the query,
and the same query succeeds once the state changes. Neither is a 5xx, so a router does not rerun the
query on another replica, where it would be refused the same way.

| Reason | Status | When | Message |
|---|---|---|---|
| `MODEL_UNAVAILABLE` | 409 | the query's model file is refused (`scope: model`) | `MODEL_UNAVAILABLE: <file> in <env>/<pkg> cannot answer: it was refused when the package loaded (<code>, <cause>): <message>` |
| `SOURCE_UNAVAILABLE` | 409 | the query enters, joins or reads a refused source or named query (`scope: source`) | `SOURCE_UNAVAILABLE: source <name> in <file> cannot answer: it was refused when the package loaded (<code>, <cause>): <message>` |

- **v0:** the error body carries `reason` and `finding`, the caller's finding (no `detail`), as it
  carries `extract` for an extract refusal.
- **v1:** `Error.details` for `MODEL_UNAVAILABLE` and `SOURCE_UNAVAILABLE` is the caller's finding
  as a `Problem` with extension members (section 2's mapping), following the one-`Problem` rule
  (decision A45, R4), added to the per-reason list beside `ExtractUnavailableDetails`.
- A query that reaches several refused parts names the first it meets.
- **A version refused on its load** answers the load request (a publish or placement, a reload, a
  `checks` call) with **422 `VERSION_LOAD_REFUSED`**, its findings in the body with their `detail`
  (v1: each a `Problem`), never 404 and never read as "declined". It means the package's own content
  cannot serve: a `model_text` finding under `strict`, or a refused `index.malloy`
  (`load-curation-refused`). The fix is a republish. Its query routes answer 404, as for any version
  that did not load, the body carrying only its `package`-scope finding, without `detail`. `/status`
  lists it under `degraded`, and under `loadErrors` only when no version of its package serves.
- **A version whose every part is refused for drift** (`load-nothing-servable`) loads: the load
  answers 200 with its findings, each of its query routes answers `MODEL_UNAVAILABLE` or
  `SOURCE_UNAVAILABLE`, and the next reload or re-check brings it back once what it reads is back.
  A lost managed table or destination that every source reads is drift here, never a 422.

**Gates answer first.** Curation and `#(authorize)` are checked before the refusal, as for an
extract: a source `index.malloy` hides still answers its 404, and a caller `#(authorize)` denies still
answers 403. When the gate itself cannot be evaluated because it reads a refused definition, the
source is refused ([section 6](#6-refusing-never-widens-access)) and answers `SOURCE_UNAVAILABLE`.

## 4. One tolerant load

Publisher keeps one load path. It never fails a whole package for drift: it refuses the smallest
part it can and reports a finding for each.

1. Read every table the package reads. A read refused as transient keeps today's handling
   (`TransientTableReadError`, the retry window and `transient: true`). A read that finds the table
   gone, or refused for permission, or a connection that cannot be opened, is recorded against that
   table or connection, and every definition that reads it fails to compile.
2. Compile each file in import order. A file that compiles serves. An import compiles in the
   importing package's load. Imports resolve within a package, as the service design's open
   question 1 says: no package imports another's model, and this design adds nothing for an import
   that reaches outside its package.
3. A file that does not compile goes to source-level refusal ([section 5](#5-source-level-refusal-the-target)),
   which refuses the failing definitions and their dependents and serves the rest of the file, or,
   when that fails, refuses the file.
4. Run the package checks (annotations, gates, curation, classification, materialization) over the
   result, with the refused definitions removed. The dependency rules of
   [section 6](#6-refusing-never-widens-access) refuse what a refused definition gated.
5. Report every finding, and serve.

**The floor is model-file refusal.** A file that does not compile is refused whole with its
errors, and so is every file that imports it, since its import does not compile. The package loads
with the rest. A query entering a refused file answers `MODEL_UNAVAILABLE`, once the file-level
query boundary admits it. This alone ends the whole-package failure.

What still refuses the whole version on its load (422 `VERSION_LOAD_REFUSED`): a `model_text`
finding under `strict`, and a refused `index.malloy`. Each is a problem in the version's own text or
curation, so the host parks it. An annotation finding the annotation rules say fails the load, an
author's or configuration's extract finding and a `publisher.json` that cannot be read keep the
answers they give today. Drift never refuses a whole version: when it refuses every part, the
version loads as degraded, nothing served (`load-nothing-servable`).

## 5. Source-level refusal (the target)

When a file does not compile, Publisher edits the file's Malloy text, never the compiler's
internals, and recompiles:

1. Map each compile error to the top-level statement that holds its position (a `source:`, a
   `query:`, a `run:`), using the statement ranges Publisher's Malloy parse already gives its
   annotation checks. An error outside every statement (an `import` path, a `##!` flag, a parse
   error) refuses the file.
2. Replace each such statement, with the annotations above it, by blank lines of the same count, so
   every later position stays true.
3. In a file that imports a refused name selectively (`import { orders, users } from "orders.malloy"`),
   drop that name from the list, or the whole import when it was the only name. An export list
   loses the refused name the same way, but is never emptied or removed. An importing file compiles
   against the edited text of the file it imports, served through the same URL reader.
4. Recompile. An error in a statement that names a definition removed earlier is a dependent, and
   is refused as `load-dependency-refused`; any other error is refused with its own code.
5. Repeat until the file compiles, or until the bound.

**The edits only ever remove.** A whole top-level statement, its annotations, or a name in a
selective import or an export list. Never a field, a `where:`, an access modifier, an include list, a model-level `##`
annotation, or an annotation of a statement that stays. So an edit can take an answer away but never
change one, and never widen what a source exposes.

**The loop is bounded.** Each round removes at least one statement, so it ends. It also stops at a
hard bound of 16 rounds per file, or when the rounds together take longer than 30 seconds per
file, whichever comes first. A file that has not converged by then is refused whole as
`load-refusal-unbounded`, carrying the first round's errors, and its importers are refused as for
model-file refusal. A refused file is never served half-edited.

The refused sources answer `SOURCE_UNAVAILABLE`. A view of a refused source is refused with it. A
named query, a persisted view and a rollup over a refused source are refused as dependents.

## 6. Refusing never widens access

A refusal removes definitions. If a gate read a removed definition, removing it must refuse the
gated source, never serve it ungated. The rules:

| A refused definition is read by | The result |
|---|---|
| a join, an `extend` base, a `->` query base, an import | the reader is refused (`via` `join`, `extend`, `query`; `load-import-refused`) |
| an `#(authorize)` expression | the gated source is refused (`via: gate`), and so is every entry point that inherits the gate through its extend or derive chain |
| an `#(access_filter)` or row-level gate | the same: the gated source is refused, never served with the filter dropped |
| a `#(secure)` given's `where:` | the same |
| a `#(carries)` declaration | the declaring source is refused; a carries check that cannot be evaluated never passes |
| an export in `index.malloy` | that export is refused, and answers 409 as a refused source to a caller curation lets see it; a refused name curation does not export answers 404, as any name that is not there |

**A refused `index.malloy`.** `index.malloy` is refused when an error in it lands outside a
statement source-level refusal can remove (an import path, a parse error), or when its loop does not
converge. Curation decides what is visible and queryable, so without it there is no safe answer:
serving the package's files uncurated would expose what curation hides. The version is refused on
its load (`load-curation-refused`, `scope: package`, 422 `VERSION_LOAD_REFUSED`), and the service
parks it, as for any problem in a version's own curation, never reading it as drift.

Gates follow the entry point's extend and derive chain, never a join, as today. Every gate check
runs again over the result of the edits, and a gate that no longer resolves refuses its source; the
existing fail-closed checks (`row-level-gate-unexpressible` and the rest) still apply underneath. A
field-level gate dependency waits for field-level refusal; until then the whole source is the unit,
so a gate inside a source goes with it. A collation change on a column a gate compares refuses the
gated source too ([section 10](#collation-and-type-changes)).

## 7. Strictness

- **A load option, `strict`, and tolerance keys on it, never on the route.** `strict=true`, or an
  absent `strict` on a publish, gives publish semantics: a finding's cause is `model_text`, any
  finding refuses the load (422 `VERSION_LOAD_REFUSED`, every finding in the body) and serves nothing
  new, and a lost or unconfigured storage destination fails it (400
  `extract-destination-unconfigured`). `strict=false` gives reload semantics on every route, a
  publish or placement (`POST …/packages`) and its dry run included: drift is `origin` or
  `connection`, a version with nothing servable loads degraded (200, `load-nothing-servable`), and a
  lost destination refuses only its readers. A reload takes `?reload=true&strict=…`.
- **A manifest bind is never strict.** It refuses only what drifted, accepts `strict=false`, and
  answers `strict=true` with 400.
- **The default when a request leaves it out:** the operator's `strictPublish` setting
  (`PUBLISHER_STRICT_PUBLISH`, `--strict-publish` / `--no-strict-publish`, default on) decides a
  publish, which covers `POST …/packages` and a configured package's first load on a fresh server
  root; every other load, bind and reload, a restart included, is tolerant.
- **`strict` is a host or gateway control.** An author who could send `strict=false` on a publish
  would publish a version with refused parts past the host's publish gate. The gateway strips or
  forces `strict` on every request an author sends; the hosted control plane sends `strict=true` on a
  publish, a dry run and a draft checkpoint, and `strict=false` on a placement, a bind and a reload.
- **A switch for the new behaviour, `refuseOnDrift`** (`PUBLISHER_REFUSE_ON_DRIFT`, default on). Off
  keeps today's: a published version's load that does not compile fails, and a manifest bind keeps a
  file that stopped compiling serving its last compiled model (`stale`).

## 8. Drift caught at query time

**Pending: PR B.** #2372 leaves the seams (`LoadFinding.phase: "query"`, the version re-check, and
the permission confirmation a load already runs); nothing in this section is built yet.

A model compiled against yesterday's schema can meet today's at query time: the warehouse rejects
the SQL. This is the risky part, because a wrong guess refuses a working source. The design makes a
wrong guess cost one schema read, never a refusal.

1. **Classify narrowly.** Per dialect, only "this column or table does not exist" errors are a
   signal, plus permission denied on a table (a revoked grant is in scope, and Publisher's
   connections use server-held credentials, so a permission error is not one caller's).
   - Never a signal: a timeout, a cancelled query, out of memory or sessions, a connect refused or
     reset, anything `isTransientDatabaseError` already classes as transient, and every error the
     dialect cannot attribute to a named object.
   - The starting set: Postgres SQLSTATE `42703`, `42P01` and `42501` on a table; DuckDB, MotherDuck
     and DuckLake binder "column not found" and catalog "table does not exist"; BigQuery
     `Unrecognized name`, `Not found: Table` and `Access Denied: Table`; Snowflake `000904` and
     `002003` (which also covers not authorized); MySQL `1054`, `1146` and `1142`; SQL Server `207`,
     `208` and `229`; Trino `COLUMN_NOT_FOUND` and `TABLE_NOT_FOUND`; Databricks
     `UNRESOLVED_COLUMN` and `TABLE_OR_VIEW_NOT_FOUND`.
2. **Suspect, then check.** A signal marks the source the query entered as suspect. Publisher
   re-reads the schemas of the tables that source reads, and of its joins, and compares them with
   what it compiled against.
   - Nothing changed: it is not drift (the caller's own text named a column that never existed, or
     the SQL is wrong for another reason). The query answers the warehouse error as today, and
     nothing is refused.
   - Something changed: Publisher recompiles the affected files tolerantly (sections 4 and 5),
     refuses what breaks with `phase: query`, and reports it on `/status`. The query answers
     `SOURCE_UNAVAILABLE` if its source is now refused, and runs once more if it is not.
3. **Confirm a permission error.** A schema read can need less permission than reading rows: in
   Postgres, BigQuery and Snowflake a role can see a table's columns without being allowed to read
   them. So a permission signal is confirmed in two steps, and a refusal needs either to be denied:
   - the schema re-read is itself denied: confirmed;
   - otherwise, a zero-row read of the table (`LIMIT 0`, or a dry run where the dialect has one,
     which checks the same permission a read does) is denied: confirmed.
   Confirmed, the parts reading that table are refused as `load-table-unreadable`, `cause:
   connection`. Not confirmed (both succeed, so the denial was something else, a row policy or a
   column grant the probe does not touch), nothing is refused: the query answers the warehouse
   error as today, and a `table-read-denied` package warning reports it, so a revoked row grant
   that only queries can see is still reported. The warning is caller-readable (`Package.warnings`),
   so it names the source (`subject`) and model, never the physical table; the table goes to the
   operator log line with the same code. At most one per source, raised again no sooner than the
   section's backoff window, and cleared by the next successful read of that table, by a query or a
   re-check.
4. **Rate-limit.** One check in flight per package version and source; later suspects wait on it.
   After a check that found nothing, the same source is not checked again for 60 seconds, doubling
   to 15 minutes while the error persists.
5. **Tests:** one classifier test per dialect, against error text captured from that database, for
   both the drift errors and the transient ones that must not match; integration tests on DuckDB and
   Postgres that drop a column, and revoke a grant, under a running server.

## 9. Recovery

**Every reload, and every `checks` call, re-checks a version with refused parts.** It compiles the
version again from its own files, reading its tables afresh, and swaps in the new copy, so a part
whose cause is gone serves again. A reload of a version with no refused parts answers it unchanged.
A restart re-checks everything, as a load. A version degraded by a lost managed table or destination
recovers the same way once the table or destination is back. Re-checking on a materialization run
or an extract refresh is pending. Healthy parts are refused only when a compile
fails, so a re-check never takes away a working part on a guess.

**The re-check is a resource, and Publisher runs no timer.** The control plane coordinates every
periodic re-check, with its own per-connection and per-organization caps (the service's D-S7), by
creating a check: `POST …/packages/{pkg}/versions/{v}/checks`, a noun collection, as the API rules
want, never a verb segment. The body names the mode, `{ "mode": "refused" }` or
`{ "mode": "gates" }`:

- `refused`: re-read the tables behind the version's refused parts and recompile them; a part
  whose cause is gone serves again. This is how a query-time refusal (a revoked grant, then
  restored) clears without a reload.
- `gates`: a metadata-only read of the collation of every column the version's gates compare,
  against the version's baseline (section 10); when one changed, the version is re-checked and the
  gated source refused. This is the service's gate-column re-check (D-B4).

It answers `{ versionId, mode, rechecked, findings }`: whether a re-check ran, and the findings of
the copy that now serves. A version the re-check refuses whole answers 422 `VERSION_LOAD_REFUSED`.
A part comes back only when a re-check or a load compiles it, so it cannot flap between refused and
serving on query traffic.

**Built in #2372:** the endpoint and both modes. **Pending (PR B):** the on-use re-check a
query-time signal triggers ([section 8](#8-drift-caught-at-query-time)) and the periodic re-check
the control plane drives through this endpoint.

**This changes the versions contract.** A version's text and files still never change, but a
reload re-checks its refused parts against the databases, so what it serves can change.
[package-versions.md](package-versions.md#refused-parts) says so.

## 10. How this changes today's behaviour

### It replaces `stale` for drift

Today a file whose text did not change but stopped compiling when the package bound new tables keeps
serving the model it last compiled (`model-recompile-failed`, `KeptModel`, `stale: true` in
`loadErrors`), and a failed reload keeps the previous model. **For drift, this design refuses the
broken parts instead.** The kept model compiled against a schema that is gone: it can answer from a
column that now holds something else, or fail at the warehouse, and nothing tells a reader its
answers are suspect. A published version's load and manifest bind refuse the file's broken parts
with `cause: origin` findings, and never report `model-recompile-failed` or `stale` for drift.
Watch-mode and unversioned packages keep both.

**For a model-text error, `stale` stays.** A watch-mode save that does not compile keeps the
previous text, `stale: true`, as today: that model was compiled against the schema that is still
there, so its answers are right, only out of date, and the author is iterating. A published version
has no model-text errors after its publish, and a draft checkpoint is strict, so neither is stale.
**Transient `stale`** (a rebind, a manifest bind or an upstream read the database refused) is
unchanged: that is the database failing to answer, not the schema changing.

### Materialization, extracts and the load-versus-refused policy

- **A built table serves its last good copy only while its definition compiles.** When the
  definition of a stored source or an extract no longer compiles on a load (a column it reads is
  gone, or its connection can no longer describe its tables), it is refused, copy and all: every
  query on it is compiled against that definition, so its gates cannot be evaluated, and serving
  the copy would serve its rows without them. A rollup and a persisted view over it are refused with
  it. A refresh that fails while the definition still compiles (the origin down, a permission
  refused on the build) is a refresh failure, not a finding: the copy keeps serving within its
  freshness settings.
- **Extracts otherwise keep their rule.** The origin-state rows of the
  [extracts outcome table](extracts.md#findings) still refuse one extract alone, or hold a bound
  generation, except that an extract whose definition no longer compiles is refused with its copy,
  as above, rather than held. An unreachable origin still holds. A refused extract's readers keep
  answering `EXTRACT_REFUSED`, never live; this design reports them as `scope: extract` findings.
- **A lost managed table refuses only its readers.** A table built in a managed database that is
  gone (the table, the whole database, or its storage destination) refuses the extracts and stored
  sources that read it (`load-connection-unavailable`, `cause: connection`, the destination in
  `detail`), instead of failing the load as `extract-destination-unconfigured`; the rest of the
  version serves. When every source reads it, the version stays loaded and degraded,
  `load-nothing-servable` (D-B3). It recovers on the next reload or re-check once the table or
  destination is back. A strict load (a publish, or `strict=true`) still fails with 400
  `extract-destination-unconfigured`.
- **A drift-refused declaration stays in the plan.** A stored-table declaration (`#(materialize)`,
  `#@ persist` on a source, view or query, and a rollup) whose source or file a load refused stays
  in the build plan's `refusedSources`, its `reason` the refusing finding's code
  (`load-table-missing`, `load-type-changed`, …). A host reads a declaration absent from a complete
  plan as removed and retires its table; a refused one is not removed, so absence still means gone.
  Nothing builds it.
- **`-not-built` is unchanged.** A valid declaration the plan cannot build still answers live with a
  `refusedSources` record. A finding here is different: it answers an error, never live.
- **Annotation findings still fail the load.** They are about the text, not the database.

### The baseline (`columnRecord`)

**The baseline is recorded by the accepting publish, stored by the host and sent back on every
placement.** It is the `columnRecord`: the Malloy type of each column the version reads, keyed
`<connection>:<table>` then column (`types`), and on Postgres the collation of each column its gates
compare (`collations`).

- **Never read from the package's tree.** The author writes the tree, so a baseline there could hide
  the change it is meant to catch. A tree that carries a `publisher.columns.json` loads with the
  package warning `column-record-ignored`.
- **A publish records what it read** and returns it as `columnRecord` on its response. The host
  stores it and sends it back, unchanged, on every placement of that version on another server: the
  v0 `POST …/packages` body's `columnRecord`, the v1 `Version.columnRecord`. Only the host may send
  it; the gateway strips it from any request an author or any other caller sends
  ([security posture](security-posture.md)).
- **Immutable once accepted.** The server stores it on the version's row (`versions.column_record`)
  by compare-and-set: two loads racing to store one write once, the losing load writes nothing, and
  every later load reads the winner's. Only a new publish changes what a version is judged against.
- **A supplied record that disagrees with the stored one** gets a `column-record-conflict` finding per
  differing column, and the stored record is kept: `warn` on a tolerant load, and under `strict` an
  `error` that refuses the placement (424 `COLUMN_RECORD_REFUSED`, the findings in the body).
- **A record that disagrees with what the load reads is drift**, in every mode: a tolerant load
  refuses the parts that read what changed, and a strict one is refused.
- **Keys.** A malformed key (not `<connection>:<table>`) answers 400. A well-formed key for a table the
  version does not read is ignored with a `warn` finding `column-record-unused`, so a record this
  server produced never answers 400. A key is only ever looked up, never turned into SQL, and every
  collation read names only the tables the compiled model reads.
- **`baseline-from-first-load`.** A version loaded with no stored record, or with tables its record
  does not hold, takes the first load's read as the baseline for those tables, and every load
  reports a `warn` finding `baseline-from-first-load` per table (the table in `detail`), on the load
  response, under `/status` `degraded` and in the log, until a placement carries a verified record
  holding it. Drift before that first load is not detected, so hosts alert on it. A version published
  before records were kept is treated the same on its next load.

### Collation and type changes

- **A type change that stops the text compiling** is refused as any compile failure.
- **A change of Malloy type refuses everywhere:** every source that reads the column is refused
  (`load-type-changed`), gated or not, even when the text still compiles. The published model's
  filters, measures and answers are typed by the old type.
- **A database type change within one Malloy type** (an `INT` widened to `BIGINT`, a `VARCHAR(50)` to
  `VARCHAR(200)`) is not a change, on a gated column or an ungated one: the model reads the same
  values the same way.
- **A collation change refuses only where a gate compares the column** (an `#(access_filter)`, a
  `#(secure)` given's `where:`, an `#(authorize)` expression): the gated source is refused as
  `load-gate-compare-changed`, `cause: origin`, because a comparison that turns case-insensitive can
  widen what an allow-list term matches. **Fail-closed:** when the columns a gate compares cannot be
  resolved with certainty, every column the gated source reads counts as compared. Elsewhere a
  collation change is not a finding: a live query compares as the database now compares.
- **Detected on load and by the `gates` re-check** (section 9), not only on a reload.
- **Dialects.** The collation check is built for Postgres. Snowflake and BigQuery collation detection
  is out of scope: a collation change there goes undetected, an accepted risk with an owner (the
  service's D-B4).

## 11. Field-level refusal (later)

Refusing only the fields that read a missing column needs an opt-in partial-schema compile in the
Malloy compiler, [malloydata/malloy#3320](https://github.com/malloydata/malloy/issues/3320). It is
optional and nothing here waits on it. When it ships, Publisher loads a published version in that
mode, reports each broken field as `scope: field`, answers `SOURCE_UNAVAILABLE` naming the field,
and refuses a source whose gate reads a broken field (section 6).

## 12. Phases

| Phase | Delivers | Status | Depends on |
|---|---|---|---|
| 0 | this doc; the finding and the two reasons agreed | done | |
| 2.1 | findings on the load response, `/status` (per version, with `degraded`) and `get_status`; model-file refusal; `MODEL_UNAVAILABLE` (v0 `finding`, v1 `Problem` details); 422 `VERSION_LOAD_REFUSED`; `strict` keyed per load, and `strictPublish`; the `refuseOnDrift` switch; the `columnRecord` baseline and its findings; a lost managed table or destination refusing only its readers; drift-refused declarations in `refusedSources`; recovery on reload, and the `checks` endpoint | built, PR A (#2372) | 0 |
| 2.2 | source-level refusal by text edits, with the bound; the dependency rules of section 6, a refused `index.malloy` included; type and gate collation checks (Postgres), and the `gates` re-check mode; `SOURCE_UNAVAILABLE` | built, PR A (#2372) | 2.1 |
| 2.3 | query-time drift: the per-dialect classifier, the check, permission confirmation and the rate limit; the on-use and periodic re-check | pending, PR B | 2.2 |
| later | `get_context` marks; `scope` and `cause` on `ExtractFinding`; re-check on a materialization run or extract refresh | pending | 2.1 |
| later | field-level refusal | pending | malloydata/malloy#3320 |

**Accepted risks.** Collation changes on Snowflake and BigQuery go undetected (the service's D-B4). A
version loaded without a verified record detects no drift that happened before its first load
(`baseline-from-first-load`, which hosts alert on).

The numbering follows the service design: its phase 1 (the publish gate on today's extract findings)
needs nothing from Publisher, its phase 3 (the degraded version) reads 2.1, and its phase 4 (recovery)
builds on section 9.

**Tests.** A fixture for each row of the service design's §2 table, each expecting the smallest
refusal and every other query answering:

- a column dropped, and a column renamed: the source that reads it is refused, a source joining it
  is refused, and an unrelated source in the same file answers;
- a table dropped: the sources on it and what joins them are refused;
- a Malloy type changed: every source reading it refused, compiling or not; `INT` to `BIGINT`: no
  finding; a collation changed: no finding on an ungated column, the gated source refused when a gate
  compares it or its compared columns cannot be resolved;
- a grant revoked (Postgres `REVOKE SELECT`): the parts reading that table are refused as
  `load-table-unreadable`, at load and, confirmed by the zero-row read, at query time; credentials
  made invalid: the parts on that connection are refused as `load-connection-unavailable`; a connect
  refused: today's transient handling, no refusal;
- a managed table or destination lost: only its readers are refused, the rest serves; when every
  source reads it, the version loads degraded, and a strict load fails with 400
  `extract-destination-unconfigured`; a built table whose definition stops compiling is refused with
  its copy;
- every part refused for drift: the version loads as degraded, nothing served.

And for the design's own rules: a gated source whose gate reads a refused definition is refused (and
never answers a query a caller's gate would deny); a refused `index.malloy` answers the load 422
`VERSION_LOAD_REFUSED` and leaves the package absent only when no other version serves; a dependency chain longer than the bound refuses the file as `load-refusal-unbounded`; a
query-time drop answers `SOURCE_UNAVAILABLE` on the first query and every later one without reaching
the warehouse; a timeout, an unconfirmed permission error and a caller's misspelled column refuse
nothing; a restored grant serves again through the `refused` re-check, and a restored column after a
reload; two workers loading one version compare against the same baseline; a tree's
`publisher.columns.json` is never read; a placement record that disagrees with the stored one is
reported, and refused under `strict`; `strict=false` on `POST` loads as a reload does; no 409 body
names a physical table or a hidden source; the same finding from two loads keeps one `id` (the worked
example above is a contract test); a strict publish rejects each of the above.

## 13. Release

Phase 2 adds codes and reasons, a store migration (`versions.column_record`), changes what a load
does with a file that does not compile, and ends `model-recompile-failed` and drift `stale` for
published versions. That is a minor release. A host that wants
today's behaviour turns `refuseOnDrift` off.

## 14. Open questions

The built-table, type, collation and `index.malloy` questions earlier drafts left open are decided
with the service and recorded above. What remains:

1. **Permission errors as a query-time signal.** **Recommend counting them**, with the two-step
   confirmation of section 8, since a revoked grant is in scope and connections use server-held
   credentials. Revisit if a host adds per-request credentials, where one caller's denial says
   nothing about another's.
2. **Re-running a query after a query-time check found its source still compiles.** **Recommend
   once**, so a query whose source survived a recompile does not fail for drift it did not touch.
The bound (16 rounds or 30 seconds per file) and keeping `stale` for watch-mode model-text errors
are built as recommended.
