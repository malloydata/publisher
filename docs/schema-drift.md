<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Schema drift: keep serving what still works (design)

> **A design proposal. Nothing in it ships yet.** Every field, code, reason, setting and endpoint
> below is a sketch until it is built, unless the text says it exists today. Phases and dependencies
> only, no estimates. It is the Publisher half of the hosted service's schema-drift design
> (ms2data/service#8601, `docs/schema-drift-design.md`, its §5), and owns what that design asks of
> Publisher. Findings follow the [shared check format](check-format.md) and the
> [annotation rules](annotation-rules.md).
>
> **Decided (2026-12-08, recorded in the service design):** the rule in [section 1](#1-the-rule).
> **Settled first, because the service builds against it:** the finding
> ([section 2](#2-the-finding)) and the two new query reasons ([section 3](#3-two-new-query-reasons)).
> **Differences from the service design, to settle with it:** a stored source whose definition no
> longer compiles ([open question 3](#14-open-questions)) and collation changes on a plain model
> ([open question 4](#14-open-questions)).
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

**Out of scope:** a Publisher release that changes the rules (a retired annotation, a rewritten
key). A published version's text cannot change, so its own text can only stop being accepted
through a release, and that is caught before a host takes the release.

## 2. The finding

Every refusal, and every finding that fails a load, is reported as one finding. A finding is a
problem in the [check format](check-format.md#a-problem) with `scope`, `cause`, `phase`,
`detectedAt` and `id` added, and the `location` an `ExtractFinding` carries, so the shapes stay one.

| Field | Required | What it is |
|---|---|---|
| `id` | yes | stable across loads and replicas: a hash of `scope`, `cause`, `code` and `location`, so a host de-duplicates the same finding reported by many loads |
| `scope` | yes | what is refused: `package` (the package did not load), `model`, `source` or `extract`. `field` is reserved for [field-level refusal](#11-field-level-refusal-later). An open set: read an unknown value as "something in this package is refused" |
| `cause` | yes | `model_text` (the package's own text does not compile or does not check), `origin` (a table or column the text reads is gone or changed) or `connection` (a connection cannot be opened, or refuses to read what the text reads) |
| `code` | yes | kebab-case, from the shared namespace: a `load-*` code below, an `extract-*` code, or any code that already fails a load (the annotation codes, `package-load-failed`, the extract declaration and configuration codes) |
| `severity` | yes | always `error`: every finding refuses something. A notice is a package warning, never a finding |
| `message` | yes | what is wrong, for a person, in model names only (below) |
| `why` | yes | why it is refused and what fixes it |
| `fix` | no | the alternative fixes, first preferred, in the `ExtractFix` shape; absent when there is no edit to offer, with the advice in `why` |
| `location` | no | where, in model names: `file` (package-relative), `line` and `column`, and the refused part (`sourceName`, `queryName`, `viewName`, or an extract's target form). Absent for a `package`-scope finding and for a connection that no single file declares |
| `phase` | yes | `load` or `query`: whether a load found it or a query's check did ([section 8](#8-drift-caught-at-query-time)) |
| `detectedAt` | yes | when it was found, an RFC 3339 timestamp; a later load that finds the same `id` keeps the first time |
| `detail` | no | operator-only: `table`, `column` and `connection` (physical names), `compilerCode`, `at` (the compiler error's 0-based `line` and `column`), `dependsOn` and `via` |

**`line` is the declaration's line.** `location.line` and `location.column` are the 0-based position
of the refused part's declaration (the `source:` or `query:` statement, not its annotations), as an
`ExtractFinding`'s `location.line` is. A `model`-scope finding gives `file` alone. The compiler
error's own position goes in `detail.at`. One rule, so two findings on one source share a `location`
and a host groups by it.

**Model names only, outside `detail`.** `message`, `why`, `fix` and `location` name files, sources,
queries, fields and columns as the model writes them, never a physical table, a connection's host or
a source curation hides. A `load-dependency-refused` message names only the refused part, never what
it depends on. Physical names and the dependency go in `detail`, which only operator surfaces carry.

**`cause`** is decided this way:

- `connection` when a connection could not be opened or authenticated, its database is gone, or a
  read of a table was refused for permission; also for a configuration finding that fails a load.
- `origin` when text that compiled in this version stops compiling, a schema read finds a table
  gone, or a gate's column changes collation ([section 10](#collation-and-type-changes)). A published
  version's text never changes, so every new finding on a published version is `origin` or
  `connection`.
- `model_text` otherwise: text that has never compiled in this version (a first publish, a draft
  checkpoint, an edited watch-mode file), and every annotation finding.

### Mapping to the other shapes

- **To a check-format problem:** `location.file` is `file`; `location.line` plus one is `line`;
  `location.column` plus one is `column`; the refused part is `subject`; `scope`, `cause`, `phase`,
  `detectedAt` and `id` go in `detail`. An absent `fix` stays absent.
- **From an `ExtractFinding`:** its `code`, `severity`, `message`, `why` and `location` carry over.
  Its `fix: []` maps to an absent `fix`. `ExtractFinding` gains `scope` (always `extract`) and
  `cause` as additive fields, so a reader of today's shape is unaffected; an extract finding is
  also copied, as a finding, into `loadErrors.findings`, so a host reads one list.

### Codes

The `load-` family. Like the extract family, its outcome is set by `scope`, not by a suffix
([annotation rules §4](annotation-rules.md#4-suffix-to-outcome) gains a row).

| Code | Scope | What it says |
|---|---|---|
| `load-compile-failed` | `model` or `source` | the text does not compile; `detail.compilerCode` carries the compiler's code |
| `load-table-missing` | `model` or `source` | a table or view the text reads does not exist |
| `load-table-unreadable` | `model` or `source` | a read of a table was refused for permission (a revoked grant) |
| `load-connection-unavailable` | `model` or `source` | a connection cannot be opened or authenticated, or its database is gone |
| `load-import-refused` | `model` or `source` | the file imports a refused file, or a refused definition by name |
| `load-dependency-refused` | `source` | the definition depends on a refused one; `detail.via` is `join`, `extend`, `query` or `gate` |
| `load-gate-compare-changed` | `source` | a column a gate compares now compares differently (its collation changed) |
| `load-refusal-unbounded` | `model` | source-level refusal did not converge within its bound, so the whole file is refused ([section 5](#5-source-level-refusal-the-target)) |
| `load-curation-refused` | `package` | `index.malloy` is refused, so the package did not load ([section 6](#6-refusing-never-widens-access)) |
| `load-nothing-servable` | `package` | every model is refused, so the package did not load |

### Where it appears

- **The load response** (operator): `findings` on the package resource every load returns, the
  publish (`POST …/packages`), the reload (`GET …/packages/{pkg}?reload=true`, `reload_package`), and
  a manifest bind that recompiles. Each finding with its `detail`.
- **`/status` `loadErrors`** (operator): each entry gains `versionId` and `findings`, with `detail`.
  - A package that loaded with refused parts has an entry with `degraded: true`, and stays listed and
    serving under `environments`.
  - A package that did not load has an entry with neither flag, and its `findings` (a `package`-scope
    finding, or the annotation and configuration findings that fail a load).
  - **One entry per package and version.** `degraded` and `stale` are independent flags on that one
    entry: a version can be serving a kept model for a transient reason and have refused parts at
    once. The messages are joined, as the stale causes' are today, and `codes` lists each code once.
- **MCP `get_status`** (operator): the same entries.
- **The 409 body and MCP `get_context`** (caller): the finding without `detail`.

### Examples

A dropped column in a published version, refusing one source. The location is the `source:`
statement; the compiler's position is in `detail.at`:

```json
{
  "id": "f3c1a9e04b7d2a65",
  "scope": "source",
  "cause": "origin",
  "code": "load-compile-failed",
  "severity": "error",
  "message": "source orders in orders.malloy reads column discount, which its table no longer has",
  "why": "The column was dropped or renamed after this version was published. Restore it, or publish a version that does not read it; the next reload re-checks.",
  "location": { "file": "orders.malloy", "line": 8, "column": 0, "sourceName": "orders" },
  "phase": "load",
  "detectedAt": "2026-12-08T14:02:11Z",
  "detail": {
    "compilerCode": "field-not-found",
    "at": { "line": 11, "column": 18 },
    "connection": "warehouse",
    "table": "analytics.public.orders",
    "column": "discount"
  }
}
```

A source refused because its gate reads a refused source. The message names only the refused part:

```json
{
  "id": "0b98e2d4c1f7a336",
  "scope": "source",
  "cause": "origin",
  "code": "load-dependency-refused",
  "severity": "error",
  "message": "source regional_orders in regional.malloy is refused: its #(access_filter) reads a definition that is refused",
  "why": "A gated source is never served without its gate. It answers again once what its gate reads does.",
  "location": { "file": "regional.malloy", "line": 4, "column": 0, "sourceName": "regional_orders" },
  "phase": "load",
  "detectedAt": "2026-12-08T14:02:11Z",
  "detail": { "dependsOn": "sales_regions", "via": "gate", "at": { "line": 2, "column": 22 } }
}
```

The `/status` entry that carries them:

```json
{
  "environment": "prod",
  "package": "sales",
  "versionId": "1.4.0",
  "degraded": true,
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
- **v1:** `Error.details` for `MODEL_UNAVAILABLE` and `SOURCE_UNAVAILABLE` is `RefusalFinding`, the
  same caller's finding, added to the per-reason list beside `ExtractUnavailableDetails`.
- A query that reaches several refused parts names the first it meets.
- **A package that did not load is absent,** as any package that fails to load is today: its routes
  answer 404, and `/status` names it with its `package`-scope finding (`load-nothing-servable`,
  `load-curation-refused`). `MODEL_UNAVAILABLE` is only for a refused file in a package that loaded.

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
   importing package's load, from the files it reads, whichever package they belong to.
3. A file that does not compile goes to source-level refusal ([section 5](#5-source-level-refusal-the-target)),
   which refuses the failing definitions and their dependents and serves the rest of the file, or,
   when that fails, refuses the file.
4. Run the package checks (annotations, gates, curation, classification, materialization) over the
   result, with the refused definitions removed. The dependency rules of
   [section 6](#6-refusing-never-widens-access) refuse what a refused definition gated.
5. Report every finding, and serve.

**The floor is model-file refusal.** A file that does not compile is refused whole with its
errors, and so is every file that imports it, since its import does not compile. The package loads
with the rest. A query entering a refused file answers `MODEL_UNAVAILABLE`. This alone ends the
whole-package failure, and is the first step to ship.

What still fails the whole load: an annotation finding the annotation rules say fails the load, an
author's or configuration's extract finding, a `publisher.json` that cannot be read, a refused
`index.malloy`, and a load with nothing servable. The first three are about text or configuration,
which a published version cannot change; the last two leave nothing that may be served.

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
   drop that name from the list, or the whole import when it was the only name. An importing file
   compiles against the edited text of the file it imports, served through the same URL reader.
4. Recompile. An error in a statement that names a definition removed earlier is a dependent, and
   is refused as `load-dependency-refused`; any other error is refused with its own code.
5. Repeat until the file compiles, or until the bound.

**The edits only ever remove.** A whole top-level statement, its annotations, or a name in a
selective import. Never a field, a `where:`, an access modifier, an include list, a model-level `##`
annotation, or an annotation of a statement that stays. So an edit can take an answer away but never
change one, and never widen what a source exposes.

**The loop is bounded.** Each round removes at least one statement, so it ends. It also stops at a
hard bound of 16 rounds per file, or when the rounds together take longer than a fixed time budget
per file, whichever comes first. A file that has not converged by then is refused whole as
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
| an export in `index.malloy` | that export is refused, and answers as a refused source to a caller curation lets see it |

**A refused `index.malloy`.** `index.malloy` is refused when an error in it lands outside a
statement source-level refusal can remove (an import path, a parse error), or when its loop does not
converge. Curation decides what is visible and queryable, so without it there is no safe answer:
serving the package's files uncurated would expose what curation hides. The package does not load
(`load-curation-refused`, `scope: package`) and is absent, as in [section 3](#3-two-new-query-reasons).

Gates follow the entry point's extend and derive chain, never a join, as today. Every gate check
runs again over the result of the edits, and a gate that no longer resolves refuses its source; the
existing fail-closed checks (`row-level-gate-unexpressible` and the rest) still apply underneath. A
field-level gate dependency waits for field-level refusal; until then the whole source is the unit,
so a gate inside a source goes with it. A collation change on a column a gate compares refuses the
gated source too ([section 10](#collation-and-type-changes)).

## 7. Strictness

- **A load option, `strict`.** On any load (publish, reload, bind), `strict: true` turns any finding
  into a failed load, with every finding in the response, and serves nothing new. The hosted control
  plane uses it, or its own gate on `findings`, for a publish, a promotion and a draft checkpoint.
- **A setting for OSS Publisher's upload path, `strictPublish`** (`PUBLISHER_STRICT_PUBLISH`,
  `--strict-publish` / `--no-strict-publish`, default on): a version published through
  `POST …/packages`, or a configured package's first load on a fresh server root, loads strict. A
  version that has loaded once loads tolerantly on every later load: a restart, a rebind, a reload.
- **A switch for the new behaviour, `refuseOnDrift`** (default on). Off keeps today's: a file that
  stops compiling is kept from its last compiled model (`stale`), or fails the load.

The names are derived from the keys by the settings registry; the keys are sketches.

## 8. Drift caught at query time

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
   error as today, and a `table-read-denied` package warning names the table for the operator, so
   a revoked row grant that only queries can see is still reported.
4. **Rate-limit.** One check in flight per package version and source; later suspects wait on it.
   After a check that found nothing, the same source is not checked again for 60 seconds, doubling
   to 15 minutes while the error persists.
5. **Tests:** one classifier test per dialect, against error text captured from that database, for
   both the drift errors and the transient ones that must not match; integration tests on DuckDB and
   Postgres that drop a column, and revoke a grant, under a running server.

## 9. Recovery

**Every reload, bind and refresh re-checks the refused parts.** It re-reads their tables and
recompiles the original text, and a part whose cause is gone serves again. A refresh here is a
materialization run or an extract refresh, which re-checks the refused parts that read the origins
it reads. A restart re-checks everything, as a load. Healthy parts are refused only when a compile
fails, so a re-check never takes away a working part on a guess.

**A refused part is re-checked on use, after a backoff.** Without this, a query-time refusal (a
revoked grant, then restored) would last until someone reloads, an outage of its own. A query that
reaches a refused part still answers 409 at once, and, when the part's backoff has passed, starts
one background re-check of it (single flight, the same schedule as section 8: 60 seconds, doubling
to 15 minutes while the cause stays). Cost follows demand and is bounded per part; a part nobody
queries is re-checked by the next reload, refresh or the service's sweep (its phase 4). A part comes
back only when a re-check compiles it, so it cannot flap between refused and serving on query
traffic.

**This changes the versions contract.** [package-versions.md](package-versions.md) says a reload
returns a published version unchanged. Under this design the version's text and files still never
change, but a reload does re-check its refused parts against the databases, so what it serves can
change. That sentence is rewritten when phase 2.1 ships; until then it describes what ships.

## 10. How this changes today's behaviour

### It replaces `stale` for drift

Today a file whose text did not change but stopped compiling when the package bound new tables keeps
serving the model it last compiled (`model-recompile-failed`, `KeptModel`, `stale: true` in
`loadErrors`), and a failed reload keeps the previous model. **For drift, this design refuses the
broken parts instead.** The kept model compiled against a schema that is gone: it can answer from a
column that now holds something else, or fail at the warehouse, and nothing tells a reader its
answers are suspect. `model-recompile-failed` is retired, and its files' sources are refused with
`cause: origin` findings.

**For a model-text error, `stale` stays.** A watch-mode save that does not compile keeps the
previous text, `stale: true`, as today: that model was compiled against the schema that is still
there, so its answers are right, only out of date, and the author is iterating. A published version
has no model-text errors after its publish, and a draft checkpoint is strict, so neither is stale.
**Transient `stale`** (a rebind, a manifest bind or an upstream read the database refused) is
unchanged: that is the database failing to answer, not the schema changing.

### Materialization, extracts and the load-versus-refused policy

- **Extracts keep their rule.** The origin-state row of the [extracts outcome table](extracts.md#findings)
  already refuses one extract alone and holds a bound generation; this design reports those as
  `scope: extract` findings and changes nothing about when they refuse or hold. A refused extract's
  readers keep answering `EXTRACT_REFUSED`, never live.
- **A deleted managed database, on a published version, refuses the extracts and stored sources in
  it** (`scope: extract` or `source`, `cause: connection`) instead of failing the load as
  `extract-destination-unconfigured`. On a new publish it still rejects.
- **A stored source whose definition no longer compiles is refused**, not answered from its table
  and not answered live. Its gates (`#(authorize)`, `#(access_filter)`, a `#(secure)` given's
  `where:`) are evaluated against its definition, which no longer compiles, so serving its table
  would serve rows nobody can check a caller against. A rollup and a persisted view over it are
  refused with it. A stored source whose definition still compiles but whose refresh fails keeps
  serving its last good table within its freshness settings, as the service design says. This is a
  deliberate difference from the service design's "a built table keeps serving its last good copy",
  which this doc reads as covering extracts and the refresh case only (open question 3).
- **`-not-built` is unchanged.** A valid declaration the plan cannot build still answers live with a
  `refusedSources` record. A finding here is different: it answers an error, never live.
- **Annotation findings still fail the load.** They are about the text, not the database.

### Collation and type changes

- **An ungated column on a plain model:** a collation change is not a finding. A live query compares
  as the database now compares, which is what the model reads.
- **A column a gate compares** (in an `#(access_filter)`, a `#(secure)` given's `where:`, or an
  `#(authorize)` expression): a collation change refuses the gated source as
  `load-gate-compare-changed`, `cause: origin`. A comparison that turns case-insensitive can widen what
  an allow-list term matches, so the gate no longer means what was published. The load reads the
  collation of each column a gate compares, as an extract's describe already reads its columns',
  and the version records them at publish to compare against.
- **A type change** is a finding when it stops the text compiling, or when a query meets it at the
  warehouse and the check in section 8 finds the column's type changed.

The service design refuses a part for any type or collation change; this doc refuses for collation
only where a gate compares the column (open question 4).

## 11. Field-level refusal (later)

Refusing only the fields that read a missing column needs an opt-in partial-schema compile in the
Malloy compiler, [malloydata/malloy#3320](https://github.com/malloydata/malloy/issues/3320). It is
optional and nothing here waits on it. When it ships, Publisher loads a published version in that
mode, reports each broken field as `scope: field`, answers `SOURCE_UNAVAILABLE` naming the field,
and refuses a source whose gate reads a broken field (section 6).

## 12. Phases

| Phase | Delivers | Depends on |
|---|---|---|
| 0 | this doc; the finding and the two reasons agreed | |
| 2.1 | findings on the load response, `/status` (with `versionId`) and `get_status`; `scope` and `cause` on `ExtractFinding`; model-file refusal; `MODEL_UNAVAILABLE` (v0 `finding`, v1 `RefusalFinding`); the `strict` option and `strictPublish`; the `refuseOnDrift` switch; recovery on reload, bind and refresh | 0 |
| 2.2 | source-level refusal by text edits, with the bound; the dependency rules of section 6, a refused `index.malloy` included; gate collation checks; `SOURCE_UNAVAILABLE`; `get_context` marks | 2.1 |
| 2.3 | query-time drift: the per-dialect classifier, the check, permission confirmation, the rate limit, and the on-use re-check | 2.2 |
| later | field-level refusal | malloydata/malloy#3320 |

The numbering follows the service design: its phase 1 (the publish gate on today's extract findings)
needs nothing from Publisher, its phase 3 (the degraded version) reads 2.1, and its phase 4 (recovery)
builds on section 9.

**Tests.** A fixture for each row of the service design's §2 table, each expecting the smallest
refusal and every other query answering:

- a column dropped, and a column renamed: the source that reads it is refused, a source joining it
  is refused, and an unrelated source in the same file answers;
- a table dropped: the sources on it and what joins them are refused;
- a type changed: refused when the text stops compiling; a collation changed: no finding on an
  ungated column, the gated source refused when a gate compares it, and the extract outcome table
  for an extract;
- a grant revoked (Postgres `REVOKE SELECT`): the parts reading that table are refused as
  `load-table-unreadable`, at load and, confirmed by the zero-row read, at query time; credentials
  made invalid: the parts on that connection are refused as `load-connection-unavailable`; a connect
  refused: today's transient handling, no refusal;
- a managed database deleted: the extracts and stored sources in it are refused, the rest serves.

And for the design's own rules: a gated source whose gate reads a refused definition is refused (and
never answers a query a caller's gate would deny); a refused `index.malloy` leaves the package
absent; a dependency chain longer than the bound refuses the file as `load-refusal-unbounded`; a
query-time drop answers `SOURCE_UNAVAILABLE` on the first query and every later one without reaching
the warehouse; a timeout, an unconfirmed permission error and a caller's misspelled column refuse
nothing; a restored grant serves again through the on-use re-check, and a restored column after a
reload; no 409 body names a physical table or a hidden source; the same finding from two loads keeps
one `id`; a strict publish rejects each of the above.

## 13. Release

Phase 2 adds codes and reasons, changes what a load does with a file that does not compile, and
retires `model-recompile-failed` and drift `stale`. That is a minor release. A host that wants
today's behaviour turns `refuseOnDrift` off.

## 14. Open questions

1. **A file importing another package's file.** An import compiles in the importing package's
   load, from the files it reads, so a file importing a refused file is refused at load, in its own
   package, whichever package the imported file belongs to. What is open is whether the importing
   package should also follow the imported package's refusals that its own compile does not see (a
   refusal found at query time there, say). **Recommend no:** each package decides from its own
   loads and checks, so one package's state never refuses another's load; the importing package
   meets the same drift through its own compile and its own query-time check.
2. **Permission errors as a query-time signal.** **Recommend counting them**, with the two-step
   confirmation of section 8, since a revoked grant is in scope and connections use server-held
   credentials. Revisit if a host adds per-request credentials, where one caller's denial says
   nothing about another's.
3. **A stored source whose definition no longer compiles (to settle with the service).**
   **Recommend refusing it**, rather than serving its last table, because its gates cannot be
   evaluated against a definition that no longer compiles (section 10). The service design's "a
   built table keeps serving its last good copy" then holds for extracts, and for a stored source
   whose refresh fails while its definition still compiles.
4. **Collation changes (to settle with the service).** **Recommend** no finding for an ungated
   column on a plain model, and refusing the gated source when a gate compares the column
   (section 10). The service design refuses for any collation change.
5. **The bound.** **Recommend 16 rounds per file**, and a time budget of 30 seconds per file. Each
   round removes at least one statement, so the bound matters only for long dependency chains.
6. **Re-running a query after a query-time check found its source still compiles.** **Recommend
   once**, so a query whose source survived a recompile does not fail for drift it did not touch.
7. **Re-checking refused parts between reloads.** **Recommend the on-use re-check after a backoff**
   (section 9) over a periodic timer in Publisher: it costs nothing for a part nobody queries, and
   the service's sweep covers the rest.
8. **Watch-mode model-text errors.** **Recommend keeping `stale`** for them (section 10), rather than
   refusing the edited file, because the author is iterating and the previous model is still right.
