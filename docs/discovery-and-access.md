<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Discovery surface & query boundary

> What this is: how a package controls **which** models and sources are visible and queryable. This
> is a different axis from [givens](givens.md)-based access control: it shapes the _surface_ (what
> exists and what is a valid query target) regardless of who is asking. To gate **who** may query a
> source by caller identity, see [authorize.md](authorize.md); to scope **which rows** they see, see
> [row-level-access.md](row-level-access.md).

> **Operating model.** Publisher is a microservice. It runs locally with your own permissions, or
> inside your cloud behind the gateway or application that authenticates your users; it does not
> authenticate anyone itself. The controls on this page are evaluated against what each request
> carries, so they enforce your policy only when that gateway authenticates the user, sets the
> givens from the verified identity, and is the only way to reach Publisher. See
> [the operating model](security-posture.md#operating-model-a-microservice-behind-your-gateway).

**A package's published surface is its `index.malloy`.** Put a file with that name at the package
root, `import` your models, and `export { … }` the sources you publish. What it exports is what
Publisher lists **and** what callers may query. Nothing goes in `publisher.json`.

```
sales/
  publisher.json     { "name": "sales" }
  index.malloy       import "orders.malloy"
                     export { orders }
  orders.malloy      declares `orders` and `orders_staging`
```

`orders_staging` is now a building block: it still compiles, and other models can import, join and
extend it by importing `orders.malloy`, but it is not listed and a direct query against it is
refused. A source reached through an author join is read as normal — hiding a source does not hide
the fields a published source joins in. A join the caller writes into a hidden source is refused
like a direct query (404), whether it names the source, an alias or extension of it declared in the
request, or a query over it. A package with no
`index.malloy` and no `explores` publishes everything, which is the behavior every package had
before this convention existed.

## The two granularities

- **File level.** Only the surface's files are returned by `listModels()`. Every other `.malloy`
  file still compiles for import and join resolution, but is hidden. `GET .../models/{path}` for a
  hidden file answers 404, with the same message a query to it gets. For a file it does return,
  the response lists only the names that file publishes, and `sourceText` is left out when the file
  text names a source it does not publish. A join to a hidden source keeps only its name, what is
  written on the join itself, and the names and types of its fields, which is what querying through
  it needs. The hidden source's own name, table, SQL, connection, gates and `#(doc)` are left
  out, and so are its fields' annotations and expressions, on the join and on a view or query that
  returns one of them. A visible source's own field that reads one keeps the class it takes from it
  ([classification](classification.md#what-publisher-does-with-a-class)), loses a doc copied from
  it, and keeps a `#(doc)` written on the field itself. `get_context`,
  `GET …/packages/{pkg}/entities` and the report read of a `.malloynb`
  (`GET …/packages/{pkg}/reports/{path}`) show such a join the same way. The report read also leaves
  out a source locked with `#(authorize) false`, and describes no query over one; the text of the
  cells is the author's, and is shown as written.

  Reports (`.malloy` files with an `## artifact` tag, wherever they live in the package, and legacy
  `.malloynb` files) are always listed, whatever the surface. To hide a report, remove its tag; the
  file is then an ordinary model, hidden unless `explores` lists it or `index.malloy` exports it.
  The root `index.malloy` is never a report, since it _is_ the surface.

  Listed is not a way around the surface. A report's queries may read only sources on the surface.
  A query over a hidden source answers 404, and 404 rather than 403 even when the source is also
  gated. In a `.malloy` report, a source the file declares on top of a published one
  (`source: mine is customers extend { … }`) still works. A `.malloynb` cell runs as a REST query on
  the notebook's path, which MCP `execute_query` does not take, so a source its cells declare is not
  on the surface: on a curated package it answers 404, even over a published source, while a named
  `query:` a cell declares over a published source still runs. To keep such a source, declare it in a model file and export it from
  `index.malloy`. A report's own source over a raw table (`duckdb.table(…)` or `.sql(…)`) has no published
  source under it, so on a curated package it is refused. The report GET shows only the sources the
  report may read. A query a caller sends to the report's path is held to the surface the same way.

  Tiles follow the same rule. A tile, a report's single query, and a filter `suggest` may read only
  sources on the surface, and a tile over a hidden source answers 404. The package load warns about
  each one; see [reports.md](reports.md#what-publisher-checks-at-load).

  A report reads the surface and never adds to it. So a model that `index.malloy` imports, or that
  `explores` lists, stops contributing to the surface the moment it carries an artifact tag, and
  the package warns (`report-on-surface`) naming the importer.

- **Within a file — `export { … }`.** The discovery accessors list only the model's re-export
  closure (`modelDef.exports`), matching what Malloy's `modelInfo`/`sourceInfos` expose. A model
  with **no** `export { … }` exports all of its locally-declared top-level sources; declaring
  `export { customers }` lists only `customers` and keeps imported and internal helpers out.

  `export { … }` also decides what an **importing file** can see, which is Malloy's rule rather than
  Publisher's, and it is the one that surprises people. A file that declares no `export` hands an
  importer everything it declares, so a hidden source stays importable and joinable from the file
  that declares it. A file that _does_ declare one hands over exactly that list: importing a model
  whose `export` omits a source and then referencing it fails to compile with
  `Reference to undefined object`. So "hidden, not out of reach" means reachable **through a file
  that exports it, or that exports nothing** — not through any file that happens to mention it.

The two compose: the surface decides which files are listed, and `export { … }` decides which
sources within a listed file are shown.

## The three answers

Three separate mechanisms decide whether a caller gets rows, and they answer differently on
purpose. Curation hides; `#(authorize)` denies; hiding is not denying.

| the caller's situation            | the mechanism                                              | the answer                                                |
| --------------------------------- | ---------------------------------------------------------- | --------------------------------------------------------- |
| the source is off the surface     | not in any listed file's `export { … }` closure            | **404**, saying why, unless a gate is in play (below)     |
| the source is locked to them      | [`#(authorize)`](authorize.md) their givens do not satisfy | **403**                                                   |
| the source is row-scoped for them | [`#(access_filter)`](row-level-access.md)                  | **200**, with their rows — zero of them if it admits none |

The 404 is deliberate: a 403 would confirm that a hidden name exists, which is how a curated
package becomes an enumeration oracle. Because curation is not an identity gate, it is also not the
tool for protecting contents — see the caveats below.

What the 404 says depends on whether a gate is in play. When the model that refused the query
carries no `#(authorize)` and no `#(access_filter)` anywhere, the 404 says the target is off the surface, names the surface
file, and gives the fix. A modeler who saves a new file and queries it would otherwise read a typo,
and there is nothing to hide: `/compile` already answers a hidden file differently from a missing
one. When the model carries a gate, every refusal is the plain form, worded exactly as for a name
that does not exist, so a hidden gated name cannot be told from a missing one. A name that does not
exist always gets the plain form.

The plain form for a source the caller named, by `sourceName` or as a `run:` target, names that
source and lists what the model publishes, for example `No published source named 'sites' in
index.malloy. Published sources: observations, observations_coordinator. Fix: query one of those.`
The list holds only what the model read already shows the caller: the published sources, less any
locked with `#(authorize) false`, and less any whose `#(authorize)` the caller's secure givens cannot
pass, as `GET …/models/{path}` with the same givens leaves them out. The other plain forms are `No queryable model "…"`, `No queryable query "…"`
and `Query target is not queryable.`

Query text compiles against the published surface: a source or query the surface does not publish
is not a name the text can use. Anywhere other than as a `run:` target (in a join, or as the base of
a source or query the text declares), such a name answers exactly as a name the model does not
declare: the same status, message and `problems`, with only the name differing. A join to a name
that does not exist does not compile, so that answer is usually the compiler's **400**,
`Reference to undefined object '…'`. The text may also declare a source, query, join, field or
output column under such a name; it is the text's own, as any other name it declares is.

A source the text derives from a published named query (`source: mine is top_customers extend {
… }`), and a query that runs one further (`run: top_customers -> { … }`), are on the surface too, as
running that query by name is, even when the source the query reads is hidden: exporting a query
publishes its result. It does not publish the source behind it: a refinement of the query's own stage
(`top_customers + { … }`, as a run or as a derivation's base) could read any field of that source, so
over a hidden source it answers the boundary's 404. Every gate on the source behind the query still applies, published or hidden,
because gates follow the derivation back to it: `#(authorize)` denies a caller it does not admit,
`#(access_filter)` scopes the rows by the caller's givens, and a caller who leaves a given the gate
reads unset is denied. A hidden source with no gate runs with no givens. Gates follow a derivation,
never a join, and a join still cannot name a hidden source: query text compiles without it. A
derivation whose output drops the field an `#(access_filter)` reads (the query groups by `id` alone,
say) leaves the filter nothing to land on, so it is denied with a **403**, never answered unfiltered;
running the same query further is not, because the filter applies inside the query. Before 0.27.0,
such a derivation answered the boundary's 404.

Ad-hoc query text that does not compile follows the same boundary. When every `run:` statement in
the text targets a source on the surface, or one the text derives only from such sources
(`source: mine is sales extend { … }`), the compile error is the caller's to fix: it comes back as
a **400** whose `problems` locate each error in the submitted text, the same answer a package with
no surface gives. When any statement targets a source off the surface, or a name the boundary cannot
read, the answer is a 404 in the plain form, since text that does not compile names no target the
boundary could explain. One exception: text that fails only at the grammar and has no `run:` target
to read (for example `run` with no colon) is a 400 with the grammar error, because a grammar error
says nothing about the model. That holds only when the model carries no `#(authorize)` and no
`#(access_filter)`, and every source the text joins is on the surface or derived from one; otherwise
it is the plain 404.

## Discovery under a lock

Curation decides what exists for everyone. A `#(authorize)` lock decides who may enter a source,
and discovery can read it too, when it knows who is asking. `get_context` takes a `givens`
parameter and `GET …/models/{path}` a `givens` query parameter, each the caller's givens as the
trusted tier set them. A source whose lock cannot admit the caller on the `#(secure)` givens
supplied, or whose lock reads a secure given the trusted tier did not supply, is omitted from the
listing and the ranked results, with its fields, queries and source info, the way a source locked
with `#(authorize) false` always is. A join to it from a source that is shown says no more than a
join to a hidden source does ([above](#the-two-granularities)). The counts count only what is shown. On
`GET …/models/{path}` the omission covers the whole response, the file's `sourceText` included.

Only a secure given takes part. A plain given is whatever the request supplies, so hiding on it
would hide nothing from a caller who can send any value; a lock term on a plain given is not
evaluated and the source stays listed. `#(access_filter)` row filters never hide anything: they
scope rows, not schema. With no givens supplied, every published source is listed but one locked
with `#(authorize) false`, which no caller can enter.

This is discovery, not enforcement. The query route's gates decide what is served, and they decide
the same way whether or not the source was listed; what this buys is an agent that sees only what
its caller can enter, and nothing for an adversarial agent to learn from a listing that a query
would not already answer. See [authorize.md](authorize.md) for the lock and `#(secure)`.

## Curating, and what curation is not

`export { … }` is a discovery filter and a query boundary over _what exists_; `#(authorize)` is the
gate over _who is asking_. Those gates are enforced against the complete source set and are never
weakened by curation: a hidden source keeps its gate.

The boundary applies to the **query** surface (`POST …/query` and the MCP `execute_query` tool), and
to `/compile` (and `compile_model`) at scope `append`: appended text compiles against the published
surface as query text does, so a hidden source is a name it does not know, for every caller. Scopes
`file` and `package` compile the author's whole file and are not held to the surface: compile is the
authoring loop, so a curated package stays authorable, and those scopes can reveal a hidden source's
schema, and with `includeSql` its SQL. Use `#(authorize)` when the contents themselves must be
protected rather than merely removed from discovery: a lock is truth-evaluated on `/compile`, so a
refused caller gets a 403 and no SQL. `#(access_filter)` is not,
because it decides rows and `/compile` returns none. In a deployment, admit `/compile` and
`compile_model` at the gateway only for the role that authors the package, so a caller who may only
query cannot use the authoring loop to read a hidden source's schema. A compliance review treats the same gap as a finding: an unpublished source
with no `#(authorize) false` is one export away from open, and the `locked_bases` check in
[compliance-review.md](compliance-review.md) fails it.

`GET …/packages/{pkg}/entities`, what each model declares in the form an indexer reads, follows the
surface the way `GET …/models/{path}` does: by default it reports only the package's discovery
surface, and it withholds a source locked with `#(authorize) false`. With
`includeHiddenFilesAndSources=true` it returns every `.malloy` file and every source, for a host that
indexes them; as with `/compile`, admit that flag at the gateway only for that host.

The server accepts `includeHiddenFilesAndSources=true` only when it runs with
`rest.includeHiddenFilesAndSources` on (`PUBLISHER_REST_INCLUDE_HIDDEN_FILES_AND_SOURCES=true`, or
`--rest-include-hidden-files-and-sources`). It is off by default, and then `true` answers 400 naming the
setting on the models list, the model GET, the entities GET and the query route, rather than being
dropped. Turn it on for an authoring server (a scaffolded workspace's `npm start` does), or behind a
gateway that passes the flag only for a package's editors. MCP's `execute_query` has its own switch, `mcp.includeHiddenFilesAndSources`.

The Console sends `includeHiddenFilesAndSources` on the model routes only when `/status` reports the
setting on, and only for a package its reader can
edit: one with no published versions, in the environment the server watches (`--watch-env`), which
`/status` names as `watchedEnvironment`. There it
lists the hidden files, shows their text in the Code view, and lets the Model view list a hidden file's
sources and run its views, so the author can work on a file `index.malloy` does not export. The flag
lifts curation, never a gate: `#(authorize)` and `#(access_filter)` apply to those queries as to any
other. The Console's choice is not a server rule. With the setting on, the server honors the flag
from any caller, on any package, so a deployment still decides at its gateway who may send it.

The boundary checks the source a query **runs**. A query over an exported source that joins a
hidden source still runs, and returns the joined fields.

Materialization ignores the surface. A build compiles every model, so a hidden `#(materialize)`
intermediate is built, and an exported source that reads it reads the built table. See
[materialization.md](materialization.md).

## Runnable example

[`examples/governed-analytics`](../examples/governed-analytics) publishes two sources from
[`index.malloy`](../examples/governed-analytics/index.malloy) and declares no manifest keys at all:

```malloy
##! experimental.givens

import "orders.malloy"
import "secured.malloy"

export { sales, orders_secured }
```

`orders_base` lives in [`internal.malloy`](../examples/governed-analytics/internal.malloy) and is
exported by nothing, so both public sources still extend it while a direct query is refused:

```bash
API=http://localhost:4000/api/v0/environments/examples/packages/governed-analytics/models
curl -s -X POST $API/internal.malloy/query -H 'content-type: application/json' \
  -d '{"query":"run: orders_base -> { aggregate: c is count() }"}'   # → 404, "not on this package's published surface"
```

## The older form: `explores` and `queryableSources`

Both keys are deprecated and both still work. Each use that has a replacement gets a load-time
warning in the package's `warnings` naming the edit that replaces it. `queryableSources: "all"` has
none, so it loads with no warning: it is the one way to hide a source from listings while it stays
queryable by name.

- **`explores`** — an optional `string[]` of `.malloy` file paths, relative to the package root,
  naming the surface. The listed files are listed and queryable, and the surface is what they
  export, wherever they live. The one exception is a tagged report it lists, which reads the
  surface and adds nothing to it. An explicit `explores` always wins over `index.malloy`. Its warnings:
  - a non-empty list: `"explores" in publisher.json is deprecated.`, then either `Fix: import …
into index.malloy, export the sources you publish from it, then delete "explores".` (with the
    package's own file names) or, when the list names only `index.malloy`, `index.malloy already
publishes the same thing. Fix: delete "explores".` Report entries need no replacement, since
    every report is served.
  - a list that leaves out an existing `index.malloy` gets a second warning saying `index.malloy`
    is ignored.
  - `"explores": []` beside an `index.malloy` stops that file from limiting what the package
    publishes. The fix: to publish everything, rename `index.malloy`, point any import of it at the new name, then delete `explores`.
  - `"explores": []` with no `index.malloy` does nothing. The fix: delete it.

- **`queryableSources`** — `"declared"` (the default) or `"all"`. `"declared"` makes queryable ==
  discoverable, which is what the sections above describe, so writing it does nothing and the
  warning says to delete it. Admission is by _declaration_, not by name: a request clears only when
  the model it names resolves the name to the very source a surface file exported, so a same-named
  source in a hidden file is not admitted by the coincidence.

  `"all"` makes the surface decide listings only: every compiled source stays queryable by name,
  and model files off the surface are returned by path. It works beside `index.malloy`. Use it to
  hide an `#(authorize)`-gated source from listings while authorized callers can still query it by
  name. `index.malloy` has no way to say this on its own.

Only a root file named exactly `index.malloy` counts. A root file that differs only in case, such
as `Index.malloy`, gets a warning that it is ignored.

## Validation

Validation is asymmetric by design: **publishing** a package with an `explores` entry that doesn't
resolve to a real model is rejected with a `400`, while at **startup/reload** the package still
serves but hides the unresolved entry (it never falls back to listing everything) and surfaces the
reason in the package's `exploresWarnings` field. A surface derived from `index.malloy` always
resolves, so it never appears there.

`exploresWarnings` is about entries that name nothing. The conditions below ride the package's
general `warnings` field instead, because they are about a surface that resolves and still leaves
the package answering differently than its author expects:

- **The surface disappeared.** A reload that leaves a package with no surface where it had one --
  a deleted or renamed `index.malloy` -- warns once, naming what was published and how to restore
  it. Without it the change is invisible: an uncurated package looks exactly like one that was
  never curated. An explicit `"explores": []` is not this case; it gets its own deprecation
  warning instead.
- **A malformed `explores`** is not a warning at all: it fails the package load (`424`), like an
  invalid `scope`, with `Invalid "explores" in publisher.json: it must be a list of file names, but
is […]. The package was not loaded. Fix: delete "explores" and add an index.malloy.` Ignoring it
  would resolve to no surface and publish every source the key was meant to withhold, and keeping
  the entries that parse would serve a surface the author did not write.
- **The whole surface failed to compile.** A surface that does not compile exports nothing, so the
  boundary refuses every model in the package — including the ones that compiled — with the 404 a
  hidden model gets (plain where the model is gated, explained where it is not). The warning names the broken files and how many working models they
  took down. Narrow by design: a compile error at first load fails the package (it appears in
  `loadErrors`), and a failed reload keeps the last good model serving and is reported with
  `stale: true`, so a served surface is never emptied by one. The rule
  stays fail-closed on purpose: falling back to listing everything would expose exactly what the
  author curated away.

**A warning is not limited to the surface.** The package's `warnings` are for whoever maintains it, so one
can name a table that only a hidden source reads: `upstream-types-unread` names each table whose column
types could not be read, with its connection, `load-input-type-changed` names a table and the columns
whose types changed, on the answer to a publish, a `*-not-built` warning can name the table that keeps a
source from being built, and `freshness-refuse-through-files` can name a source that your callers
cannot query, and its file. A storage URL or a credential in a table's name is masked. If your callers must
not learn those names, have your gateway withhold `warnings` from them.
