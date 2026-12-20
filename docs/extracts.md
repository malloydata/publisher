# Extracts

> Extracts are planned, built, bound and served since 0.19.0. This page
> records the rules they follow and, under [The contract](#the-contract), the wire contract a
> control plane builds against. This page and the two API specs are the source of truth for the
> contract's shapes and wording.

An extract is a copy of a query-shaped target's rows (a named query, a view, or a query-shaped
source) in a managed DuckLake database, read in place of the origin and never answered live. The
usual form is a query-shaped source with a source extension:

```malloy
#(extract) into="credible.orders" freshness.max="1d"
source: orders is pg.table('public.orders') -> {
  select:
    id, account_id, amount
    #(column) compare="exact"
    name
} extend {
  measure: revenue is amount.sum()
}
```

The query part is what is copied. The extension (its measures, joins and views) runs over the
copy, and running `orders`, or any of its views, reads the copy, never the origin.

A reader can also build on a named-query target:

```malloy
#(extract) into="credible.orders" freshness.max="1d"
query: orders_extract is pg.table('public.orders') -> {
  select:
    id, account_id, amount
    #(column) compare="exact"
    name
}

source: orders is orders_extract extend { measure: revenue is amount.sum() }
```

The target answers from its copy, so anything built on it reads the copy, and is never live. The
reference is checked by the compiler: a rename or a typo in `orders_extract` fails to compile, and
the reader's field types come from the query.

The copy can also be read by its table name, `<connection>.table('<name>')`
(`credible.table('orders')` above), in a model of the declaring package. It is supported, with
the rules below, but it is not the primary model: nothing checks the string against a declared
`into=`, so a typo is not reported as one.

Every model in the package reads the copy, not only the file that declares the extract. A load
reads each `.malloy` file in the package for its declarations, so a model that reaches a target
through an import of an import, or by its table name without importing it, is answered from the
copy too. A stored table's downstream is different: it must import its base's declaring file
itself ([One rule for stored bases across files](upgrading-to-0.25.md#one-rule-for-stored-bases-across-files-2495)).
Two exceptions:

- A file whose name, or the name of a directory above it, starts with a dot (`.drafts/a.malloy`,
  `.scratch.malloy`) is read only when a model imports it. Its extracts are not declared otherwise.
- A view target (`s -> v`) is answered from the copy only in a model that imports the declaring
  file whole. In a model that imports only `s` from it, a query that calls `s -> v` is refused
  (400 `EXTRACT_REFINEMENT_REFUSED`), and a definition in that file that calls it
  (`query: r is s -> v`) fails the whole package's load (`extract-refined`). Each message names
  the file to import whole.

**Terms.** The *origin* is the connection the extract query reads. The *destination* is the
DuckLake catalog the copy is written into: the storage destination over the managed connection
`into=` names. The *target* is what `into=` names (`credible.orders`). The *address* is the
extract's content-addressed name, `<table>__x<hash>`, where `<table>` is the target's table part,
lower-cased
([The table's name](#the-tables-name)). A
*generation* is one build of an address: a full one is the table `<address>__g<N>`, an
incremental one a DuckLake snapshot on its chain's table. A *generated extract* is one the load
makes from a retired `storage=` declaration.

The extract query runs at its origin, compiled for the origin's dialect, so its functions,
casts and comparisons are the origin's. Everything else is answered from the copy, in the
managed database: the target's extension, a reader's filters and joins, and any later stage run
in DuckDB over the stored rows, with DuckDB's semantics. Where a text column compares
differently in the two, `#(column) compare=` says so
([Declaring how a column compares](#declaring-how-a-column-compares)).

### Gates on an extract's source

```malloy
##! experimental.givens

#(secure)
given: ROLE :: string
#(secure)
given: TENANTS :: string[]

#(extract) into="credible.orders" freshness.max="1d"
#(authorize) 'analyst' = $ROLE
#(access_filter) tenant in $TENANTS
source: orders is pg.table('public.orders') -> {
  select: id, tenant, account_id, amount
} extend {
  measure: revenue is amount.sum()
}
```

The gates sit on `orders`, outside the copied `-> { … }` part, so the extract is built for no
caller and is not refused. They apply per caller over the copy: `#(authorize)` admits only an
analyst, and `#(access_filter)` keeps each caller to their tenants' rows, as strictly as live. The
same gates inside the copied part, on a source the query reads, would refuse the extract
(`extract-caller-dependent`).

### Joining extracts from two connections

```malloy
#(extract) into="credible.accounts" freshness.window="1d"
source: accounts is sf.table('CRM.PUBLIC.ACCOUNTS') -> {
  select:
    account_id is ACCOUNT_ID
    #(column) compare="exact"
    region is REGION
} extend {
  primary_key: account_id
}

#(extract) into="credible.orders" freshness.window="1h"
source: orders is pg.table('public.orders') -> {
  select: id, account_id, amount, created_at
} extend {
  join_one: accounts with account_id
  measure: revenue is amount.sum()
}
```

This compiles because both extracts re-root onto one connection, `credible`: each source reads its
copy there. The same join written against the live origins, a Postgres source joined to a
Snowflake one, is refused by Malloy's cross-connection rule. If either copy is missing or expired,
the query answers 409 for the whole query, never half-live: neither side falls back to its origin.
Each extract builds on its own schedule, so the two sides can come from different moments, and
nothing pins them to one point in time. Text join keys compare exactly in the copy, whatever
their origin's collation. A join in the extension is not part of what is copied, so it does not
make either extract read the other's origin.

## Readers are bound at load

`credible.table('orders')` in a package that declares the extract compiles to that package's own
table in the storage destination over `credible`'s catalog, never to `credible`'s `main.orders`
and never to the origin. When the table cannot answer, the query fails with
`409 SOURCE_REFUSED`: with the finding `load-table-unbuilt` when no table is built for the target
here, the extract's own `extract-*` code when it was refused when the package loaded (the message
says why), and `load-table-expired` past its freshness bound (`freshness.max=`, or twice its
`freshness.window` when it declares no max). Branch on the finding's code.
An extract only has to be fresh enough when the query began: its binding (the generation, the
last-served fallback and the expiry) is decided once, when the query is pinned, and every
statement of the query reads the same, so a query that began within the bound finishes, and one
that began past it is refused before its statement runs; with neither, the last good
table serves however old. The destination must build into its own `destinationSchema`, never `main` or a schema the
managed connection reads. In a package that declares extracts, a `.table()` path names an extract target `<t>` as the
managed connection resolves it in `main`: `<connection>.table('<t>')`, `('main.<t>')`,
`('<connection>.<t>')` and `('<connection>.main.<t>')` all name it, case-insensitively, even when
the managed connection has a readable schema named `<connection>`; a path that names no target and
is ambiguous in that way (`<connection>.<t>` where `<connection>` is also a readable schema) is
refused.

A managed connection reads its catalog's `main`, the schemas its `readableSchemas` lists, and the
`destinationSchema` of each storage destination over the same catalog, where Publisher writes
extracts; all read-only. That is what its raw SQL routes read (below). Model text (a `.table()`
path, a `.sql()` source or a `sql_*` expression) is held more narrowly: it reads `main` and the
`readableSchemas` schemas, and a destination's schema only as this section says.

In a package that declares extracts, SQL on that connection runs on the storage destination's
session, held to those same schemas: every table named in full, in `main` or a `readableSchemas`
schema (a base table made only of files the managed connection may read), or the package's own
extracts in the `destinationSchema`, as the next section says. A `.sql()` source's tables
move as a `.table()` path's do, each in place in its text, and the rest of its text is kept as
written; one that names a declared target is refused when it compiles (`A .sql() source on
'<connection>' names '<path>', the extract target <target>: read an extract through its target's
.table()`), since its name in `main` is not the extract. A `sql_*` expression's SQL runs as
written. A statement that reads past that scope fails the query with a 400 that names what it
read.

### What model text reads in a destination's schema

Model text reads a table of a destination's schema only one way: **its own package's extracts,
through their targets.** A reader compiles to its extract's address, and each statement reads the
generation its binding names, at the snapshot it names.

Model text cannot read another package's extracts. To share an extract's data, read it through the
owning package's sources, over its API, where that package's gates apply.

This boundary holds on a managed connection and on the connection a package extracts into, the
only ways Publisher itself gives model text to a destination's catalog. A connection that reaches a
destination's catalog any other way (a DuckLake or DuckDB connection an operator configures over
it, or a `setupSQL` that attaches it) is not held to it: it reads the destination's tables as any
reader of the database may, so keeping such a connection away from packages is the operator's job.
A destination that shares its catalog with a managed connection must build into a
`destinationSchema` of its own, never `main` ([ducklake.md](ducklake.md)). One that builds into
`main` would leave its tables in `main` (extracts and stored tables) unprotected from other packages'
model text, since `main` is the database's own schema, which model text reads, so the environment's
load fails (0.25.1 warned `destination-builds-into-main` instead).

Everything else in a destination's schema is refused, with the code `extract-read-out-of-scope`:

- another package's extract;
- a stored table (`#(materialize)`, `#@ persist`, `#(rollup)`);
- any table at a version (`AT (VERSION => n)`) other than the one this package's binding names,
  this package's own generations included.

The message reads:

```
extract-read-out-of-scope: <what> on '<connection>' reads <table>, which it may not. Model text
reads a table Publisher wrote in a storage destination's schema only as the package's own extract
readers do: through its extracts' targets, at the bound snapshot. It reads no other package's
extract, no stored table, and no table at a version (AT (VERSION ...)) its package does not bind.
Read another package's data through that package's sources, over its API.
```

Where each is refused:

- A `.table()` path fails the package's load.
- A `.sql()` source fails its compile, and with it the load.
- A `sql_*` expression is checked on every statement, so a caller of a source that reads past the
  scope gets the 400, never the rows. It still loads, with a `physical-table-read-by-name` warning
  when it names a table Publisher wrote.
- On a managed connection the package declares no extract into, any of the three that reads a
  destination's schema, or a table at a version, fails the load.

Raw SQL routes are not model text, and are unchanged: who may call them is the gateway's to decide
(below, and [security-posture.md](security-posture.md)).

At package scope, a connection the package extracts into does not show a declared target in `main`
as a table: a listing leaves it out, and a read of its columns, collations or stats answers 400
`EXTRACT_TARGET_REFUSED` (`extract-target-introspection`: `<connection> table <path> is refused in
package <package>, which declares it an extract target: the package reads it only from its extract,
and the database's own table of that name is not the extract.`), MCP `search_database_schema`
included. That is a matter of what the name means, not of access: in the package, the target's
name means the extract.

Raw SQL is not held per package. The package-scoped raw-SQL routes (`sqlQuery`, `sqlSource`,
`sqlTemporaryTable`) answer as the environment-scoped ones do, on a connection the package extracts
into too: on the managed connection's own session, one SELECT over `main`, its `readableSchemas`
and the destinations' `destinationSchema`, read-only, where `main.<t>` is the database's own
table, never the extract, and an extract is read by its physical name in the `destinationSchema`.
The table and schema listings show the same schemas. Publisher hides none of its own tables,
stored or extracts, from raw SQL or a table listing; who may call those routes is the gateway's to
decide
([security posture](security-posture.md#operating-model-a-microservice-behind-your-gateway)).

A `storage=` source does not build as one: the load rewrites it into an extract
([Rewritten `storage=` declarations](#rewritten-storage-declarations)).

## Targets, and running them

`#(extract)` annotates a query-shaped target, and nothing else (`extract-not-query`): an extract
copies an explicit column list, so nothing is copied by accident. A note nothing can bind (on a
`run:`, an import, a join, a field, a query stage, a view inside a query, or on the model as
`##(extract)`) fails the load too (`extract-invalid`), rather than leaving its target's readers on
the managed connection's own table. A misspelled route that reaches for it, within one edit
(`#(extrct)`, `#(Extract)`, `# (extract)`, `#(extracts)`, or a malformed `#(extract into=…)`),
fails the load as every materialization route's near miss does (`materialization-near-miss`, naming
`#(extract)`). A word two edits away (`#(exact)`, `#(extra)`) is left to whatever app reads it.

| Target | Extract query | Running it |
|---|---|---|
| Named query `q` | `q` as written | `run: q`, REST `queryName`, MCP and report tiles answer from the copy, with `q`'s output ordering and output annotations. `run: q -> { … }` runs later stages over the copy |
| View `v` on source `s` | the rows of `s -> v` | `run: s -> v` and `s -> v -> { … }` answer from the copy. Other queries on `s` run as `s` runs: live, if `s` is live |
| Query-shaped source `s` (`x -> { … }`) | `s`'s query | every query on `s`, and every extension of it, reads the copy |

A source is query-shaped when the compiler roots it on a query or a `.sql()` read, as it is for a
rewritten `storage=` declaration ([Which sources convert](#rewritten-storage-declarations)): one
not written as a query is copied as a query over the name it starts from, or its own `.sql()`
read, so `source: s is pg.sql("…") extend { … }` and `source: b is q extend { … }` over a
query-shaped `q` are copied as `pg.sql("…") -> { select: * }` and `q -> { select: * }`. A head
whose compiled definition holds what a copy of its rows cannot carry, and a source rooted on a
table, fail the load (`extract-not-query`). A source built on a name whose root its origin's state
kept the load from compiling is copied from its text and carries that state as its finding, under
the outcome rule ([Findings](#findings)): an origin that cannot be reached
(`extract-origin-unreachable`), or one that answers without what the file reads
(`extract-origin-incompatible`), refuses that extract alone until it answers, while its columns
can still be predicted. A describe this server's own session broker turned away (no free database
session, the message carrying "has no free database session") is retried until the load's
deadline and, still turned away, refuses nothing: it says nothing of the origin, so the extract
keeps serving what is bound, or awaits its build (0.25.5). When its query cannot compile against its origin (a table it reads is
missing, say), the load or publish fails instead, as [Findings](#findings) says. Either way, a
generation bound at its address keeps serving.

Running the target answers from its stored copy, never live; readers may still write
`<connection>.table('<name>')`. Another definition that reads the target (`source: x is q extend
{ … }`) reads the copy too. The rule is about the target's name: a query that writes a view's body
out inline is a different query, and runs as its source runs.

The copy is read back with the outputs live gives: in the target's order, each with its timeframe
(`order_date.month` stays a month) and the notes it carries as written, its source fields' included:
render tags, `#(doc)`, `#(classification)` and any app's own route. A note that directs a build or a
gate (`#@`, `#(rollup)`), and `#(column)`, are not carried. A call of a view or named query target
(`run: s -> v`, `run: q`, either refined) also answers with the drill metadata live gives it, so a
client's "rows behind this value" are live's: each output's `#(malloy)` metadata (an aggregate's
`calculation` marker, its drill expression, a view's naming the view: `path = [v]`), and the
result's own (the source a drill runs on, and the filters it applies, the target's own `where:`
among them). A view call's is read by compiling the caller's own call live, never running it; a
named query's when the package loads. When any of it cannot be given (it cannot be read, the call
outputs something the target does not, or a named query's call adds a `where:` of its own), the
answer is marked not drillable, so a client offers no rows behind a value rather than wrong ones.
A refinement that aggregates the copy (`run: q + { aggregate: c is count() }`) is refused, as any
refinement that does not compile against it. Three limits, none of which changes a row:

- Each note takes a line of its own, and the re-root of a named query or a query-shaped source
  keeps every later line where it is, so when the target's query part has fewer line breaks than its
  notes need, its outputs are read without notes. A view target's notes always fit, unless its own
  file calls it at the head of a definition (`query: r is s -> v`).
- A timestamp truncated under a `timezone:` is read without its timeframe: the copy holds it
  truncated in that zone, and reading it back truncates in UTC.
- A retired `storage=` declaration's copy carries no notes (its `storage-rewritten` warning names
  them).

**Refinements.** A refined call (`run: s -> v + { where: … }`, `run: q + { limit: 3 }`) is answered
from the copy, compiled over it. Text that names the target outside the call is treated the same
way. Refused with 400 `EXTRACT_REFINEMENT_REFUSED`, its message naming what the refinement needs in
the target's model names, never the generated re-root or a physical name:

- a refinement that does not compile against the copy (``<view>` does not output `<field>``);
- a `where:` on an output that is not a plain projection of a same-named source field. Live, a
  refinement's `where:` resolves against the source's fields; on the copy, against the target's
  outputs. A measure output (live rejects it, `aggregate-in-where`), an output only the view
  defines, and one that shadows a source field with another value are all refused;
- a nest of a view target (`s -> { nest: v }`), or the view called on an extension of `s`: each
  would run the view live under another shape.

A later stage (`-> { … }`) always compiles. A refinement runs after the target's own constructs,
where live applies it before them, so it filters the stored output. Each extract-backed view or
query that uses `limit:`, `all()`/`exclude()`, `calculate:`, a window function or a nest is named
at load by the package warning `extract-refinement-filters-output` (severity `warn`, the same line
form as the notice below): `<file>:<line>: [extract-refinement-filters-output] <view or query> uses
<construct>: a refinement of it filters the stored output, not <source>'s rows, so it can answer
differently from live.`

**Model-level uses** are checked at load by the same rule. `query: x is s -> v + { … }` and
`query: r is q + { … }` are kept when they compile against the copy, and otherwise fail the load;
`view: w is v + { … }` and `view: w is { nest: v }` are views on `s` that would run `v` live, and
fail the load. Both are `extract-refined`.

**Chained extracts.** An extract may read another extract of its own package, through the
upstream's target by name (`query: d is up -> { … }`, a view target's call `s -> v`, a source built
on a query-shaped target) or
through its table (`<connection>.table('<name>')`): either way it is built from the upstream's copy,
never from the upstream's origin, with `extract.upstreams` and the upstream generation's
`dataAsOf`, and is not a stored table over a reader, so the stored-source refusal (`extract_reader_stored`) does not apply to it.
An extract that reads both another extract and a stored table (below) is refused alone at plan
time, `extract-upstream-refused`, naming both: a build reads either the package's own extracts or
its stored tables, never both. Read the stored table through an extract of its own.

**An extract over a stored source.** An extract whose query reads a `#(materialize)` or `#@ persist`
source, the base of a `#(rollup)`, a persisted named query, or a persisted view it calls is
built over that stored table, never from the origin's raw rows: the strict upstream rule
([docs/materialization.md](materialization.md#every-build-is-strict)). Its build routes the
extract's own query through the serve router, pinned to the stored tables of the run (those it
built, carried, or was handed in its `referenceManifest`): the served copy re-roots a
`#(materialize)` source onto its table, and a rollup, persisted view or persisted query answers
through its leg, as a query would be answered. The extract is built from that answer's SQL.

- Its plan entry's build-graph node depends on each stored table it reads, a level after them, so
  a host builds them first.
- Its manifest entry records each table it read as an `extract.upstreams` entry of kind `stored`
  (`sourceEntityId`, `physicalTableName`, and the `generation` of the build it read, with `builtAt`
  as provenance; an entry written before 0.28.0 names the build by `builtAt` alone), and its
  `dataAsOf` is the oldest of theirs:
  the start of the run, or incremental refresh, that built each table (or of the oldest table that
  run read). Every run records that anchor as `dataAsOf` on each database entry it builds, a
  host-orchestrated one included, so a later run that carries the table keeps it; a host echoes it
  as the reference's `dataAsOf`.
- When the build plan refused the stored table it reads (for a rollup base, every rollup of it),
  the extract alone is refused, `extract-upstream-refused`: its readers fail 409 `SOURCE_REFUSED` (its own `extract-*` finding)
  naming that upstream, and the package still loads.
- Which persisted views it reads is read from its compiled query: a view is read wherever the
  query reaches it, by a call, a nest, a join to it, a query-shaped source over it
  (`source: s is v -> by_id`), an extension it is called through, or another view built on it,
  and each view is named by the source whose own text declares it, so a same-named view another
  base declares is not the stored one. A persisted view's table answers only a call of the view as
  written, on its declaring source, at the head of the query, alone or before later stages
  (`v -> by_id -> { … }`). Every other read of it (`v -> { nest: by_id }`, a join to
  `v -> by_id`, `s -> { … }` over a query-shaped source, `ve -> by_id` through an extension or an
  import alias, `v -> w` where `w is by_id -> { … }`, or a refined call `v -> by_id + { … }`) is
  refused at plan time the same way (`extract-upstream-refused`, naming the view and the call to
  write instead), never built on each run to fail, and never built from the origin. Where its
  compiled query cannot be read, every mention of the view in what it reads, its declaration
  aside, counts as a read.
- A persisted query's table answers the query as written, alone or before later stages
  (`pq -> { … }`). A refined call (`pq + { limit: 10 }`) is refused at plan time
  (`extract-upstream-refused`): refine its result in a later stage instead.
- When the run holds no table for it (a host that names the extract without its upstream's
  table), when no leg answers its query (a regroup finer than a rollup's grain, a view not called
  exactly), when the answer leaves one of its stored tables unread or changes its columns, or when
  a table's age is unknown (an entry with no `dataAsOf`: one an earlier release built, until that
  table is built again, or a host reference that leaves it out), its build fails. Under a host's
  run the previous generation keeps serving; a standalone run's manifest has no entry for it, so
  once the run commits the extract awaits a build (409 `SOURCE_REFUSED` (`load-table-unbuilt`)).

An extract reads either stored tables or other extracts, never both: a stored table is on the
origin's connection, an extract's generation on the managed one.

## Stored tables over an extract

A stored table is never built over an extract's copy. A `#(materialize)` source or named query,
a `#(rollup)`, or a `#@ persist` source or view that builds on, derives from or joins a
definition reading an extract's target, by name or through `.table()`, is refused alone when the
package loads: its mechanism's `*-not-built` warning, reason `extract_reader_stored`
([Refused stored sources](#findings)). The package keeps loading. The refusal is decided from
the text, so a build, a refresh or a reload does not lift it. A stored table whose build would
read an extract's address, such as an extension that stores its own table over a refused one, is
refused too (`upstream_unread`): no build writes an address, so no build reads one.

So when an extract gets a new generation, nothing stored is rebound or rebuilt, because nothing
stored holds its rows:

- **A source refused as `extract_reader_stored` answers from the extract.** It has no table of
  its own. Its queries run over the extract's bound generation, never the origin, and its serve
  verdict is `extract`. (A source refused as `upstream_unread` reports the serve verdict `live`,
  with reason `refused`.) Once a newer generation binds, the next query reads it, with no build and no
  recompile: a reader compiles to the extract's address, and each statement names the
  generation bound when it runs.
- **No rebuild is triggered.** Publisher does not rebuild a stored table when an extract it
  reads gets a new generation, and does not re-address one. That is why it refuses to store one.
- **A read by physical name is not followed.** A reader that names an extract's generation
  table by its physical name (the `physical-table-read-by-name` warning) reads that one table.
  A refresh writes a new generation under a new name, which it does not read, and once the
  generation it names is older than the previous one, `auto` mode's retention rule drops it
  ([Garbage collection](#manifest-entries)), as a host may.

The other direction, an extract over another extract or over a stored table, is built from
what it reads ([Chained extracts](#targets-and-running-them), [An extract over a stored
source](#targets-and-running-them)), but a new upstream starts no build of it either:

- **A standalone run** over the whole package builds a new generation of every extract the
  package declares and does not refuse, upstreams first, and a chained extract reads the upstream
  generation built in the same run.
- **Under a host**, which extracts build, and when, is the host's choice. Each manifest entry's
  `extract.upstreams` records the upstream generation or stored table its build read, and its
  `dataAsOf` the oldest of theirs, so a host can compare them with what is bound now. Publisher
  reports them; it does not act on them.

## Declaring how a column compares

`#(column) compare=` on an output field of the extract query declares how the stored copy
compares that column, for equality, grouping, joins and ordering. Where it differs from the
origin's rule, the declaration is the author's acknowledgment of the difference; a column whose
origin comparison already matches the copy's needs no tag.

| Value | Meaning |
|---|---|
| `exact` | the only value read today: case-, accent- and padding-sensitive, in codepoint order |
| `origin` | reserved: the implicit default, keep the origin's rule, and refuse the extract when the copy cannot |
| `nocase`, `noaccent`, `pad`, composed with dots (`nocase.noaccent`) | reserved axis tokens |
| `icu.<locale>` | reserved |

The check is the same on every field a package writes, an extract's output or not: a dimension, a
measure, or a query's or view's output field, in every model file and notebook. Any other value, a
reserved one included, fails the load (`column-invalid`). `compare=` is the only key `#(column)`
reads: any other key fails the load (`column-unknown-key`), `type=` included, which is reserved for
stored tables and shapes and read nowhere yet. A `#(column)` note that does not parse fails the load
(`column-unparseable`); it is never read as no declaration. A misspelled route, such as `#(colum)`,
`#(Column)` or `# (column)`, fails the load too (`materialization-near-miss`), within one edit and
only when bracketed: the renderer's `# column { … }` tag is a different route and is untouched, and
`#column { … }` (that tag with its space dropped) stays an `annotation-malformed-route` warning. Each
is a line in the package's load error, `<file>: <message> (line <n>); <fix>. [<code>]`, quoting the
note. On an extract query's output field it is reported with the extract's declaration findings, with
the same code and wording, as `<file>:<line>: [<code>] #(extract) on <q>: <message>; <fix>`, and in
the 400's `extractFindings`. On a field that is not an extract's output, a valid `compare="exact"` loads and does nothing.
On a record or array column the declaration covers every text value in it.

## Caller-independent queries

An extract query is built for no caller, which is stricter than a stored table's build. Only the
copied query part counts: if it reads a given (`$NAME`) or passes through a gated source
(`#(access_filter)`, `#(authorize)`, a row-level gate), through its own sources and their
extend/derive chains, joins included, the package's load fails (`extract-caller-dependent`). A
joined source's gate counts, at any depth.

A gate or a given on the target source itself, or in its extension (written outside the copied
`-> { … }` part), does not refuse the extract: it is enforced at query time, per caller, over the
copy. The copy holds the same rows the query part selects, so an `#(authorize)` or an
`#(access_filter)` evaluated over it is as strict as it is live. A stored table's build keeps a
source's own given-reading `where:` and applies it at read; the copied query part reads no given at
all. Readers' own gates apply when they read the extract.

## Labelling its origin reads

`query_metadata` labels the reads an extract's build makes against its origin, as it does on
`#(materialize)`: each property a plain name (a letter or underscore, then letters, digits and
underscores) with a string value, quoted or a bare word, written dotted or as a block. A number, a
boolean or a date (`query_metadata.cost_center=42`, `query_metadata.billable=@true`) is not a
string: quote it (`query_metadata.cost_center="42"`).

```malloy
#(extract) into="credible.orders" query_metadata.team="growth" query_metadata.tier="gold"
source: orders is pg.table('public.orders') -> { select: id, account_id, amount }
```

These properties are the most specific declared layer: over the source's own `#@ query_metadata`,
the file's `## query_metadata` and the package's `queryMetadata`, property by property, with the
connection's enforced layer and the run's context still winning
([query-metadata.md](query-metadata.md)). They label the declaring package's own build only. A
`query_metadata` with no properties or a value on `query_metadata` itself fails the load as `extract-invalid`; a nested property, a list,
a value that is not a string or a name that is not plain fails it as `query-metadata-invalid`, with the problem `#(materialize)`
reports for it.

## Origins

An extract reads from Postgres, BigQuery, Snowflake, DuckDB, SQL Server, MySQL, Databricks, Trino, a `publisher` proxy
(resolved to its remote origin, whose describe answers, unless that origin is DuckDB, DuckLake or
MotherDuck: below), and DuckLake for a chained extract. Any other connection type is refused
(`extract-origin-unsupported`), and
MotherDuck cannot be an origin yet (below). Each origin's types and collations are
described from the origin itself. A DuckLake catalog read outside a chain is refused too: a DuckLake
connection the package does not extract into, or a table of the managed database that is no
extract's target. A DuckLake catalog is an origin only through `<connection>.table()` of another
extract's target in the package.

Origin rules the type mapping and the collation reads carry:

- **Timestamps** map to microseconds. An origin type finer than that (Snowflake `TIMESTAMP_*(9)`,
  any nanosecond type) maps all the same, and a build that meets a value with a digit past the
  microsecond fails with `extract-precision-lost`. Snowflake `TIMESTAMP_LTZ` is stored as a UTC
  `TIMESTAMP`, so its Malloy type stays `timestamp`.
- **DuckDB types.** No extract column is a `HUGEINT` or `UHUGEINT`: DuckLake writes either to
  Parquet as a double, so it would not hold every value, and Malloy reads a `DECIMAL(38,0)` as a
  float, so an integer past 2^53 would round. A DuckDB `HUGEINT` or `UHUGEINT` maps to `BIGINT`, and
  a DuckDB `TIMESTAMP_NS` to `TIMESTAMP`, at the top of a column or inside a list or a struct. A
  build that meets a value outside BIGINT's signed 64-bit range, a digit past the microsecond, or an
  infinite date or timestamp fails with `extract-precision-lost`. Any other describer that types a
  column `HUGEINT` or `UHUGEINT` is refused (`extract-type-unmapped`, with a cast to `bigint`). A
  fixed-size array (DuckLake stores none), `BIT` and `BIGNUM` (a build cannot stage them) and
  `TIME WITH TIME ZONE` (DuckLake stores it normalized to UTC) are `extract-type-unmapped`, each
  with a cast to `VARCHAR`, as are `MAP`, `UNION`, `ENUM`, `BLOB` and `INTERVAL`.
- **Snowflake integers.** `NUMBER(p,0)` maps to `BIGINT` for every `p` up to 38, so its Malloy
  type stays `bigint` and a query on the copy answers exactly, as live does. A build that meets a
  value outside the signed 64-bit range fails with `extract-precision-lost`, so the copy never
  holds a rounded or truncated value (DuckLake on DuckDB 1.5.5 stores a `HUGEINT` as a Parquet
  DOUBLE, and a `DECIMAL(38,0)` reads as a float `number` in Malloy).
- **Collations are never kept.** DuckLake stores no collation, so the copy always compares exactly.
  An origin column that compares otherwise (a DuckDB column collated `NOCASE` or `NOACCENT`
  included) is handled like any origin's: a hand-written extract declares `compare="exact"` on it,
  and the rewrite infers it. Snowflake's punctuation-insensitive `-pi` has no declaration: a
  hand-written extract over such a column, and a rewritten declaration, is refused alone
  (`extract-collation-unsupported`).
- **SQL Server.** No SQL Server collation compares as the copy does: every one ignores trailing
  spaces (`N'a' = N'a '`), a `_BIN2` collation included, so every text column is declared
  `compare="exact"` (the rewrite infers it). `bit`, `tinyint`, `smallint` and `int` map to
  `INTEGER` and `bigint` to `BIGINT`, as Malloy reads them; `decimal(p,0)` maps to `BIGINT`, as Malloy
  reads it, and past 18 digits a build that meets a value outside the signed 64-bit range fails
  with `extract-precision-lost`; `money` and `smallmoney` map to `DECIMAL(19,4)` and `DECIMAL(10,4)`.
  `datetime2` and `datetimeoffset` declare 100-nanosecond precision and map under the timestamp
  rule above. A `datetime` counts 1/300-second ticks (`.003` is 3.333 ms), which no microsecond
  timestamp holds, so it is refused (`extract-type-unmapped`) with a cast to `datetime2(3)`. A four-part
  name is refused (`extract-table-unqualified`), but a view or synonym that reaches a linked server
  behind a name of three parts is not detected: an extract reads no view's own definition. `uniqueidentifier`, `time`, `xml`, `sql_variant` and `hierarchyid` are refused
  with a cast to `nvarchar(max)`, and the binary and spatial types with none. A build reads the
  rows through the connection itself, each decimal, `money`, `bigint`, timestamp and date rendered
  as exact text at the origin. SQL Server has no session time zone, so a `datetime2` watermark's
  naive bound compares as written.
- **Databricks** is described by one `DESCRIBE QUERY` request, and a string's collation is read
  from its described type, a computed column's included: `UTF8_BINARY` (a plain `string`)
  compares bytewise; `UTF8_LCASE` and a `_CI`, `_AI` or `_RTRIM` modifier change equality and
  need `compare="exact"`; `UNICODE` and a locale keep equality and order by the collation (the
  order notice). `char(n)` ignores trailing spaces and takes `compare="exact"` as its one fix.
  Every `decimal` has a fixed scale, so none is `extract-numeric-unconstrained`. `timestamp` and
  `timestamp_ntz` are stored as `TIMESTAMP` (a `timestamp` as its UTC wall clock); both hold
  microseconds, so neither meets `extract-precision-lost`. `binary`, `map`, `variant`,
  `geography`, `geometry`, `interval` and `void` are `extract-type-unmapped`, each fixed by
  `hex`, `to_json`, `st_aswkt` or a cast to `STRING`. A build reads on a session of its own, set
  up as the connection's live session is and refused (never retried) unless its time zone reads back as UTC, and
  writes each decimal, wide integer, float, date and timestamp as text at the origin, since the
  driver hands them over inexactly. The read counts its own rows (`COUNT(*) OVER ()`) and fails when
  fewer arrive: the driver's Arrow reader takes a transfer cut at a message boundary for a clean end
  and checks no batch against its declared row count. That unpartitioned count runs on one task,
  which a very large read pays for. Dates and timestamps are read from year 1 to 9999: a build that
  meets one outside that range, at the top of a column or inside an array or a struct, fails with
  `extract-precision-lost`, since the text's year is the year of the era (2 BC would read as 0002).
- **Local DuckDB and DuckLake origins** are described by Publisher's lockdown single-SELECT parse (`assertDuckdbOneSelect`), then `DESCRIBE <sql>` on the environment's shared connection; nothing is prepared. A describe past its budget (`timeoutMs`) waits for the statement to finish, with no upper bound, then reports the timeout: it is never interrupted, since the shared connection may be running another caller's statement.
- **MySQL.** The extract query is described by one prepared statement on a session of its own
  (`multipleStatements: false`, `NO_BACKSLASH_ESCAPES` cleared as on Malloy's own MySQL sessions,
  `time_zone` `+00:00`, `character_set_results` unset so each column names its own collation), in a `READ ONLY` transaction rolled back, and never run. Integers keep
  their width and sign (`BIGINT UNSIGNED` is `UBIGINT`, `TINYINT(1)` is `TINYINT`), `DECIMAL(p,s)`
  is `DECIMAL(p,s)` up to 38 digits, `YEAR` is `INTEGER`, `BIT(1)` is `BOOLEAN`, and `DATETIME`
  and `TIMESTAMP` are `TIMESTAMP` (a `TIMESTAMP` read in UTC). A `DECIMAL` past 38 digits is
  `extract-type-unmapped`, its fix `::"DECIMAL(38,s)"` keeping the integer digits and one more for
  a carry (`DECIMAL(39,1)`'s 38 nines and `.9` rounds to 10^38), rounding the scale, or `::"CHAR"`
  when the integer digits alone reach 38 (MySQL's `CAST` clamps a value past its precision rather
  than fail). `TIME` (which spans ±838 hours), `JSON`, `BIT(n)` past 1, `GEOMETRY` and binary
  strings (`BINARY`, `VARBINARY`, `BLOB`: no Malloy type declares a DuckDB `BLOB`) are
  `extract-type-unmapped`, the first two with `::"CHAR"`. Text
  compares by its collation: `binary`, and a `NO PAD` `_bin` collation of a UTF-8 character set,
  compare bytewise; a `_ci` or `_ai` collation (the `utf8mb4_0900_ai_ci` default included) or a
  `PAD SPACE` one (`utf8mb4_bin`, `utf8mb4_general_ci`) changes equality, and so does any other
  Unicode collation (`utf8mb4_0900_as_cs`), which equates a precomposed character with its
  decomposed spelling, so the column is `extract-collation-unacknowledged` until it is declared
  `compare="exact"`; any other (another character set's `_bin` or `_cs`) gets
  `extract-collation-order`, as does an
  `ENUM` under a bytewise collation (it orders by its declared order; under a collation that changes
  equality it is `extract-collation-unacknowledged` like any text). The build reads through DuckDB's `mysql` extension
  with its session pinned to UTC, `TINYINT(1)` read as its integer, `BIT(1)` as a boolean, no
  time limit of the extension's own, and `group_concat_max_len` set as on Malloy's own sessions, so a
  `string_agg` is never cut at MySQL's default 1024 bytes. It describes the query again at build, as the load did, and reads each text
  column converted to `utf8mb4` (the extension reads `_bin` text as bytes; every character valid in
  the column's character set converts unchanged) and each `DECIMAL` at its own precision. A build that meets MySQL's zero date (`0000-00-00`), which the extension would
  store as NULL, fails, writing nothing. So does a build whose read session reads `\` in a string
  literal as itself (`NO_BACKSLASH_ESCAPES` in the server's global `sql_mode`, which the extension's
  sessions take), as Malloy's SQL does not: it is asked before the read, so a read that would
  return no rows fails too. A naive `timestamp` watermark is bounded in
  that UTC session; a string watermark is refused (no bytewise comparison is forced on MySQL).
- **Trino** is described by `PREPARE` and `DESCRIBE OUTPUT` on a session of the extract's own,
  with the connection's server, user, password, catalog, schema and extra credential, and its
  time zone pinned to UTC; the statement is deallocated after. Every decimal has a fixed
  precision and scale (a `sum` of `decimal(10,2)` is `decimal(38,2)`), so no Trino column is
  `extract-numeric-unconstrained`. `varchar` compares byte for byte, as the copy does, and needs
  no declaration; `char(n)` pads with spaces, so it is `extract-collation-unacknowledged`, fixed
  by a cast to `VARCHAR` with `compare="exact"`. `timestamp(p) with time zone` is stored as the
  instant, its zone not kept, and each timestamp and `time(p)` with p past 6 is held to the
  microsecond (`extract-precision-lost` at build; the fix casts to the same type at precision 6,
  `timestamp(6)`, `timestamp(6) with time zone` or `time(6)`, which rounds at the origin).
  Arrays and rows with named fields map member by member; `map`, `varbinary`, `json`, an
  unnamed row field, a row field whose name holds a `"` (which `DESCRIBE OUTPUT`
  writes unescaped) and any type with no DuckDB match are `extract-type-unmapped`
  (`time with time zone`, `interval` and `ipaddress` with a cast to `VARCHAR`). Trino evaluates
  every comparison by its own rules, which a connector must keep when it pushes one down, so a
  column is read as Trino compares it, never as the system behind its catalog does. The build
  reads the rows through the same session, every number as its exact text and every timestamp at
  its full precision (`PARAMETRIC_DATETIME`; Trino otherwise writes them to the millisecond).
  A table is named in at most three parts, `catalog.schema.table`; a fourth is refused
  (`extract-table-unqualified`), its dotted part to be quoted. A Peaka key (an extra credential)
  is sent only over https, and a next page on another origin, or outside the server URL's path,
  is refused whether or not a secret is set.
- **Nested results.** A `nest:` in the target's output is refused (`extract-type-unmapped`).
  An origin column that is an array or a record is copied as a list or a struct, under the rules
  above.
- **Package-file globs.** A file read by a package-relative path may use three glob forms, `*`,
  `**` and `?`, each matched within the package over the package listing, never by the filesystem,
  so a glob reaches no file outside the package. Any other glob syntax (`[…]`, `{…}`) is refused as
  `extract-file-outside-package`.

The `publisher` proxy's describe is answered by its remote: v0
`POST /environments/{environment}/connections/{connection}/extractDescribe` (environment-scoped
only, plus the legacy `/projects/{project}/connections/{connection}/extractDescribe` a proxy's
`connectionUri` reaches), v1 `POST /environments/{environment}/connections/{connection}:describe-extract`.
It takes a query slot (503 when none is free).

- **SQL.** Per dialect:

  | Dialect | Single-statement mechanism | Describe mechanism |
  | --- | --- | --- |
  | Postgres | extended-protocol Parse/Describe, in a READ ONLY transaction | same |
  | MySQL | `multipleStatements: false` | prepared-statement metadata |
  | Snowflake | `MULTI_STATEMENT_COUNT=1` | the driver's describe-only mode |
  | SQL Server | `sp_describe_first_result_set`, which executes nothing: the batch is only analyzed, so no statement in it runs. The route accepts only a batch whose first result set it describes, and refuses one the procedure reports an error for. | `sp_describe_first_result_set` |
  | BigQuery | one query job, refused unless the dry run's `statistics.query.statementType` is `SELECT` (no `SCRIPT`, DML or DDL) | `dryRun` |
  | Trino | `PREPARE` | `DESCRIBE OUTPUT` |
  | Databricks | one statement per request | `DESCRIBE QUERY` |

  On every dialect the route describes exactly one SELECT and executes nothing of the caller's text; the database itself enforces a single statement (on SQL Server, nothing executes) and describes the query without executing it: Postgres by
  extended-protocol Parse/Describe in a READ ONLY transaction; MySQL with `multipleStatements: false`
  and prepared-statement metadata; Snowflake with `MULTI_STATEMENT_COUNT=1` and the driver's
  describe-only mode; SQL Server by `sp_describe_first_result_set`, which executes nothing: the batch is only analyzed, so no statement in it runs, and the route accepts only a batch whose first result set it describes, refusing one the procedure reports an error for. On SQL Server the describe's guarantee is that nothing executes, not a single-statement check: the caller's text is never executed, and the build runs Publisher's own compiled statement separately; BigQuery by one query job, described by `dryRun`, and refused unless the dry run's `statistics.query.statementType` is `SELECT` (a `SCRIPT`, DML or DDL is refused); Trino by a prepared statement and `DESCRIBE OUTPUT`; Databricks by one
  statement per request and `DESCRIBE QUERY`. It runs in a
  read-only session or transaction wherever the dialect offers one. The caller's SQL is never wrapped
  in DDL and never placed in a multi-statement batch; a subquery wrap inside one statement the
  database has verified as single is allowed. A managed connection's catalog
  scope applies as well.
- **Collations.** Postgres's Parse/Describe gives types, not collations. A column that projects a
  table column reads its collation through the RowDescription's table OID and attribute number, from
  `pg_attribute.attcollation`. A computed text column's collation cannot be read without executing,
  so it reads as `unknown`, takes `extract-collation-unacknowledged`'s "could not determine" form,
  and the author declares `compare="exact"`.
- **DuckDB-family origins are refused.** The route refuses a DuckDB, DuckLake or MotherDuck
  connection with a 400 before anything binds, `reason` `EXTRACT_DESCRIBE_ORIGIN_REFUSED`: DuckDB reads a file at
  bind time to learn its columns, so a describe could return what a file holds, and the
  environment's shared DuckDB instance keeps the paths its setup reads allowed and is locked after
  that setup, so the route cannot turn file access off for one describe. The message is
  `<file> reads a file: an extract's origin is never a file read through a publisher proxy` when the SQL's parse finds a file read (`<file>` shown without its userinfo, query or fragment), and otherwise
  `'<connection>' is a <dialect> connection, which can read files when it describes a query: an extract's origin through a publisher proxy is never a DuckDB, DuckLake or MotherDuck connection`. Through the proxy, that 400 maps locally to `extract-origin-unsupported`, which is permanent, never to `extract-origin-unreachable`, so an extract whose proxy reaches a DuckDB-family remote connection is refused. A local DuckDB or DuckLake origin is unchanged.

- **Request** (`ExtractDescribeRequest`): `sql` (required, at most 1,000,000 characters: the extract
  query's SQL as compiled for that connection); `columns` (required, at most 10,000: each `name`,
  and optionally `code`, `projection`, and `aggregate` with `fn` and an `operand`; a projection or an
  operand is used only as `{kind: "table", tablePath, column}` with a name-only `tablePath`, and anything else is dropped, so the column reads as unknown. A projection or an operand is read only when the SQL reads its table: on Postgres when its parts, folded as Postgres folds them (a plain identifier lower-cased, a quoted one as written), equal a table the SQL's parse reads, folded the same way, and a `tablePath` segment that is neither a plain nor a quoted identifier is refused; on BigQuery when the dry run lists its table, a two-part path matching only in the connection's resolved project (none while the project is a `{{projectId}}` placeholder); on any other dialect never); and optionally `target` (the target's
  form), `file`, `exactCompare`, and `timeoutMs` (positive, capped at 120,000).
- **200** (`ExtractDescription`): `columns` (each `name`, `originType`, `duckdbType` when one holds
  it, and `strings`, each a `path`, a `comparison` whose `kind` is `bytewise`, `order`, `equality`
  or `unknown`, an open set, with a `collation` or a `reason`, and `acknowledged`); `findings`
  (`ExtractFinding`, `error` only); and `notices` (each `code`, `extract-collation-order` today,
  `message`, `why`, the target's form and `path`). An origin that cannot be reached, or a describe
  that times out, is the `extract-origin-unreachable` finding inside a 200.
- **Errors:** 400 for a malformed body, refused SQL, or a DuckDB-family connection (`reason`
  `EXTRACT_DESCRIBE_ORIGIN_REFUSED`); 401 (v0); 404 for an
  unknown environment or connection; 413 `PAYLOAD_TOO_LARGE` (v1); 424 when the connection is
  unavailable; 429 (v1); 500; 503 when no query slot is free.
- **The proxy.** A proxy relays only its documented fields, dropping any
  other. It overwrites every relayed finding's and notice's `location` and target form with the
  values it sent, relays `message` and `why` as text only, and accepts a `duckdbType` only when it
  is a type Publisher maps. An unknown finding code, a severity other than `error`, a fix with no
  edit, an unknown edit kind, a `duckdbType` it does not map, or any malformed field makes the
  whole describe `extract-origin-unreachable`, failing closed. A 404 means the remote predates
  extracts; that, any other non-2xx but the `EXTRACT_DESCRIBE_ORIGIN_REFUSED` 400, and a timeout are `extract-origin-unreachable` locally. A
  describe whose request carries no columns fails closed as `extract-origin-unreachable` too (it
  sends none when it could not read the query's shape): the proxy admits no column, finding or
  notice it did not ask about, so it can accept none. That is #2218's limitation today.
  - These rules bind every implementer of the proxy client, a Credible host included.
  - **Transport.** The client sends `POST {connectionUri}/extractDescribe`, its access token as a
    bearer token, and never follows a redirect, which would send the request, and the token,
    elsewhere: a redirect fails as `could not connect to the remote`. It reads the response as it
    streams and abandons it past 4,000,000 bytes (`the remote answered more than it may`).
  - **Bounds.** Every list in the answer holds at most 10,000 entries, or the answer fails closed,
    and every string is cut to 4,000 characters.
  - **Asked columns only.** A described column's name must equal a requested column name. A
    finding's `location.column`, a notice's `path` and a string's `path` must equal a requested
    name or sit under it (`<name>.` or `<name>[`). An edit's `column` must equal a requested name
    exactly. A request with no columns admits none.
  - **Closed cast set.** A `set_query_column` edit's `expression` must be exactly
    `<head>::"<type>"`. The head is the requested column's `code`, or its name when it has no
    code, written as it is when it is a name or a call (`^[A-Za-z_][\w.]*(\([^()]*\))?$`) and as
    `(<code>)` otherwise; never the output name. The type is one of `text`, `float8`, `STRING`, `NUMERIC`, `VARCHAR`, `CHAR`, `numeric(p,s)` and `DECIMAL(p,s)`, with 1 ≤ p ≤ 38 and 0 ≤ s ≤ p (and Snowflake's `NUMBER(p,s)` once its describer registers); `CHAR` and `DECIMAL(p,s)` are MySQL's, whose `CAST` takes neither `text` nor `numeric`. The relay accepts exactly the casts this server's describers write for that finding's family (`castTypes` in `ORIGIN_DESCRIBERS`).
  - **Cast families.** Each cast type is in one family: text (`text`, `STRING`, `VARCHAR`, `CHAR`),
    numeric (`NUMERIC`, `numeric(p,s)`, `DECIMAL(p,s)`, with 1 ≤ p ≤ 38 and 0 ≤ s ≤ p, and Snowflake's `NUMBER(p,s)` once it registers) or float
    (`float8` only). A finding may relay a cast only of a family its code admits, as the client's
    own describe would offer one: `extract-type-unmapped` a text or numeric cast, and `float8`
    only when the relayed column's `originType` is `real` or `float4`;
    `extract-numeric-unconstrained` a numeric cast only; `extract-collation-unacknowledged` a text
    cast only; any other code no `set_query_column` at all. A cast that does not fit fails the
    whole describe as `extract-origin-unreachable`.
  - **Confirmation.** Every relayed fix is `requiresConfirmation: true`, whatever the remote says:
    whether an edit changes answers is the client's call, never the remote's.
  - **Edits and notes.** A `set_column_compare` edit is relayed only under
    `extract-collation-unacknowledged` (`extract-watermark-unsupported` is a load-time check of
    the annotation, which no describe produces, so it never crosses the proxy), and a cast in the
    same fix must be a text cast: `text`, `STRING`, `VARCHAR` or `CHAR`. Every edit's `column` is an asked
    name and the root of the finding's `location.column`, and a fix holds at most one
    `set_query_column`. Every relayed fix's `note`
    is the client's own, and the remote's note is never shown: for a cast with
    `set_column_compare`, `casts to text and declares the column compare="exact": the copy
    compares the stored values exactly, which can answer differently from the origin's
    comparison`; otherwise for `VARCHAR`, `the extract holds the value's text, which a reader
    cannot compare or aggregate as the original type`; for `float8`, `widens to float8: the
    extract holds the double nearest each value, so 0.1 reads 0.10000000149011612`; and by family
    for any other type, text `the extract holds the value's text, not the original type: a reader
    cannot compare or aggregate it as the original type`, numeric `the extract holds the value at
    the cast's precision and scale: digits past the scale are rounded at the origin, and a value
    past the precision cannot be held`. A fix that only declares `compare="exact"` gets the
    client's default compare note, `the stored copy compares the column exactly; a filter, a
    grouping, a join or an access gate over it may answer differently`. Every relayed fix needs
    confirmation. The `float8` gate trusts the remote's `originType` (#2218's L5); the client's
    own note and the forced confirmation cover it.
  - **Fixed messages.** A failure reaches the caller as `<conn> could not describe <q>: ` followed by one of eight fixed messages: `the proxy names no remote connection`, `could not connect to the
    remote`, `the remote did not answer within the describe's timeout`, `the remote answered more
    than it may`, `the remote does not describe extracts (404): it predates extracts`, `the remote refused the extract query (400)`, `the remote answered <status>` and `the remote answered something other than a description`, each `extract-origin-unreachable`. The refused origin, a 400 whose `reason` is `EXTRACT_DESCRIBE_ORIGIN_REFUSED`, is not one the caller sees: the client logs `the remote refused its connection as an origin` and maps it to `extract-origin-unsupported`, its message `<conn> is a <dialect> connection, which an extract
    cannot read from` and its why `a publisher proxy's remote never describes a DuckDB, DuckLake
    or MotherDuck connection: DuckDB reads a file at bind time to learn its columns, so a describe
    could return what a file holds. Retrying fails the same; extract from the data's own
    warehouse, or on the remote itself`. Every other failure maps to `extract-origin-unreachable`.
    The detail (the URL, with its userinfo and query dropped, a status, a body excerpt, a driver's
    text) is logged on the client's server only, never handed on.
  - **The remote's side.** An unreachable origin's finding leaves the remote with one of two fixed
    messages, `the origin refused the extract query's describe or could not be reached; the
    remote's log has the detail` or, for a describe that ran out of time, `the origin did not
    answer within the describe's timeout`; the driver's text goes to the remote's log.

## Rewritten `storage=` declarations

`storage=` on a source (`#(materialize) storage=`, `#@ persist storage=`) is retired. At load each
one is rewritten into a generated extract and a target re-rooted on its copy, so it is never
answered live. The rewrite is never written to disk; a dry run shows it. **In a future release
`storage=` will fail the load**: each `storage-rewritten` warning names the `#(extract)` to write in
its place. On a view or a named query `storage=` already fails the load, as
`materialize-retired-key` or `persist-retired-key`, with the `#(extract)` line to write instead.

- **The target.** `into=` names the managed DuckLake connection over the `storage=` destination's
  catalog, and the name is `<file>__<target>__<4 hex of the model path>`, or `name=`'s leaf when one
  is declared; two that collide fail the load. The plan entry carries `extract.generatedFrom`
  (`modelPath`, `annotation`, and the declaration's target form): its extract query exists in no
  file, and the build runs it from Publisher's compiled model.
- **Which sources convert.** Whether a source is a query is the compiler's answer, by the check
  Malloy's `persist` makes (`isQueryShaped`): its compiled root, through every alias, `extend`,
  `include` and import, is a query or a `.sql()` read. A source written as a query keeps its
  text. Any other such source is copied as a query over the name it starts from, or over its own
  `.sql()` read: `source: b is a extend { … }` reads as `source: b is a -> { select: * } extend
  { … }`, `a include { … }` as `a -> { select: * } include { … }`, and a bare `b is a` as `b is a
  -> { select: * }`. The copy holds the columns `select: *` gives, and `b`'s own extension applies
  over the copy. When `a`'s compiled definition holds anything a copy of its rows cannot carry, `b`
  fails the load (`extract-not-query`, below), whether `b` reads it or not: a measure, a view, a
  join, a dimension read through a join, a `primary_key`, a `timezone:`, an internal or private
  field, a field with a `#(classification)`, or a `#(classification)` or `#(carries)` on `a`
  itself, inherited through `a`'s own chain included. An `include` that leaves such a field out
  does not help: it names a field the copy does not have. A `primary_key` or `timezone:` counts
  only while `b` keeps it. A head of columns only converts. Whether a source converts is always
  the compiler's answer, from its file compiled as written, never decided from its text. A
  declaring file that does not compile as written fails the load (`extract-invalid`, below),
  unless what failed is a schema read at an origin: that is the origin's state. Where the text
  settles the shape, it still decides: a source's own `.sql()` read is a query, and a `.table()`
  root with no name to start from is not one (`extract-not-query`, the load fails, as it would
  with the origin up). Only a source built on a name, whose shape the compiler alone can tell, is
  undecided. Its bound generation keeps serving, warned, only while its decision digest matches
  (below). With none, that extract alone is refused (its readers answer 409 `SOURCE_REFUSED` (its own `extract-*` finding), and
  the package keeps loading): an origin that cannot be reached is `extract-origin-unreachable`, and
  one that answers without what the file reads (a table it does not hold, a copy the file reads
  through `.table()` not built yet), or refuses the connection for its credentials or
  configuration, is `extract-origin-incompatible`, its message naming the read and the file's
  compile errors, an author's own included. That holds only while the extract's columns can still
  be predicted: when its query cannot compile against its origin, the load fails instead
  ([Findings](#findings)). Unreachable is the
  transient-failure verdict of the driver's error code (each attempt's, for an aggregate of
  them), or of its message when it has none: a refused or lost connection, a connect timeout, and
  a schema read whose driver said nothing; a refused login, an unknown database or host, and a
  statement's own timeout are not.
  A source rooted
  on a table (`conn.table('x')`, extended or not, or a source over one at any depth) fails the
  load (`extract-not-query`, below). When `a` is itself a rewritten source, `b`'s extract reads
  `a`'s copy, a chained extract (above): its plan entry depends on `a`'s, its build echoes `a`'s
  generation in `extract.upstreams`, and its `dataAsOf` is `a`'s.
- **The decision digest.** A generated extract's build records, in its generation's snapshot tag
  (`commit_extra_info`), a digest of the text as written, notes included, of its target, every
  definition it reads (imports included), every definition that reads it, and those files'
  compiler flags and model-level gate notes. A generated extract held on its bound generation by
  a finding of its origin's state (an undecided declaration among them) keeps serving only while
  its current digest equals the one that generation recorded; otherwise, an edit to a gate, a
  class or a `#(carries)` that its address does not cover included, it is refused alone (409),
  never served. A generation that records none (built before digests were recorded) never
  matches. While any notebook in the package imports a model, whichever model it imports and
  whether or not its cells declare a gate, **no generated extract in the package** keeps a
  hold: each one a finding would hold is refused alone (409), with a message that says a
  notebook imports a model, since a notebook's cells are not read for the gates they declare.
- **What it infers, each named in the `storage-rewritten` warning.** `compare="exact"` on every
  column that compares case-insensitively at the origin, or whose comparison cannot be read; the
  connection's default project on a BigQuery table that names none (refused when the connection
  names none); and a cast on an unconstrained numeric, at the widest scale read. A hand-written
  `#(extract)` infers none of these: it still requires the declaration.
- **The warning,** one per rewritten declaration, a package load warning in the notice's line form
  (code `storage-rewritten`, severity `warn`): `` <file>:<line>: [storage-rewritten] <source>:
  `storage="<dest>"` is retired: write `#(extract) into="<managed>.<target>" …`. It is served as
  that extract now, so it never answers live and answers only once its extract is built; on a host
  that does not build extracts yet it will not answer. This will fail the load in a future release. ``,
  followed, each part only when it applies, by the columns given `compare="exact"`, the ordering
  that changed, the outputs whose annotations (`#(doc)` and the like) the copy does not carry, and
  what was not applied (`freshness.fallback`, `#@ -persist` on a reader).
- **Classified outputs.** Any target, written as a query or not, whose extract query reads a
  field with a class, by lineage (its own `#(classification)`, or one it is derived from through a
  rename, an expression, a join or a query stage, as the classification report reads it), fails
  the load (`extract-invalid`): its copy holds columns only, so the class would be lost. When its
  query cannot be compiled to check (its origin cannot be read), and its target or anything it
  reads carries a `#(classification)` or `#(carries)` note in its text, it is refused alone,
  whatever generation is bound (`extract-origin-unreachable`): a bound generation may predate the
  note, which its address does not cover.
- **A timezone over the copy.** A source built on the copy (the target's own extension, or a
  reader) that sets `timezone:`, over a truncation the copy holds in the build's zone, is refused
  at query time, as for any extract (`EXTRACT_TIMEZONE_REFUSED`, below), unless the zone it sets
  is the build's own.
- **Failure scope.** A declaration the rewrite cannot convert for what its text says **fails the
  whole package's load**, one `<file>:<line>: [<code>] <message>` line per declaration, each
  naming a fix that edits the source (a generated extract has no text of its own to edit). That
  covers a gate or a given the extract would read; two `storage=` declarations on one definition
  (`#(materialize)` and `#@ persist`); one note over a statement that defines several; a
  definition that cannot be carried, a source rooted on a table, a chained upstream in another
  package, a managed-database origin, a MotherDuck origin, and no managed DuckLake connection over
  the destination. A hand-written `#(extract)` follows the same outcome rule for the findings both
  can raise ([Findings](#findings)).
- **Origin state.** A finding the origin's state raises refuses that extract alone, never the
  package's load: its readers answer 409 `SOURCE_REFUSED` (its own `extract-*` finding), `/status` reports it `refused` with its
  `finding`, and the rest of the package loads and serves. That covers an unmappable column; a
  column that compares punctuation-insensitively (`extract-collation-unsupported`), which no
  inferred `compare=` can acknowledge; and a column given an inferred `compare="exact"` (a
  deny-list term fails open over it) that an access gate or a `where:` reads, on the target (kept
  on the re-root), on any source in the package that reads it through any chain of names and
  imports, or in a model-level gate note of their files (`extract-collation-unacknowledged`): the
  gates and `where:` terms of each such source are resolved through its file compiled as written
  to every field they read and every field those are computed from (a dimension, a rename, a
  join, a query stage), and each named query that reads it is compiled too, its own `where:` and
  stage filters resolved the same way; when any of them cannot be resolved, or a notebook in the
  package imports a model (its cells are not read), every column the rewrite would infer exact is
  refused. An origin that cannot be reached, or that answers without what its query reads, is
  refused alone the same way while the extract's columns can still be predicted; when its query
  cannot compile against its origin, the load fails ([Findings](#findings)).
- **Origin state, with a generation bound.** When the declaration has a generation bound at its
  current address, in the manifest bound at (re)load or, with no manifest, in this server's own
  run store (a standalone run's generation, read before the compile), a finding of its origin's
  state does not refuse it (the same rule a hand-written extract follows, under
  [Findings](#findings)): the extract stays `bound` and keeps serving that generation, with a
  package warning naming the finding. What its next build does depends on the finding. One its load's column prediction makes (from Malloy's own result types, or its incremental settings: `extract-type-unmapped`, `extract-watermark-unsupported`) marks it refused in the build plan, so no build is attempted: a standalone run skips it, and a host's run whose instructions name it is refused when created (400 `build_instructions_invalid`). Any other leaves its build to run, and one whose origin still cannot be reached or described fails. Under a host's run, whose manifest keeps naming that generation, neither changes what serves. A standalone run of every source that does not build it (it skips it, or its build fails) writes a manifest with no entry for the extract, so once that manifest binds it has no generation bound (a run that wrote no entry at all and failed a build fails instead, and the manifest bound before stays): it is refused (409 `SOURCE_REFUSED` (its own `extract-*` finding)) while a load still finds the finding, and awaits its build (409 `SOURCE_REFUSED` (`load-table-unbuilt`)) once a reload no longer does. A standalone run of named sources carries forward the entry of each extract it does not build, so the extract keeps serving that generation (until its `freshness.max=`, if any, passes) unless the run attempts to build it and that build fails.
  Findings from the text alone always fail the load.
- **Rollups.** A rollup (`#(rollup)`) over a rewritten base is refused alone (`rollup-not-built`, reason `extract_reader_stored`, naming both fixes: drop the rollup, or drop `storage=` from the base); the package keeps loading. A
  `#(rollup) storage=` over a base that is not rewritten drops
  `storage=`, with a warning, and becomes a database-tier rollup in the base's warehouse.
- **Stored readers.** A stored table that is not an extract over a rewritten source is refused alone (its own mechanism's `*-not-built` code, reason `extract_reader_stored`); the package keeps loading. A chained `storage=` source is rewritten into an extract built from its
  upstream's copy, so it is not a stored reader.
- **Every key is carried, or dropped with a warning.** The rewrite walks every path the
  declaration's notes write, at any depth, `persist { … }` included, and carries only an
  allow-list: the value of `refresh=`, `watermark=`, `merge_key=`, `lookback=`,
  `freshness.window=` and `freshness.max=`, and each `name="value"` of `query_metadata`
  (`storage=` and `name=` are read for `into=`, and `inline=` fails the load, below). Every other
  path, a key the extract does not read, a sub-key under a carried key (`refresh.extra=`), or a
  carried key with no value (a bare `lookback`), is dropped with a `storage-rewritten-key`
  warning at the line of the note that writes it. A carried path written more than once (inside
  `persist { … }` and beside it, or in two notes) fails the load (`extract-invalid`), naming each
  line.
- **Freshness.** `freshness.window` and `freshness.max` carry over. `freshness.fallback`, and any
  other `freshness.*` key, is dropped with a `storage-rewritten-key` warning, and `#@ -persist` on
  a reader is ignored, with a warning: the reader reads the copy. A `freshness.fallback` other than `live` or `refuse` (the
  retired `fail` included; the retired `stale_ok` reads as `refuse`) is not dropped: it fails the load on the declaration's route
  (`persist-invalid`, `materialize-invalid`) before the rewrite.
- **The keys it carries.** `refresh=`, `watermark=`, `merge_key=` and `lookback=` carry onto the
  extract as written, but for a form the declaration's own route read with one meaning and
  `#(extract)` writes otherwise, which is translated, with a `storage-rewritten-key` warning: a
  `merge_key=` naming one column as a string (`merge_key="id"`, `merge_key=id`, or a name with space
  around it, which the route trimmed) is carried as the one-item list `merge_key=["id"]`. A form
  with more than one reading is never guessed: a `merge_key=` of more than one column (a list, or a
  comma string) and a `lookback=` that is not one duration (`"2 days"`, `"48H"`) fail the load as
  they would on `#(extract)`. Every `lookback=` a source's own route accepted (a whole number and one
  unit) is one `#(extract)` accepts, so none is translated.
- **Query metadata.** A declaration's `query_metadata` properties are carried onto the
  `#(extract)` note as `query_metadata.<name>="…"`, and ride its extract's origin reads as a
  hand-written one's do ([Labelling its origin reads](#labelling-its-origin-reads)). The camelCase
  `queryMetadata` is read as `query_metadata`, with a `storage-rewritten-key` warning; a declaration
  that writes both fails the load (`extract-invalid`). A number, a boolean or a date fails the load as
  `query-metadata-invalid`, as on `#(extract)`. What `#(extract)` cannot read (a value on
  `query_metadata` itself, a nested property, a list, a name that is not plain) is dropped with a
  `storage-rewritten-key` warning.
- **Naming the declaration.** A finding the extract's own rules raise on a rewritten declaration
  (a key it refuses, a `merge_key=` of more than one column) names the declaration as its author
  wrote it, `` `#@ persist storage="<dest>"` on <q> (<file>:<line>) `` or
  `` `#(materialize) storage="<dest>"` on <q> (<file>:<line>) ``, and its load line cites the same
  line: that of the note that writes the key the finding is about (of its `storage=` note when the
  finding is about none), never the source's line, and never the `#(extract)` it was rewritten
  to. A hand-written `#(extract)` keeps `#(extract) on <q>`, and
  keeps failing the load for every one of these keys.
- **Load lines and warnings.** Each finding the rewrite itself raises, as a load line
  `<file>:<line>: [<code>] <message>`, `<q>` the declaration's target and `<dest>` its `storage=`:
  - `extract-destination-unconfigured`, with no managed DuckLake connection over the destination's
    catalog: `<dest> has no managed DuckLake connection over its catalog: add one`; with more than
    one managed connection, or more than one destination, over that catalog and none of the
    destination's name (a managed connection of the destination's name is chosen):
    `<dest> has more than one managed DuckLake connection or storage destination over its catalog
    (connections <names>; destinations <names>): name the managed connection to extract into <dest>`.
  - `extract-invalid`, for `inline=`, which has no extract form and is always refused: `<q>'s
    storage="<dest>" is retired, and its inline= has no extract form: drop inline= and join the
    source to an extract of its own, or drop storage=`; and for a nested result (a `nest:`, or a
    view used as one, in the output), which has no extract form and is always refused: `<q>'s
    storage="<dest>" is retired, and its nested result <field> has no extract form: drop the nest
    from the stored query (store the flat rows, and nest at read), or drop storage=`.
  - `extract-invalid`, for a declaration whose source's own connection is a managed database (a
    `managed` DuckLake connection), outside a chain over the package's own extracts, which is always
    refused: `<q>'s storage="<dest>" is retired, and <conn> is a managed database: drop storage= and
    it builds in <conn> itself`.
  - `extract-not-query`, for a source whose compiled root is a table, directly or through other
    sources: `<q>'s storage="<dest>" is retired, and <q> is not a query: write it as a query, e.g.
    source: <name> is <connection>.table('x') -> { select: id, amount } extend { … }, naming the
    columns it needs (select: * also copies a column an extract cannot hold, such as a GEOGRAPHY),
    or drop storage=`, the
    example's read the root's own (`<connection>.table('<path>')`) when the compile names it. And
    for a source built on a head whose compiled definition holds what a copy of its rows cannot
    carry: `<q>'s storage="<dest>" is retired, and <q> builds on <head>, whose <what> a copy of its
    rows cannot carry: write <q> as a query that selects the columns it needs, then extend it, or
    drop storage=`, where `<what>` names up to three items by kind (`measures (a, b)`, `views (v)`,
    `joins (j)`, `dimensions read through a join (d)`, `primary_key (id)`, `timezone (<zone>)`,
    `internal fields (f)`, `private fields (f)`, `classified fields (f)`, `access annotations
    (#(carries))`), then `and <N> more`.
  - `extract-origin-unreachable` or `extract-origin-incompatible`, each refused alone,
    for a declaration undecided at load, with no generation bound at its address: `<origin>:
    <read error>[; <file> does not compile as written (<errors>)]: whether <q>'s storage="<dest>"
    converts could not be decided at load`. And `extract-origin-unreachable`, refused alone
    whatever is bound, for one whose classes could not be checked: `<q>'s storage="<dest>" is
    retired, and what it reads carries a #(classification) or #(carries) note, which cannot be
    checked against its copy while its query cannot be compiled at its origin: it is refused until
    it can be`.
  - `extract-invalid`, for a target whose copy would drop a field's class: `<q>'s storage="<dest>"
    is retired, and its copy cannot carry the #(classification) of <fields>: a copy holds columns
    only, so drop storage=`.
  - `extract-invalid`, for a declaring file that does not compile as written: `<q>'s
    storage="<dest>" is retired, and <file> does not compile as written (<the compile's first
    error>), so whether <q> is a query cannot be decided: fix the file, or drop storage=`; for two
    `storage=` declarations on one definition: `<q>'s storage="<dest>" is retired, and it declares
    storage= in both #(materialize) and #@ persist: keep one storage= declaration`; and for one note
    over a statement of several definitions: `<q>'s storage="<dest>" is retired, and its note
    covers <names>, defined in one statement: give each its own statement and note, or drop
    storage=`; and for both `query_metadata` and `queryMetadata` on one declaration, at the line
    of the note that writes `queryMetadata`: `<the declaration as written> on <q> (<file>:<line>):
    it declares both query_metadata (line <n>) and queryMetadata (line <n>), so which labels its
    extract's reads carry cannot be decided: keep query_metadata`; and for a carried path written
    more than once, at its second line: `<the declaration as written> on <q> (<file>:<line>): it
    declares <path> more than once (lines <n> and <n> (inside persist { })), so which one its
    extract carries cannot be decided: keep one`.
  - `extract-collation-unacknowledged`, for an inferred-exact column an access gate or a
    given-reading `where:` reads, on the target or on a definition that reads it, which refuses
    the extract alone and is its `finding`'s message rather than a load line: `<q>'s access
    gate, or one on a source that reads it, reads <column>, which compares differently at
    the origin, or whose comparison could not be read: extracted, it compares exactly, so a
    deny-list term over it could fail open. Change <column>'s collation at the origin, keep the gate
    off <column>, or drop storage= from <q>`; when the gates cannot be resolved, `<q>'s access
    gates, or those of a source that reads it, cannot be resolved to the columns they read, and
    <column> may be one of them, which compares differently at the origin, …` with the same rest.
  - Any other describe finding from the text that refuses the extract: the finding's message, then
    `: change <q>'s own query, or drop storage= from it`.
  - `rollup-not-built` (reason `extract_reader_stored`), for a rollup on a rewritten source (refused alone, a warning, not a
    load line): `<q> stores a table over <q>, which reads the extract into <target>: an extract's
    refresh would not rebuild it. Drop the rollup, or drop storage= from <q>`.

  The `storage-rewritten` warning is `` <file>:<line>: [storage-rewritten] <q>: `storage="<dest>"` is
  retired: write `<the #(extract) note>`. It is served as that extract now, so it never answers live
  and answers only once its extract is built; on a host that does not build extracts yet it will
  not answer. This will fail the load in a future release. ``, the note `#(extract) into="<target>"`
  with the declaration's `freshness.window=`, incremental keys and `query_metadata`, then each part that applies,
  in this order: `compare="exact" is inferred on <columns>: each compares case-insensitively at the
  origin, or its comparison could not be read, and the copy compares it exactly.`; `<columns>
  order(s) by code point in the copy, not by the origin's collation.`; per cast `<column> is cast to
  <type>: the origin gives it no fixed scale.`; per BigQuery table `<table> is read in project
  <project>, the connection's default.`; and, per reader, `#@ -persist on <reader> is not applied: <reader>
  reads the copy.` A
  `#(rollup) storage=` over a source that is not rewritten is not an
  extract: its `storage=` is dropped, and it raises `` <file>:<line>: [storage-rewritten] a rollup on
  <source>: `storage="<dest>"` on a rollup is retired and is dropped: the rollup is built in its
  base's own warehouse. Remove it. This will fail the load in a future release. `` Any other key on a `storage=` declaration is
  dropped with a `storage-rewritten-key` warning (above).

  Each key the rewrite translated or dropped is a `storage-rewritten-key` warning (severity
  `warn`), at the line of the note that writes the key: `` <file>:<line>: [storage-rewritten-key]
  <q>: on <the declaration as written>, <change>. `` where `<change>` is one of `merge_key=<as
  written> is carried onto its extract as merge_key=["<name>"], the list form #(extract) takes:
  write it so`; `freshness.fallback="<value>" is dropped: an extract is never answered live, so
  remove it`; `freshness.<key>=<value> is dropped: an extract takes only freshness.window= and
  freshness.max=, so remove it`; `queryMetadata is read as query_metadata, its spelling now, and
  its labels ride its extract's origin reads: write query_metadata`; `<query_metadata as
  written> is dropped: an extract's query metadata holds only name="value" properties, so write
  it as one`; `<query_metadata.<name> as written> is dropped: an extract's query metadata property
  is a plain name (a letter or underscore, then letters, digits and underscores), so rename it`; `<key> is dropped: it has no value, so give it one or remove it`; and, for every
  other path, `<path as written> is dropped: an extract does not read it, so remove it`. A path
  written inside `persist { … }` is shown as `persist.<path>`, and one with sub-keys but no value
  as `<path> { … }`.
  A generated extract on an origin with no describer (every dialect but Postgres, BigQuery,
  Snowflake, DuckDB, SQL Server, MySQL, Databricks, Trino and a `publisher` proxy) fails its load (`extract-origin-unsupported`).
- **Upgrade.** An extract cannot adopt a `storage=` table, so on the release that brings the rewrite
  each rewritten declaration answers 409 `SOURCE_REFUSED` (`load-table-unbuilt`) until its first generation binds. There
  is no pre-build. A host builds each first generation once it plans the new release; a standalone
  server's first run builds them. A standalone configuration with only a storage destination must
  add a managed DuckLake connection over its catalog before it upgrades.

## The table's name

Each extract's content address is `<table>__x<hash>`, where `<table>` is the target's table part,
lower-cased, and each build of it writes a new generation, the table
`<table>__x<hash>__g<generation>`; a refresh binds the new generation, and
no table is refreshed in place. Binding one recompiles nothing: readers compile to the address,
and each statement names the generation bound when it runs. The address is the target's name
lower-cased, so each part of a target matches `^[A-Za-z_][A-Za-z0-9_]*$`: a letter or underscore,
then letters, digits and underscores. The hash covers:

- the extract query's text, and the text of every definition it reads (its upstream sources and
  queries, transitively), as code tokens, so a comment or a moved file changes nothing;
- its `into=` target;
- the environment and the package, so a table is reused only within its own package;
- the dataset identity of each connection it reads (below); for a `.sql()` origin, hand-written or
  generated, its SQL text and the connection's identity, with a warning that a retype upstream of
  the SQL is not seen.

It does not cover the package version (a new version with the same query reuses the table) or the
SQL Malloy emits (an upgrade does not rename it).

A connection's identity is the dataset it reaches, the same fields Credible's connection
fingerprinter reads:

| Connection | Identity |
|---|---|
| Snowflake | account, database, schema |
| BigQuery | the data project: `defaultProjectId`, else the key's `project_id` |
| Postgres | host, port, database (from a connection string, its credentials and parameters dropped) |
| Trino | the coordinator's host, lower-cased, its port (the `server` URL's, else `port`, else its scheme's default) and its path, when it has one (a gateway routing by prefix); its scheme, userinfo and query dropped; catalog, schema |
| Databricks | host, default catalog, default schema (not the HTTP path, which picks compute: a classic cluster that reaches a Hive metastore of its own through `hive_metastore` is named by the workspace host and catalog, not by the cluster); none when it has any `setupSQL` (a `USE` there changes which table an unqualified `.sql()` name reads, and `SET TIME ZONE` or an ANSI-mode setting changes the values a query computes), so an extract that reads it is refused (`extract-connection-identity-incomplete`): set `defaultCatalog` and `defaultSchema` instead |
| MySQL | host, port, database |
| SQL Server | server and port, or instance; database |
| MotherDuck | unsupported (see `extract-origin-unsupported`) |
| DuckLake | data path, metadata schema, the catalog database's host, port and name. DuckLake is an origin only for a chained extract, read from its upstream's copy; the upstream's generation is not in the address (`extract.upstreams` records it) |
| DuckDB | its name, and each attachment's identity in its `attachedDatabases` (an Azure attachment's host, container and path, its SAS dropped); none when it has any `setupSQL`, which is not read for an identity yet, so an extract that reads it is refused (`extract-connection-identity-incomplete`), even when the `setupSQL` is only filler such as `SELECT 1` for a connection that reads files or URLs; read such data through the package's built-in `duckdb` connection, attach it with `attachedDatabases`, or extract from another connection; a file read by a path inside the package root, by that package-relative path and the size and sha256 of each file it matches, read once per package load (immutable within a version, so cached per version; an unversioned package's edited file is read again at its next reload, which watch mode runs on a save, and a build that reads a file edited since the load writes nothing and fails, asking for a reload, since its table's address names the file as the load read it); a file read by URL (a `file://` URL stays refused as an absolute path) as a warehouse table is by its name: a URL that `new URL()` cannot parse, or one with a query string or a fragment, is refused (`extract-origin-unsupported`); an `http` or `https` URL's identity is `new URL(url)` with its username and password cleared, serialized by `toString()`; a URL of any scheme is refused when its text contains whitespace or a control character (`new URL()` drops them, so two keys could collide), or when the text after `scheme://` and any userinfo contains `%` or has a `/`-segment equal to `.` or `..`, never rewritten into another key; a URL of any other scheme is also refused when it carries userinfo (in `abfss://container@account` the userinfo is the container, so it is neither kept nor cleared), and otherwise its identity is `new URL(url).toString()`, which lower-cases the scheme and percent-encodes, since a query can carry a credential (a presigned signature) or name the content (a version), which cannot be told apart: the ETag a build reads is recorded on the build as provenance, never in the address, so a remote update is new data for the next refresh and a load needs no network request |
| `publisher` proxy | the remote's configured base URL, plus the remote environment and connection names, as written in the proxy's connection config (the parts of its `connectionUri`; its `accessToken` never). Read from the config alone, with no network call at load |
| Other | its whole configuration, every secret field dropped |

Never a password, key, token or SAS, so rotating a credential keeps the table. Never the principal
(user, role, service account): **an extract holds what the principal that built it could see**,
and the next build writes what a new principal sees, under the same address; row visibility per
caller is the reader's gates' business. Not compute or billing (a warehouse, a billing project, a
BigQuery location), and not `setupSQL`, which can carry a secret. Pointing a connection at another
host, database or project changes the address, and the next build writes a new one.

A new address starts with no generation. Whatever moved it (an edit to the query or to a
definition it reads, its `into=`, or a connection's dataset), its readers answer 409
`SOURCE_REFUSED` (`load-table-unbuilt`) until a generation of the new address is built and bound: a generation
of the old address is never read in its place. A version that still declares the old query keeps
its own address, and the generation bound there.

## Conformance

The conformance fixture's extract variant
(`packages/server/tests/component/r4/extract_conformance.component.spec.ts`) checks that an
extract answers as its origin does live. Every fixture shape that declares a stored source or view
is rendered as a hand-written `#(extract)`, and the variant's own shapes
(`tests/component/r4/conformance/extract_shapes.ts`) cover type mapping and its refusals,
collations with and without `compare="exact"`, views, named queries and refinements, gates and
givens, incremental generations and chains. Each is built by a standalone run over a managed
DuckLake whose catalog is in Postgres, and each query is compared with the same shape with its
declarations dropped, under each column's declared comparison. Where the contract says the
extract must not answer, the variant checks that it refuses. A known bug is recorded with its
shape, and its test asserts the wrong output it gives today, so it turns red when the bug is fixed.

It runs in CI on a DuckDB and a Postgres origin, in the `Postgres-gated extract conformance` job.
Locally, from `packages/server`, with a throwaway Postgres for the catalog:

```bash
PUBLISHER_TEST_POSTGRES_URL=postgres://… bun test --timeout 600000 \
  tests/component/r4/extract_conformance.component.spec.ts
```

`CONFORMANCE_REPORT=1` prints every case's outcome. `UPDATE_GOLDENS=1` rewrites each unit's
golden (its extract plan and answers) under `tests/goldens/materialization/extract_conformance/`.

**Real warehouses.** BigQuery, Snowflake and SQL Server origins are run by hand. These variables
add a run of the fixture's shapes on that origin, beside the two above (the variant's own shapes
stay on DuckDB and Postgres):

| Variable | |
|---|---|
| `EXTRACT_CONFORMANCE_WAREHOUSE` | `bigquery`, `snowflake` or `sqlserver` |
| `EXTRACT_CONFORMANCE_CONNECTION` | the origin's Publisher connection, as JSON or a path to a JSON file (its `name` is replaced) |
| `EXTRACT_CONFORMANCE_SCHEMA` | the schema (BigQuery: dataset) to create the fixture's tables in |
| `EXTRACT_CONFORMANCE_CREATE_TABLES` | must be `1`: the run creates `xconf_<run>_orders`, `_customers` and `_lines` there, and drops them after |

`PUBLISHER_TEST_POSTGRES_URL` is still needed for the catalog. On a real warehouse, a shape that
the DuckDB or Postgres run expects refused must be refused, with any message. On SQL Server every
text column needs `compare="exact"` (above), so most shapes are refused there by design.

## The contract

Every field, state, code and reason below is emitted by the release that brings extracts. `api-doc.yaml`
(v0) and `api-doc.v1.yaml` declare the same components; only the names of a table and its
destination differ, as everywhere in the two specs (v0 `physicalTableName` and
`destination`, v1 `tableName` and `destinationName`, plus v1's `tableId`). This page and
the specs are the source of truth for these shapes and their wording.

### The build plan

The target's plan entry (v0 `PersistSourcePlan`, v1 `BuildPlanEntry`, whose `mechanism` is
`extract`) carries `extract` (`ExtractPlan`). Its `origin` (v0) or `kind` (v1) names the target's
kind: `query` for a named query, `view` for a view, `persist` for a
query-shaped source.

| Field | | Meaning |
|---|---|---|
| `target` | required | `<connection>.<name>`, as `into=` names it (`credible.orders`) |
| `address` | required | `<table>__x<16 lowercase hex>`, matching `^[a-z0-9_]+__x[0-9a-f]{16}$` ([The table's name](#the-tables-name)). Equal addresses share tables, so a version whose extract is unchanged binds the previous build's table with no build |
| `queryName`, or `sourceName` and `viewName`, or `sourceName` | one form, required | the target: a named query, a view of a source, or a query-shaped source |
| `modelPath` | required | the target's file |
| `generatedFrom` | exactly for a generated extract | the retired `storage=` declaration it was generated from: `modelPath`, `annotation` (`materialize` or `persist`), and its target form |
| `exactCompare` | | the output columns declared `#(column) compare="exact"`; empty when none |

The plan entry's `sourceEntityId` is the extract's `address`, so each manifest entry and each
`failures` entry of an extract is keyed by its address.

Each planned extract is a node of its origin connection's build graph, and its `dependsOn` names
the sources whose tables it reads. Within that graph it sits in a level after every level holding
one of them, so a chained extract over an extract on the same connection follows it; an upstream in
another graph is named in `dependsOn` alone.

A dry-run publish (`POST …/packages?dryRun=true`) answers the plan with the extracts joined, also
for a package whose only stored sources are extracts. Its `materializationSummary`, and a reload's
and `GET …/packages/{packageName}/status`'s, list each extract as an item of `kind` `extract` and
`tier` `extract`: `refused` (`reason` `extract_finding`, its finding in `message`, `serves`
`not_judged`; one whose origin cannot describe what its query reads is included only when its query
cannot compile against that origin and no generation is bound at its address; while its query still
compiles it reads `awaiting_build`, planned for a build once the origin answers), `failed` (this server's last build of it failed), `bound` (`serves` `serves`) while
a generation of it is bound, else `awaiting_build` (`serves` `after_build`: its queries fail 409
`SOURCE_REFUSED` (`load-table-unbuilt`) until a build binds one, and are
never answered live). `bound` means a
generation its readers accept now, by the read path's own check of its manifest entry and its
`freshness.max=` (or twice its window); one past it reads `awaiting_build`, as its readers answer
`SOURCE_REFUSED` with `load-table-expired`. The
state is read from the manifest, not the catalog, so
[`/status`'s `extracts`](#status-extracts-per-version) remains the word on which generation serves. A dry run's
and the served package's `serveVerdicts` also judge each extract its load did not refuse (`tier` `extract`, `origin`
`extract`).

The freshness window is the plan entry's own `freshness` window (v0 `freshness.window`, v1
`freshness.windowSeconds`): a signal that a refresh is due, never a refusal. It is optional and
resolved as a stored table's is: the tag's `freshness.window=`, else `publisher.json`'s
`materialization.freshness.window` (a model file's `## freshness.window` is not read since 0.26.0). The plan entry carries the resolved window, and none when no
layer sets one; an extract with no window anywhere is never late.

> **Planned (freshness design v1).** An extract's window is its tag's, else the package default:
> the model file's layer is no longer read. In windows mode the window is also the cadence: a
> host refreshes the extract before it passes, and open-source Publisher refreshes it on a run. A stored table built on an extract needs a window at least
> as long as the extract's, or the load fails, and it is skipped when the extract's copy has not
> changed. A `freshness.fallback=` on `#(extract)` keeps failing the load. 0.26.0 builds the
> resolution (the model file's layer is not read); the rest is not built; see
> [freshness §3](freshness.md#3-planned-freshness-design-v1).

The max is the plan entry's own too, beside the window rather than in `extract`: v0
`PersistSourcePlan.freshnessMaxSeconds`, v1 `BuildPlanEntry.freshness.maxSeconds` (v1 nests it
in the `freshness` object, as it does `windowSeconds`). It is the declaration's `freshness.max=` in
seconds, optional, and read from the tag only: never inherited from the model file or the
package. The declaration alone decides it, as it does for every stored table: no manifest entry
changes it. Absent, the bound is twice the extract's window; with no window either, the last good
table serves while refreshes fail. Stored tables declare their own `freshness.max` the same way
([materialization](materialization.md#freshness-a-window-and-a-fallback)).

An extract never answers live, so its fallback resolves to `refuse`, fixed: its plan entry, planned
or refused, reads `freshness.fallback: "refuse"`. A `freshness.fallback=` written on `#(extract)` is
refused (`extract-unknown-key`, which fails the load); one inherited from the model file or the
package is ignored.

`neverLive` (an optional boolean on the plan entry and on each `refusedSources[]` entry, v0
and v1, absent meaning false) says a plan entry's table is the only answer its readers get, so a
host never plans or serves it with a live fallback. It is derived from the entry's resolved
`freshness.fallback`, never from its kind: every extract's entry carries it, since an extract
resolves to `refuse`, and so does every stored entry, planned or refused, whose declaration says
`freshness.fallback="refuse"` (since 0.25.0). No entry that falls back live carries it.

### Building a generation

The host chooses each build's generation. An extract's `BuildInstruction` carries
`generation` (an integer of 1 or more): required on every instruction from 0.28.0, an extract's and
a stored table's alike, and written back on the table's manifest entry (see
`BuildInstruction.generation`). Only an extract names its table after its generation; a stored
build still swaps onto its table's stable name. In v0, `extract.generation` (`ExtractInstruction`) is its deprecated alias, read when
`generation` is absent: each use counts as `publisher_deprecated_usage_total{feature="extract_generation"}`,
the server logs a warning once per extract (code `deprecated-extract-generation-alias`), and the run
records it in its `metadata.deprecations`. When both are sent they must be equal, or the request
answers 400. Deprecated in 0.26.0, refusal (400) planned for 0.28.0: send `generation`. The instruction's table name must be, for the plan's `address`, `<address>__g<generation>` for a full generation and `base.entry`'s table (`<address>__g<k>`) for an incremental one, **bare** (written in the destination's
`destinationSchema`, as every storage build's table is), and its destination the storage
destination over the target connection's catalog; otherwise the request answers 400.

Generations are write-once: a build is refused when generation N is already recorded, as a table
or a snapshot, and that source's build fails. The check is made inside the commit, not only before
it: each build of an address, full or incremental, updates the one row of the address's head table, `<address>__head` in the destination schema (`generation`), to its new generation inside its transaction. DuckLake detects conflicts per table, not per row, so each address has its own table: of two builds of one address, whatever tables they write, DuckLake refuses the second commit, and builds of two addresses never refuse each other. Two builds of one generation number, on any tables, therefore never both commit; the loser fails `extract-build-conflict`. The head table is created in its own commit; when two creates race, the loser carries on with the table the winner made. Garbage collection never drops it. Every table a build writes, each generation's and the head table, carries the package's [ownership mark](materialization.md#whose-table-it-is) (`malloy-publisher:table owner=<environment>/<package>`), written in the build's transaction, so the admin API refuses a load or a table `PUT` into one (`409 TABLE_OWNED_ELSEWHERE`). A head table appears in the destination's table listing beside the generation tables, and a host's garbage collection never drops a `*__head` table. A head table that does not hold its one row (written by hand) refuses the next build of its address; with no build of it running, drop it with the admin API's table `DELETE` on an admin-only process (`role: admin`), because a serving process refuses that `DELETE` with `409 SCHEMA_IS_DESTINATION` and the serving drop route answers `404 TABLE_NOT_FOUND` for a table no run record names, and the next build recreates it. Each build tags its commit with its address and generation, and that tagged commit is
the generation's `snapshot` ([Manifest entries](#manifest-entries)). A failed extract build is
reported in the manifest's `failures`. Under a host's run, whose manifest keeps naming the
previous generation, that generation keeps serving; a standalone run's manifest has no entry for
the failed extract, so once the run commits it awaits a build (409 `SOURCE_REFUSED` (`load-table-unbuilt`)). A standalone run in `auto` mode chooses 1 plus the highest generation of the address found in its manifest store, in a listing of the destination schema, or tagged on the address's snapshots in the catalog, whichever is highest, so an unconfirmed generation, or one a crashed run wrote but never recorded, is skipped rather than written again.

**Committed but unconfirmed.** A build whose transaction committed but whose snapshot could not be
confirmed is reported in `failures`, never retryable (`extractFinding.code` `extract-generation-unconfirmed`,
v0 `retryable: false`), its message
`generation <n> of <address> committed, but its snapshot could not be confirmed: build generation
<n+1> next, and never build <n> again`. Generation N may exist, so the host moves on to the next generation rather than retrying it. In `auto` mode the run reports that failure and moves on: the next build is generation N+1, and it is a full generation.

**Retention in `auto` mode.** A standalone run keeps each extract's bound generation and the one
before it, and drops the older generations of the same serving line once nothing names them and the
run that superseded them committed longer ago than the longest a query may run, and never sooner
than an hour (the retention rule under [Manifest entries](#manifest-entries)). Publisher also drops
an auto run's extract tables when their version is archived or deleted and no other run, and no
stored or bound manifest, names them, and it then expires the snapshots
of the generations it dropped, since a drop alone frees no files. Deltas superseded within a
still-loaded version's table are kept.

### Incremental extracts

`#(extract) … refresh="incremental" watermark="<col>" [merge_key=["<col>"]] [lookback="<duration>"]`
builds each refresh as a generation of its own, never an append to one. Its rules are its own, not
a stored table's incremental ones ([docs/materialization.md](materialization.md)): it runs on
every origin, `lookback=` needs no `merge_key=` and takes a number on a number watermark, a NULL
or non-finite watermark is in every delta, and each refresh is a new generation, so a host never
keeps one table name across refreshes as it must for a stored table. `merge_key=` names one
column, as a one-item list or a plain string (`merge_key="<col>"`); a list of more than one column
fails the load (`extract-merge-key-invalid`): compound keys are not supported on extracts yet. Two load refusals are its
own: a `watermark=` or `merge_key=` that is not an output column of the target
(`extract-key-not-output`), and a watermark of a type below (`extract-watermark-unsupported`).

- A **full generation**, `<address>__g<N>`, is the first build, a reseed (`--reseed`, a changed
  address, or in `auto` mode the fallback below), or any build of an extract that is not
  incremental.
- An **incremental generation** is the base generation's table plus one DuckLake snapshot holding
  the delta (a range replace, or for `merge_key=` a `MERGE` by key) in one transaction. Its instruction carries `extract.mode: incremental` and
  `extract.base.generation`; `base` is the generation it extends. Its table is the table of
  `base.entry`, `<address>__g<k>`, where k is the full generation that began the chain, never
  `__g<base.generation>` when the base is itself incremental. It takes the next number of the
  address's one generation sequence.
- **Every generation is read at its snapshot**, a full one included. A full generation's entry
  carries the snapshot that created its table, the tagged commit, just as an incremental's carries
  the snapshot holding its delta. Readers read `<table> AT (VERSION => <snapshot>)`; with an alias
  the clause follows it (`<table> AS a AT (VERSION => <snapshot>)`), or the read is wrapped in a
  subquery, since `<table> AT (…) AS a` does not parse. So each generation stays immutable and the
  bind atomic; binding an older generation rolls back, and rolling back to a full generation never
  reads the deltas committed after it.
- An incremental build always extends the table's head. DuckLake commits land on a table's current
  head, so inside the commit's transaction the build checks that the base table's latest snapshot
  equals `base.entry.extract.snapshot`. A head that is not that snapshot, a base snapshot that does
  not exist on the table, a high-water mark that moved while the delta was read, a delta column
  whose type now differs from the table's (an origin column widened, say, which an insert would
  cast to the table's narrower type), or a failed merge-key check (below) ends the incremental
  build. In
  orchestrated mode the build fails in `failures`, and the host reseeds with a full generation. In `auto` mode Publisher reseeds: the run builds a full generation in the same run instead of failing. That reseed takes the same generation number N the incremental never committed; its entry is a full one, with no `base`, and the run logs a line saying the incremental build fell back to a full one, and why (a head mismatch, a missing base snapshot, a moved mark, a changed column type or a failed merge-key check). No finding code is reported for it. So the next build after a rollback is a full reseed. Two builds of one address never
  both commit ([Building a generation](#building-a-generation)).
- The delta is the rows at or past a mark, less `lookback=`, on every origin: the boundary the
  base generation recorded in its snapshot's tag. Every generation of an incremental extract,
  full or delta, records one as it commits: the newest finite watermark its copy holds, for a `date` or
  `timestamp` watermark among the values at or below a cap on the build's clock, taken when its read
  started (`max(<wm>) FILTER (WHERE <wm> is finite AND <wm> <= <cap>)`), so it is always a value
  the copy holds. A generation an earlier release built recorded none, so its mark is the same
  `max` read `AT (VERSION => <base snapshot>)` among the values at or below the time that snapshot
  was committed; the echoed `watermark` is
  informational and never read. A row stamped exactly at the mark is read again, so one landing
  late at that instant arrives. The read runs through the origin's newest value, with no upper
  bound, so a row stamped in the future is copied at once; it never becomes a mark, so a row
  stamped before it still arrives, and it is read again by each delta until the cap passes it.
  The cap is Publisher's clock in UTC for a `timestamptz` watermark, and twelve hours earlier
  for a zone-less `timestamp` or `date` one, whose source may write any zone's wall time ([the
  cap's clock and zone](materialization.md#incremental-refresh)). The generation's `extract.markRule`
  names the rule that placed the boundary it recorded (`zoned_clock`, `zoneless_clock_minus_12h` or
  `newest_value`); a generation an earlier release built carries none. This is the stored-table range ([Incremental
  refresh](materialization.md#incremental-refresh)).
- **A chained extract builds in full.** A chained extract, or an extract over a stored source,
  declared `refresh="incremental"` builds a new full generation every time, never a delta. A delta
  from its own mark would never see a row its upstream restated, deleted or received late below
  that mark, nor an upstream reseeded, so it would serve wrong answers until rebuilt. In `auto` mode
  it is planned full; an orchestrated incremental instruction for it is built as a full generation
  of the same number instead (`<address>__g<generation>`, its entry with no `base`) rather than
  refused, and the run logs `Extract reads an upstream, so it builds a full generation` with
  reason `chained`. A host always binds the returned entry, not the instruction's
  `physicalTableName`. It costs a full read of the upstream's copy each build. In `auto` mode each
  build writes a new full table, and, as for any full extract, a run that commits and binds keeps
  the generation it bound and the one before it and drops the older generations of its serving
  line (the retention rule under [Manifest entries](#manifest-entries)), so a scheduled chained extract keeps
  about two full copies, not one per run. The upstream generation read is recorded in
  `extract.upstreams` (`target`, `generation`).
- **NULL watermarks.** A row whose watermark is NULL is in every delta. A non-finite value (NaN, `Infinity`, `-Infinity`) is treated like NULL: always in the delta, and never counted toward the high-water mark. A range replace deletes
  `<wm> IS NULL OR <wm> >= <start>` and inserts the rows matching the same predicate from the
  origin; a merge replaces by key as usual. When the base's high-water mark is NULL (every row's
  watermark is NULL), the delta is the whole origin, a range replace deletes every row first, and the entry carries no `extract.watermark`.
- **Watermark types.** A watermark is one of:
  - a `date`, a `timestamp` or a `timestamptz`, with `lookback=` a duration. A `timestamptz`
    bound is always written as an explicit UTC instant literal in each dialect's syntax. A naive
    `timestamp` bound is read in UTC at the origin: the build pins the origin session's time zone
    to UTC, and a naive `timestamp` watermark on a dialect whose session zone Publisher cannot pin refuses the extract at load. On BigQuery a Malloy `timestamp` is a BigQuery `TIMESTAMP`, its bound `TIMESTAMP '…+00'`, and a `DATETIME`, which arrives as `sql native` with rawType `datetime`, takes a `DATETIME '…'` bound; any other BigQuery type is refused by its type;
  - a Malloy `number` column, its bound rendered from the exact text of the value, never through a JavaScript `Number` (Malloy types Postgres `numeric` and a double alike, so the exact text keeps a decimal exact), with `lookback=` a number in the column's own units (`lookback=100`; a number written as a string, `lookback="100"`, fails the load with that rewrite);
  - a string, only when the column is declared `#(column) compare="exact"` and the origin compares it bytewise, so the origin and the copy order it alike, with no `lookback=`. The bound is compared bytewise at the origin: Postgres `COLLATE "C"`, BigQuery and Snowflake `COLLATE(<col>, '')`, DuckDB as it is. On Postgres this holds only when the server's `server_encoding` is UTF8, since only then does `COLLATE "C"` byte order match DuckDB's code-point order; on any other encoding a string watermark refuses the extract at load. On a dialect where Publisher cannot force a bytewise comparison, a string watermark refuses the extract at load.

  Any other type, a `lookback=` that does not fit the watermark's type, a naive `timestamp` on a dialect whose zone cannot be pinned, a string on a dialect whose comparison cannot be made bytewise, and a string on a Postgres server whose `server_encoding` is not UTF8 each refuse the extract at load
  (`extract-watermark-unsupported`, a message variant each).
- **The merge-key check.** With `merge_key=`, the `MERGE` itself checks the staged delta, and
  fails before it writes a row: every key is non-null and unique within the delta. On failure, `auto` mode builds a full
  generation (above); an orchestrated build fails, reported in `failures`, never retryable (`extractFinding.code`
  `extract-merge-key-not-unique` or `extract-merge-key-null`, v0 `retryable: false`),
  and the host reseeds.

The manifest entry carries `extract.snapshot` (required on every generation), `extract.watermark`,
and `extract.upstreams`: for a chained extract each upstream's `kind` `extract`, `target` and
`generation`; for an extract over a stored source each table's `kind` `stored`, `sourceEntityId`,
`physicalTableName` and `generation` (with `builtAt` as provenance). It is due once a newer upstream binds, and its `dataAsOf` is
the oldest of its upstreams'.
`/status` and the path report show `snapshot` beside `generation`. `auto` mode reads its manifest
store's snapshots as well as the table listing, since an incremental generation adds no table.
Write-once holds per generation, as above.

**Starting state.** A build reads where it starts from manifest entries the host passes back as the
build that wrote them reported them (v0 the whole entry; v1 the external-manifest form, read-only
fields left out): an incremental build's instruction carries the base generation's entry in
`extract.base.entry` (the snapshot it extends), and a chained build's carries each upstream
generation's entry in `extract.upstreams`, unless that upstream is built in the same run, whose new
generation it reads instead. They carry a snapshot and a generation, which `referenceManifest` (v0)
and `upstreamTables` (v1) cannot hold, so they are a second way to pass upstreams, for extracts
only.

Each is checked. A 400 (v0 `reason` `BUILD_INSTRUCTIONS_INVALID`; v1 `INVALID_REQUEST`, its
`InvalidRequestDetails` naming the field) answers a `base.entry` whose generation (`generation`, or its deprecated alias `extract.generation`) is not `base.generation`,
whose `extract.address` or `extract.target` is not this version's plan's, whose table name does not
follow the name rule for that generation and its `base`, or whose destination is not the one over
the target's catalog; and an `upstreams` entry whose `extract.target` is not one this extract reads,
whose `extract.address` is not that upstream's plan address in this version, or whose name or
destination breaks the same rules. A `failures` entry answers what only the catalog can tell: a
`base.entry` snapshot that does not exist on that table, and a head that is not that snapshot.

### Manifest entries

The build reports one manifest entry per generation it wrote (v0 `BuildManifest.entries`, v1
`RunManifest.entries`), the ordinary entry plus `extract` (`ExtractManifestFields`). The host
stores it and echoes it unchanged on every manifest it binds that names the generation, a later
version's included, as it does `ledger`.

| Field | | Meaning |
|---|---|---|
| `sourceEntityId` | required | the extract query's plan entry's, which is its `address` |
| `physicalTableName` (v0), `tableName` (v1) | required | for a full generation, the bare `<address>__g<generation>`; for an incremental one, its base's table, `<address>__g<k>`, where k is the full generation that began its chain |
| `destination` (v0), `destinationName` (v1) | required | the storage destination over the target connection's catalog |
| `dataAsOf` | required, for an extract | the extract's age is now minus `dataAsOf`, and `freshness.max` is measured from it. The host echoes it with `extract`, unchanged, an external manifest included (v1's `manifestLocation` file carries both) |
| `extract.target` | required | as `ExtractPlan.target` |
| `extract.address` | required | as `ExtractPlan.address` |
| `generation` | required | as the instruction chose it. Publisher orders nothing by it, so echoing an older generation's entry rolls back to it |
| `extract.generation` | v0 only, deprecated | the same generation, written beside `generation`; read only when the entry has no `generation` (a host that sends only `extract.generation`), counted as `publisher_deprecated_usage_total{feature="extract_generation_entry"}` and logged once per extract (code `deprecated-extract-generation-entry`). An entry whose two differ is refused. Refusing an entry with it alone is planned for 0.28.0: a host sends the entry's generation as top-level `generation` |
| `extract.snapshot` | required | the DuckLake snapshot readers read the generation at: for a full generation the snapshot that created its table, for an incremental one the snapshot holding its delta, either way the commit the build tagged with its address and generation ([Incremental extracts](#incremental-extracts)) |
| `extract.base.generation` | exactly on an incremental generation | the generation it extends, whose table it shares |
| `extract.watermark` | | the high-water mark an incremental extract reached, informational (the next delta starts from the boundary its generation recorded in its snapshot's tag): Publisher's own rendering, echoed unchanged and never parsed by a host |
| `extract.upstreams` | with a chained extract, or one over a stored source | each upstream read: an extract generation (`kind` `extract`) or a stored table (`kind` `stored`) |

The entry carries `dataAsOf` and nothing else about its freshness: the one freshness rule every
kind follows reads the window, the fallback (`refuse`, fixed) and the max from the declaration
alone. A window, fallback or max a host still sends on the entry is ignored, neither obeyed nor
refused. The entry carries no `neverLive` (Publisher derives it from the resolved fallback).
A manifest names at most one generation per target, and a version's manifest may name a generation
built for another version with the same `address`. An entry Publisher cannot accept (an `address`
that is not this version's, an entry with no `snapshot`, a full generation's name that is not
`<address>__g<generation>`, an incremental generation's (one with `base`) that is not
`<address>__g<k>` for a k no greater than `base.generation`, a destination not over the target's
catalog, two entries for one target, an extract entry with no `dataAsOf`, a `dataAsOf` that is not
an ISO 8601 timestamp with a date, a time and a zone, or one more than five minutes ahead of the
server's clock) binds nothing for its target, which reports `awaiting_build` with `problem`; the rest of
the manifest binds as usual.

**Binding checks the echoed snapshot.** The entry's `extract.snapshot` must exist on its table
**and** be tagged with this address and generation. Otherwise the generation is not built here:
the target reports `awaiting_build` with `problem` (or, with an earlier generation bound, keeps serving
it, `problem` saying so), as for a generation not found.

**An empty manifest** (v0 `{"entries": {}}`, v1 an external manifest `[]`) is a valid bind: it
replaces the previous manifest, every target reports `awaiting_build`, and readers answer 409
`SOURCE_REFUSED` (`load-table-unbuilt`). That is how a host unbinds a version's extracts.

**One address per target.** A version declares one extract query per target
(`extract-target-duplicate`), so it plans one `address` per target; a changed query has a new
address only in a new version. Two entries for one target, two generations or two addresses
alike, bind neither: Publisher never picks one.

**`dataAsOf` is an instant.** It is read as RFC 3339 and compared by time, to the millisecond,
never byte for byte, so the same instant echoed at another precision or offset is the same.

**Garbage collection.** A host never drops a `*__head` table, which its listing of the destination shows beside the generation tables. A host may drop `<address>__g<n>` only when no stored manifest bound to a
loaded version names it AND no serving replica's `/status` reports it as an extract's `generation`,
any generation on that table included (an incremental generation shares its base's table). Snapshot expiry is split, since a Publisher server cannot see a host's stored manifests or other replicas. A server spares every tagged snapshot except those of generations it dropped itself (`auto` mode's version reclaim and its superseded-generation reclaim, below). In orchestrated mode the host expires the rest under the rule it applies to table drops: it spares the snapshots stored or bound manifests name and the `snapshot` every serving replica's `/status` reports, and expires an explicit list of the address's other snapshots, never everything older than a cut-off, which would pin expiry for every table on a shared catalog.
Publisher drops an extract's tables only (a) a failed build's tables it created itself, (b) in
`auto` mode, an auto run's tables once their version is archived or deleted and no other run and no
stored or bound manifest names them, and (c) in `auto` mode, the generations a newer run superseded
(the retention rule below); it then expires the snapshots of the generations it dropped.

**Retention in `auto` mode.** Once a standalone run commits and its package binds it, Publisher
keeps, for each extract, the generation that run bound and the one before it (so deleting the newest
run rolls back one generation), and drops every older generation table of the same serving line (the
unversioned slot and the `scope: package` versions share one; a `scope: version` version has its
own). It keeps, whatever their age, a generation that any of these names:

- a committed run off that line: another version's own runs, and any orchestrated run, so a
  generation a host built is never dropped this way;
- an active run, or a loaded copy of any package on this server;
- a registered manifest, loaded or not: every unarchived version's manifest in the environment, a
  host-owned version's included, and every unversioned slot's `manifestLocation`, loaded or not. A
  manifest that cannot be read (a timeout, a server error) drops nothing, a location that holds no
  usable manifest (none there, or not a manifest) names nothing, and nothing is dropped when the registered manifests
  change while they are read. A manifest is judged by its bytes as read before the run lock: one
  rewritten in place at the same location while the reclaim runs is not seen, as with a table drop.
  A host that rewrites a manifest in place, rather than writing a new location and rebinding, owns
  ordering that rewrite against this server's runs.

A table holding a kept generation stays, so an incremental chain's base table stays while any
generation on it is kept, and its superseded deltas keep their snapshots. A generation is dropped
only once the first run that superseded it and that its package bound (a run whose bind failed left
the older generation serving, so it starts no wait) committed longer ago than the longest a query may run,
and never sooner than an hour: the larger of `query.maxTimeoutMs`, `query.timeoutMs` and one hour,
where a 0 (no limit) leaves the hour. With a finite `query.maxTimeoutMs`, a statement that began on
it has ended by then. With `query.maxTimeoutMs` 0, a request may set a longer timeout of its own,
and the hour (or `query.timeoutMs`, if longer) is only a fallback: set `query.maxTimeoutMs` to keep
the guarantee. Each generation dropped logs `Reclaimed a superseded extract generation`; each
generation table dropped counts once in
`publisher_materialization_drop_tables_total{tier="extract",occasion="reclaim"}`, so an incremental
chain whose generations share one table logs each generation and counts one drop. Its snapshots are
then expired, and the files go at the next storage file cleanup, whose cut-off protects a read of a
just-expired snapshot. If expiry fails after the drop, the server logs
`Could not expire dropped extract generations' snapshots` (with the destination) and the snapshots
stay until the next reclaim of that serving line, which expires again the snapshots of superseded
generations whose tables the destination no longer holds (expiry skips any already gone). The file
cleanup keeps tagged snapshots, so their files stay until those snapshots are expired. Rolling back further than one generation, by deleting more runs,
names a generation that may be gone: a loaded copy then keeps serving the newer generation it served
last, while that table exists, and logs that the named one is not in the destination; the next run
builds a new one. A full rebuild of an incremental extract supersedes its whole chain, so the old
chain's table is dropped once its last generation is older than the previous one. A version a host owns, and a slot bound to a host manifest, is never reclaimed this way:
its superseded generations are only logged, for the host to drop. Deleting a run is record-only, and
waits for a reclaim of its serving line in progress, so a rollback deeper than one generation meets
the generations that reclaim decided to keep. The reclaim does not see a manifest that another
version registers (a placement, or a manifest bind) after the reclaim's last check of the registry
and the loaded copies: if that manifest names a generation the reclaim then drops, that version
still loads, its extract reports `awaiting_build`, and its queries answer 409 `SOURCE_REFUSED`
(`load-table-unbuilt`) until a run builds a generation; no query is answered from the dropped table. A host that registers a manifest
naming an older generation of a standalone package does so when no run of that package is
committing. Every other generation,
including one a host instructed and never bound, is the host's to drop, under the rule above. In
v1, drop it with `drop-table`, which refuses `TABLE_IN_USE` while a run, a loaded copy, or a registered version's manifest (loaded or not) still names
it. In v0, drop it with `drop-storage-materialized-table` (`DELETE
/environments/{environmentName}/packages/{packageName}/storageDestinations/{destinationName}/materializedTables/{tableName}`),
which checks this package's run records and this server's loaded copies: it refuses `TABLE_IN_USE` while a run of a loaded (not archived or deleted) version names the table, so the runs of archived versions in an incremental chain do not block a drop, while a loaded copy here binds it, a bound extract generation on that table included, while a registered, unarchived version here (loaded or not) would serve as its newest run a run that names it (a `scope: package` version reads an archived version's runs), or (from 0.26.0) while the build manifest a registered, unarchived version here, or an unversioned package's `publisher.json` `manifestLocation`, binds names a generation on it, loaded or not, as the manifest's bytes read at the drop (a manifest it cannot read refuses too; bytes rewritten at the same location during the drop are judged as read before its locks). So archive, delete or rebind a version before dropping its generations. A version unarchived before its archive's reclaim has run keeps its runs, so the unarchive first checks each generation they name: one the check finds the host dropped meanwhile is not built here, and the extract answers 409 `SOURCE_REFUSED` (`load-table-unbuilt`) until a build binds a new one. The check is best effort: a generation it cannot read (the destination unreachable, a catalog that may hide tables, or a check that times out) is left as recorded, and the unarchive still succeeds. The host still checks the other replicas' `/status` itself, and drops the table before deleting the last run record that names it: with none, the route answers 404 `TABLE_NOT_FOUND`. Until a release serves that route, a v0 host applies the rule above itself (no
stored manifest bound to a loaded version names the generation, and no serving replica reports it),
then drops it through the admin API's catalog route (`DELETE
/catalogs/{catalog}/schemas/{schema}/tables/{table}`), which checks nothing. From 0.26.0 that admin route
refuses a table in a destination's build schema (`409 SCHEMA_IS_DESTINATION`), and from 0.27.3 in a schema one of an
environment's syncs lands in, while an environment on that server holds the destination or the sync, so a 0.26.0 host uses
`drop-storage-materialized-table`.

### `/status`: extracts per version

Each loaded version that declares extracts reports one `ExtractStatus` per target. In v0 it is the
`GET /status` entry's `extracts` (`PackageStatusEntryFields.extracts`), and since 0.25.0 each extract
its load did not refuse also has a row in the package's `serveVerdicts`, beside its stored tables
(`tier` `extract`, `serves` or `awaiting_build`). In v1 there is one list, `VersionStatus.serveVerdicts`,
a row per planned table of every kind, and each extract's row carries its `ExtractStatus` as
`extract`. The v0 `extracts` list, and the extract rows, are absent on a version that declares no
extract. `serveVerdicts` is present on a loaded version that plans a table, one with no extracts
included, and absent on one not loaded or whose load failed on a declaration finding (`loadErrors`
names it).

**Publisher is one replica and reports only its own state.** The control plane aggregates. Its
activation gate, which waits for an extract to be built AND bound on every serving replica, holds
until each serving replica reports, for each of the version's targets, `state: bound` with
`generation` equal to the generation the host built (so `manifestGeneration` equals
`generation`), AND the version's bound-manifest digest (v0 `boundManifestDigest`, v1
`manifestBinding.digest`) equals the sha256 of the bytes the host wrote. The bound URI alone is not
sufficient: a host that rewrites one URI in place cannot tell two builds apart by it.

| Field | | Meaning |
|---|---|---|
| `target`, the target's form (`queryName`, or `sourceName` and `viewName`, or `sourceName`), `modelPath`, `address` | required | as on `ExtractPlan` |
| `state` | required | `bound`, `awaiting_build`, `refused`, `expired` or `catalog_unreadable` (below). An open set: read an unknown value as "not serving" |
| `physicalTableName` / `tableName`, `destination` / `destinationName`, `generation`, `dataAsOf` (v1 also `tableId`) | while a generation is bound (`bound`, `expired`) | the table readers compile to here, its generation and its entry's `dataAsOf` |
| `snapshot` | while a generation is bound | the DuckLake snapshot readers read it at, for every generation, full or incremental |
| `manifestGeneration` | | the generation the bound manifest names for the target; absent when none does |
| `freshnessMaxSeconds`, `expiresAt` | when the declaration has a max | the max, and `dataAsOf` plus the max |
| `finding` | when `refused`, and on a `bound` extract kept serving past an origin-state finding | the `ExtractFinding` |
| `findings` | with `finding` | every finding of its kind, `finding` first: one per column an origin's describe or Malloy's types cannot copy exactly, each with its own `fix`, so an author fixes them in one publish |
| `problem` | | for a person: why the manifest's entry was not accepted, or that the generation it names was not found in the destination |

| `state` | Readers get |
|---|---|
| `bound` | answers from the bound table. A replica that has not yet found a newer generation the manifest names keeps serving the one it has (`manifestGeneration` ahead of `generation`, `problem` saying so) |
| `awaiting_build` | 409 `SOURCE_REFUSED` (`load-table-unbuilt`): a replica whose cached statuses were read under different bound entries (it reports `manifestGeneration` from its bound entries and the `problem` `the bound manifest names generation <n>, not yet verified on this replica`), no generation named, or the named one not found here (its snapshot missing, or not tagged with its address and generation) with none bound before, or the entry not accepted |
| `refused` | 409 `SOURCE_REFUSED` (its own `extract-*` finding): refused at load by a finding. The file's other sources still serve. Only a finding from the origin's state (`extract-origin-unreachable`, `extract-origin-incompatible`, `extract-type-unmapped`, `extract-numeric-unconstrained`, `extract-collation-unacknowledged`, `extract-collation-unsupported` and `extract-watermark-unsupported`), on an extract with a generation bound at its current address in the manifest bound at (re)load, does not refuse it: it stays `bound` and keeps serving that generation, with `finding` set and a package warning naming it; it is a `refusedSources` entry only when its column prediction refused it, since the build plan then never builds it. What its next build does depends on the finding. One its load's column prediction makes (from Malloy's own result types, or its incremental settings: `extract-type-unmapped`, `extract-watermark-unsupported`) marks it refused in the build plan, so no build is attempted: a standalone run skips it, and a host's run whose instructions name it is refused when created (400 `build_instructions_invalid`). Any other leaves its build to run, and one whose origin still cannot be reached or described fails. Under a host's run, whose manifest keeps naming that generation, neither changes what serves. A standalone run of every source that does not build it (it skips it, or its build fails) writes a manifest with no entry for the extract, so once that manifest binds it has no generation bound (a run that wrote no entry at all and failed a build fails instead, and the manifest bound before stays): it is refused (409 `SOURCE_REFUSED` (its own `extract-*` finding)) while a load still finds the finding, and awaits its build (409 `SOURCE_REFUSED` (`load-table-unbuilt`)) once a reload no longer does. A standalone run of named sources carries forward the entry of each extract it does not build, so the extract keeps serving that generation (until its `freshness.max=`, if any, passes) unless the run attempts to build it and that build fails. Any other finding refuses the extract whatever is bound |
| `expired` | 409 `SOURCE_REFUSED` with `load-table-expired`: the bound generation is past its freshness bound (`dataAsOf` plus its `freshness.max`, or twice its declared window). It answers again once a newer generation binds. |
| `catalog_unreadable` | 503 `EXTRACT_CATALOG_UNREADABLE` with `Retry-After: 5`, to retry: the destination's catalog could not be read here (a metadata read failed) and no generation was served here before; `problem` names the error. What the catalog holds is not known, so it is never reported as unbuilt. A target that served a generation here before stays `bound` to it while the catalog cannot be read, with `problem` saying so |

There is no separate "not bound on this replica" state or error: a lagging replica serves its
previous table, one with none answers `SOURCE_REFUSED` with `finding.code` `load-table-unbuilt`
and an `extract` object, and the
router retries once elsewhere ([Retries](#the-extract_-errors)).

### Findings

There are two classes, and only refusals are `ExtractFinding` objects.

Every `ExtractFinding` about a declared extract (a plan's `refusedSources` entry, a run's
`SourceFailure`, the extract's `/status`) carries `into`, the target its `into=` names, as
`{connection, table}`, the table as written. A describe request's findings name no declared target
and carry none. A load's declaration findings (`extractFindings`) carry the same `into` whenever
the declaration's `into=` parsed; one whose `into=` does not parse (`extract-into-invalid`), or a
note the scan cannot read as a declaration, carries none.

**Declaration findings fail the load** of the package. They are never `ExtractFinding`s: each is
reported as a line `<file>:<line>: [<code>] <message>`, with a 1-based line, under "The
package's #(extract) declarations cannot be bound:", in the package's load error, and the same
findings are listed structured, in that order, as `extractFindings` (each an
`ExtractDeclarationFinding`: `code`, `modelPath`, `line`, `message`, and `connection` where the
finding names one) on the 400 that refuses the publish, its dry run or a reload, and on the
package's `/status` `loadErrors` entry. On `extract-destination-unconfigured`, `connection` is the
connection the `into=` names. The fix is the edit the message names. A finding's `detail` (an `ExtractFinding`'s on `/status`, an
`ExtractDeclarationFinding`'s on a refusal or in `loadErrors`) is **operator-facing, not for end
users**: it may hold the SQL Publisher sent to the warehouse, with its literals and physical table
and schema names, and the warehouse's error. Credentials (and, in an `ExtractFinding`, storage URLs)
are redacted; nothing else is. Publisher does not decide who reads a refusal or `/status`: the
gateway in front of it does, as for every other route. `<q>` is the target, rendered `q` for a named query, `s.v` for a view,
and `s` for a query-shaped source; `<target>` is the `into=` value.

| Code | Class | Message |
|---|---|---|
| `extract-not-query` | declaration | `#(extract) on source <name>: an extract annotates a query-shaped target (a named query, a view, or a source written as a query, as source: <name> is … -> { select: … }), never a table-shaped source` |
| `extract-unparseable` | declaration | `#(extract) on <q>: the payload does not parse (<the parser's message>), so none of its keys can be read: fix its syntax, as #(extract) into="credible.orders"`, on the note's own line; its other keys are not checked |
| `extract-invalid` | declaration | `#(extract) on <q>: freshness.window has a freshness.window= that is not a positive duration: write a whole number greater than zero and one unit (s, m, h, d or w), such as freshness.window="24h"`; the same for `freshness.max`, with every `freshness.window` read as `freshness.max`; `#(extract) on <q>: freshness.max= is shorter than its freshness window (<window>): an extract would fail before it is ever stale`, checked against its own tag's window (against the package default window it fails the load from 0.28.0, as `freshness-max-below-window`, below; it warned on 0.26.x and 0.27.x); ``#(extract) on <q>: `query_metadata` takes properties, as `query_metadata.<name>="…"` ``, the problem `#(materialize)` reports (a property that is not a plain name with a string value is `query-metadata-invalid`); `#(extract) <where> is not read: an extract annotates a named query, a view, or a source written as a query (source: s is … -> { … }), so move it onto one`, for a note no definition carries, `<where>` being `on a run: statement`, `on an import`, `on a join`, `on a field` (a source's dimension or measure), `on a query stage`, `on a view inside a query`, `on a view inside a join` (a view of a join's own source, which no extract targets), `on the model` or `where no definition carries it`; a file that does not parse gets none, its compile reporting why |
| `freshness-max-below-window` | declaration | `#(extract) on <q>: freshness.max="<max>" is shorter than the package default window (freshness.window="<window>") in publisher.json it takes: the extract would fail before it is ever stale. Raise its freshness.max to at least <window>`, for a `freshness.max` with no window of its own under a longer package default; from 0.28.0 (a warning on 0.26.x and 0.27.x) |
| `extract-unknown-key` | declaration | `#(extract) on <q>: <k>= is not read on #(extract), which takes into=, freshness.window=, freshness.max=, refresh=, watermark=, merge_key=, lookback= and query_metadata.<name>=`; `#(extract) on <q>: freshness.<k>= is not read on #(extract): an extract is never answered live, so it takes only freshness.window= and freshness.max=`; `#(extract) on <q>: <key>.<k>= is not read on #(extract): <key>= takes one value, not keys of its own`, for a key written under `into=`, `refresh=`, `watermark=`, `merge_key=`, `lookback=`, `freshness.window=` or `freshness.max=` |
| `extract-merge-key-invalid` | declaration | `merge_key= names one output column: compound keys are not supported on extracts yet, so write one, as merge_key=["order_id"]`, for a `merge_key=` list of more than one column |
| `extract-into-invalid` | declaration | `#(extract) on <q>: into= must name a managed database's connection and a table on it, each a letter or underscore followed by letters, digits and underscores, as into="credible.orders"`: a connection that is not a managed database, or a name that is not two identifiers |
| `extract-target-duplicate` | declaration | `<q> extracts into <target>, as <other q> (<other file>)[, …] does: give each extract its own into= target`. Targets compare case-insensitively, since the address lower-cases `<name>`: `credible.Orders` and `credible.orders` collide |
| `extract-refined` | declaration | `<name> refines <target>, an extract's target, and does not compile against its stored copy: <what it needs>`; for a view on the target's source, `<name> refines or nests <view>, an extract's target, so it would run <view> live: query it as run: <source> -> <view>, or read the extract through its target's .table()` |
| `extract-and-stored` | declaration | `<q> declares both #(extract) and <#(materialize) or #@ persist>: an extract is a copy that replaces its origin, and <the annotation> stores a table in the source's own database, so keep one`, for a definition whose own notes carry `#(extract)` and `#(materialize)`, or `#(extract)` and a `#@` note writing `persist`; and, `<the annotation>` being `#(rollup)`, for one that carries `#(extract)` and a field inside it carries `#(rollup)` |
| `extract-in-notebook` | declaration | `#(extract) is declared in a notebook, where it is never bound: declare it in a .malloy file` |
| `extract-destination-unconfigured` | declaration | `<declared>: <name> is not a connection this environment configures (it may still be being created): configure the managed database <name>, or name one this environment has in into=`, when the environment has no connection `<name>`; `<declared>: no storage destination builds extracts for <name>: configure one over its catalog whose destinationSchema is not main or a schema <name> reads` (`<declared>` is the `into=` target as declared, `<name>` its connection); for a rewritten `storage=` declaration, `<dest> has no managed DuckLake connection over its catalog: add one`, or, with more than one candidate and none of the destination's name, `<dest> has more than one managed DuckLake connection or storage destination over its catalog (connections <names>; destinations <names>): name the managed connection to extract into <dest>` |
| `extract-origin-unconfigured` | declaration | `<q> reads <c>, which is not a connection this environment configures: configure <c>, or read the extract's origin through one that is`, on the declaration's line. An origin the environment configures but cannot reach is `extract-origin-unreachable`, which never fails the load |

**The outcome rule.** Every finding is decided at load, the same way on a standalone server (whose
bound generations are its own run store's) and a host (whose are its manifest's), for a
hand-written extract and a generated one alike:

| Finding | No generation bound | A generation bound at its address |
|---|---|---|
| the author's text or the configuration: `extract-caller-dependent`, `extract-key-not-output`, `extract-table-unqualified`, `extract-file-outside-package`, `extract-connection-identity-incomplete`, `extract-origin-unsupported`, and every declaration finding (`extract-not-query`, `extract-invalid`, `extract-destination-unconfigured`, `extract-origin-unconfigured`, `extract-into-invalid`, `extract-unknown-key`, `extract-refined`, `extract-refinement-filters-output`, `extract-target-duplicate`, `extract-in-notebook`, `extract-and-stored`, `extract-unparseable`) | the package's load fails | the package's load fails |
| the origin's state: `extract-origin-unreachable`, `extract-origin-incompatible`, `extract-type-unmapped`, `extract-numeric-unconstrained`, `extract-collation-unacknowledged`, `extract-collation-unsupported`, `extract-watermark-unsupported` | that extract alone is refused: its readers fail `SOURCE_REFUSED` (its own `extract-*` finding), `/status` reports it `refused` with its `finding`, and the rest of the package serves | it holds: it stays `bound` and keeps serving that generation, with `finding` set and a package warning naming the finding. What its next build does depends on the finding. One its load's column prediction makes (from Malloy's own result types, or its incremental settings: `extract-type-unmapped`, `extract-watermark-unsupported`) marks it refused in the build plan, so no build is attempted: a standalone run skips it, and a host's run whose instructions name it is refused when created (400 `build_instructions_invalid`). Any other leaves its build to run, and one whose origin still cannot be reached or described fails. Under a host's run, whose manifest keeps naming that generation, neither changes what serves. A standalone run of every source that does not build it (it skips it, or its build fails) writes a manifest with no entry for the extract, so once that manifest binds it has no generation bound (a run that wrote no entry at all and failed a build fails instead, and the manifest bound before stays): it is refused (409 `SOURCE_REFUSED` (its own `extract-*` finding)) while a load still finds the finding, and awaits its build (409 `SOURCE_REFUSED` (`load-table-unbuilt`)) once a reload no longer does. A standalone run of named sources carries forward the entry of each extract it does not build, so the extract keeps serving that generation (until its `freshness.max=`, if any, passes) unless the run attempts to build it and that build fails |
| `extract-upstream-refused` | that extract alone is refused, as above | that extract alone is refused: it reads a stored table the build plan refused, and is never built from the origin's raw rows |

**A query that cannot compile against its origin is refused alone too.** An origin-state finding
refuses only its extract while the extract's columns can still be predicted: its query compiles,
so its readers compile against stand-in columns and fail `409 SOURCE_REFUSED` (with the
extract's own finding code) when they run. When
the query cannot compile against its origin (a table it reads is missing, or a column it selects)
and no generation is bound at its address, there is nothing to predict its columns from, so its
readers compile against one stand-in column, `extract_refused` (a nullable string; it is listed
among the reading source's fields in the model's info and in `get_context` while the extract is
refused, and goes once a load describes it: ignore it), so the declaring file still compiles,
the file's other extracts publish and serve, and each query that reads this one and compiles
against the stand-in (`run: gone -> { aggregate: n is count() }`; one that names a column of the
extract, `select: id`, fails its own compile first) fails 409 `SOURCE_REFUSED` with its finding in
full,
`<target>: extract-origin-incompatible: <origin> could not describe <q>: <the warehouse's error>`,
as `credible.orders: extract-origin-incompatible: pg could not describe orders: … no_such_table
…`. This is an interim isolation: a definition that names one of that extract's own columns (a
source over it with `dimension: big is amount > 100`, a query with `select: id`) does not compile
against the stand-in, so a file holding one still fails the load or publish with that compile error,
a 424. Isolating each such definition, so it alone is refused, is the inputs design's refusal
provider and load surfaces ([inputs.md](inputs.md), I7 and I9). Create the table, or fix the query,
then reload the package; a published version, which a reload answers unchanged, ships the fix as a
new version: bump `version` in its `publisher.json` and publish it.

An extract refused alone by a finding about what its origin holds (every origin-state code but
`extract-origin-unreachable` and `extract-origin-incompatible`) carries that finding as its plan
entry's `refusal`, so no build runs it until a load no longer finds it. That refusal stays until
the package loads again, even after the origin is fixed (a column retyped or recollated by its
DBA): reload the package (`reload_package`, or `GET …/packages/<pkg>?reload=true`) once the origin
holds what the extract needs (a published version, which a reload answers unchanged, loads again
when the server restarts). One whose origin could not be described, unreachable or incompatible,
does not wait for a reload while its query still compiles: it is built once the origin answers.
One whose query cannot compile against its origin either (a table or column it reads is missing,
above) has nothing a build could run, so with no generation bound its plan entry carries that
finding as its `refusal`: it is a `refusedSources` entry, warns `extract-refused`, and is a
`refused` summary item, until a load compiles it.

**Each extract refused at load is a package warning.** An extract whose plan entry carries a
`refusal` (refused alone by its origin's state, its describe, or an upstream the plan refused) is
also listed in the package's `warnings`, which a publish, its dry run and a reload answer with:
code `extract-refused`, severity `warn`, `model` its file, `subject` its query (a view as `s.v`),
`reason` the refusal's code in snake_case (`extract_type_unmapped`), and the message
`<file>:<line>: [extract-refused] <q> (into="<target>") is refused at load: <code>: <message>`,
whose message names the column and its type when one is the cause (`orders.geo is GEOGRAPHY on
bq; no DuckDB type holds it exactly`). An extract with a generation bound warns `extract-refused`
in two cases. When its column prediction refused it (`extract-type-unmapped`,
`extract-watermark-unsupported`), its plan entry carries the `refusal`, so its next build is refused,
while the bound generation keeps serving, beside the warning naming its finding. When the build plan
refused a stored table it reads (`reason` `extract_upstream_refused`), it is refused whatever is
bound: its bound generation does not keep serving, and its readers fail `SOURCE_REFUSED`
with its own `extract-*` finding. Any other
origin finding on a bound extract holds: its plan carries no `refusal` and it gets no
`extract-refused` warning, only the one naming its finding.

An extract's address is computed from its text and its connections' dataset identities, and a
connection's dataset identity is read from the environment's configuration of it, never from the
connection opened or from an answer of its origin. So an origin that is down still leaves the
extract its address: a lookup of the connection that fails, a DuckDB connection whose `ATTACH` of
a remote database fails, or an origin that refuses every read. On any load, a server's first
after a restart included, and on a running server alike, a generation bound there holds, as
above; with nothing bound, that extract alone is refused and the load succeeds, while its columns
can still be predicted (below). A generated
extract's hold also needs its decision digest to match. Two cases give no address:

- a connection the environment's configuration does not have: `extract-origin-unconfigured`, a
  declaration finding, which fails the load whatever is bound. Only a connection removed from the
  configuration after the load leaves that extract refused alone (`extract-origin-unreachable`, 409
  `SOURCE_REFUSED` (its own `extract-*` finding)), until the next load fails;
- a configuration that does not say which dataset it reaches (`extract-connection-identity-incomplete`):
  an author's or configuration's finding, which fails the load.

The package's sandbox (`duckdb`), which the environment's configuration does not list, has no
configured dataset either way, so its identity does not depend on opening it.

A compile check (`compile_model`, or a what-if compile of edited text) describes only the extracts
its text adds or changes, all at once, and waits on each origin at most 5 seconds, past which that
extract is reported as `extract-origin-unreachable` for the check. Every extract the text leaves as
the load read it reuses the load's describe, so its origin is not asked again.

A load that fails names each finding as a `<file>:<line>: [<code>] <message>` line, under "The
package's #(extract) declarations cannot be bound:". A held extract is a `refusedSources` entry only when its
column prediction refused it, since the build plan then never builds it. Every code is in exactly one row: none is decided by default. Every extract, hand-written or generated,
reads its origin's types and collations at load (its describe), as well as at each build: a new
hand-written extract over a case-insensitive column, or a numeric with no precision, is refused
alone until its query or its `#(column) compare=` acknowledges it, and one an origin's change
breaks after it was built holds its bound generation. A chained extract, read from another
extract's copy, is not described. Each finding is an `ExtractFinding`
(`ExtractFindingCode`): `code`, `severity`, `location`
(file, a 0-based `line`, the target's form as on `ExtractPlan`, column; model names only, never a
physical table), `message`, `why`
and `fix`. `fix` lists alternatives, first preferred, each an ordered list of edits:
`set_query_column` sets an output column of the target to an expression, and `set_column_compare`
sets `#(column) compare=` on an output column (`value` `"exact"` today, always
`requiresConfirmation`). Each edit names its target as `ExtractPlan` does. Edit kinds and values
are open sets: a client ignores a fix with an edit it does not know. Every fix makes at least one edit (`edits` has `minItems: 1`): advice
that would be only a note is not a fix, so a finding with no edit to offer carries `fix: []` and puts
that advice in its `why` or `message`. An alternative that changes answers has
`requiresConfirmation: true`; an agent applies only unflagged ones and asks about the rest.

`<path>` is the output column or a path into it, prefixed `<q>.`; `<conn>` is the connection read.

| Code | Class | Message | Why | Fix |
|---|---|---|---|---|
| `extract-table-unqualified` | refusal | `<q> reads <table> on <conn> without naming its <part>: an extract's table name hashes the dataset <conn> reaches, never a default schema or search path, so name the table in full, as <conn>.table('<qualified>')`. A hand-written extract names every part itself. A rewritten `storage=` declaration fills only a BigQuery table's missing project, from the connection's data project (`defaultProjectId`, else its key's `project_id`), named in its `storage-rewritten` warning; any other missing part fails its load (`<part>` depends on the dialect: `schema` on Postgres, `project` on BigQuery, `database and schema` on Snowflake and SQL Server (where `dbo` is never assumed), `database` on MySQL, `catalog and schema` on Trino and Databricks). A SQL Server four-part name reads through a linked server, which the connection's identity does not cover, and is refused too: `<q> reads <path> on <conn> through the linked server <server>: an extract's table name hashes the dataset <conn> reaches, which does not cover another server, so read the table through a connection to that server, as <connection>.table('<database>.<schema>.<table>')`. A file is read by a path inside the package root or by a URL; a path that escapes the root, or an absolute local path, is `extract-file-outside-package` | `an extract that read whatever a session default points at could change its rows with no change to its name` | none |
| `extract-file-outside-package` | refusal | `<q> reads the file <path> on <conn>, outside the package: an extract reads a file by a path inside the package or by a URL` | `an extract's table name hashes a file by its path in the package and its content, which a file outside the package does not have: the same path can hold other data on another server, or tomorrow` | none |
| `extract-connection-identity-incomplete` | refusal | `<q> reads <conn>, whose configuration does not say which dataset it reaches (<missing fields>): an extract's table name hashes that, so set <missing fields> on <conn>` (`<missing fields>` lists the identity fields of [The table's name](#the-tables-name) the connection lacks, by kind: DuckLake without a Postgres catalog names `catalog.postgresConnection`; a connection that does not resolve gives `a configuration (it does not resolve)`). A DuckDB connection with any `setupSQL` (a comment or filler such as `SELECT 1` counts; only blank text does not) gets `<q> reads <conn>, whose setupSQL is not read for an extract's identity yet: an extract cannot read a DuckDB connection that has setupSQL, even setupSQL kept only as filler; read the data through the package's built-in duckdb connection, or attach it with attachedDatabases, or extract from another connection`. A Databricks connection with any `setupSQL` gets `<q> reads <conn>, whose setupSQL is not read for an extract's identity yet: an extract cannot read a Databricks connection that has setupSQL, since a statement in it can change what a query reads with no change to the extract's table name (a USE moves an unqualified name to another table; SET TIME ZONE or an ANSI-mode setting changes the values a query computes); set defaultCatalog and defaultSchema instead, or extract from a connection without setupSQL` | `two different datasets would share one extract's table` | none |
| `extract-type-unmapped` | refusal | `<path> is <origin type> on <conn>; no DuckDB type holds it exactly` | `an extract must hold every value exactly` (a member under an array, a `<path>` containing `[]`: `an extract must hold every value exactly; no edit can cast a member inside an array: cast it in the origin's SQL (<cast>), or leave <column> out of the query`, then the cast's own note when it has one, as `; rounds to 9 decimal places at the origin`) | a cast of the column, `requiresConfirmation` when it changes values; none when no cast is known, and none (`fix: []`) for a member under an array |
| `extract-numeric-unconstrained` | refusal | `<path> is <reason> on <conn>; no DECIMAL of a fixed scale is sure to hold it` | `an extract stores a numeric as a DECIMAL of fixed precision and scale, which the origin does not give this column` | a cast to a fixed DECIMAL, `requiresConfirmation: true`, its note varying with the cast: by default `::"numeric(p,9)"`-style, note `rounds to 9 decimal places at the origin; pick the scale the values need`; for a wide sum, `::"numeric(38,s)"`, note `keeps the column's scale; a sum past 38 digits cannot be held` |
| `extract-collation-unacknowledged` | refusal | `<path> <reason> on <conn>, so <equal> may hold there; the stored copy compares exactly, where <unequal>. Declare #(column) compare="exact" on <column> to accept that`, its example varying with the axes that apply, one per axis: case `'Acme' = 'ACME'` (`'Acme' != 'ACME'`), accent `'é' = 'e'` (`'é' != 'e'`), trim or padding `'a' = 'a '` (`'a' != 'a '`); when unknown, `could not determine how <path> compares on <conn> (<reason>); declare #(column) compare="exact" on <column> if it may compare exactly`. A `char(n)` column, which ignores trailing spaces, takes the padding example: with a cast to offer, `<path> <reason> on <conn>, so 'AB' = 'AB  ' holds there; the stored copy compares exactly, where 'AB' != 'AB  '. Cast <column> to text and declare #(column) compare="exact" on it, the one fix offered, to accept that` (`<reason>` `compares differently` when unknown); for `char(n)` inside a list or record (`char(n)[]`), the same, ending `No edit can cast a member inside a list or record: cast its values to text in the origin's SQL, or leave <column> out of the query` | `a filter, a grouping, a join or an access gate over this column can answer differently once extracted; a deny-list gate fails open` (unknown: `if it compares differently at the origin, a filter, a grouping, a join or an access gate over it can answer differently once extracted`) | a cast to a type that compares the same way extracted, when one is known, then `set_column_compare` with `value` `"exact"` (always `requiresConfirmation`). For `char(n)`, the cast to text and `set_column_compare` together, as one fix, note `casts to text, which drops the trailing spaces, and declares the column compare="exact": equality between stored values then matches the origin's, but a literal with trailing spaces (= 'AB  ') that matched at the origin no longer matches in the copy; the copy orders by bytes where the origin orders by <collation>` (`bytes, as the copy does` when the origin orders by bytes), then `(Malloy cannot write a COLLATE in the cast)`; on Trino, a `char(n)` cast to `VARCHAR` with `compare="exact"`, note `the extract holds the value as varchar, its padding kept`; for `char(n)` under a collation that changes equality, or one that cannot be read, no cast makes the copy compare as the origin does, so the one fix is `set_column_compare` alone, note `the stored copy compares the column exactly: the matches the origin made by ignoring trailing spaces, case or accents are lost, so a filter, a grouping, a join or an access gate over it answers differently, and a deny-list gate fails open`; for `char(n)[]`, none (`fix: []`) |
| `extract-collation-order` | notice (a `warn` package warning, not an `ExtractFinding`) | `<path> orders by <collation> on <conn>; its stored copy compares exactly, in codepoint order` (a consequence of `exact`; a `#(column) compare="exact"` on the column acknowledges it, and no notice is reported) | `equality is unchanged; order_by, min, max and range filters over it can differ`. A warning has no `why` field, so the emitter appends it to the message: `<message>: <why>` | none |
| `extract-collation-unsupported` | refusal | `<path> compares punctuation-insensitively on <conn> (<collation>), so 'a-b' = 'ab' may hold there; no compare= value declares that yet` (Snowflake's `-pi`) | `an extract states how each column compares, and compare="exact" acknowledges only case, accent and padding: a punctuation-insensitive filter, grouping, join or access gate would answer differently, unacknowledged` | none (`fix: []`): change the column's collation at the origin, or leave it out of the query |
| `extract-precision-lost` | refusal | `<path> holds <value> on <conn>, a <origin type> with a digit past the microsecond; the extract stores timestamps to the microsecond`; on a Postgres `numeric` column, `<path> holds NaN on <conn>, a numeric; the extract stores a numeric as a DECIMAL, which cannot hold NaN`, since the copy's DECIMAL cannot hold it. On a DuckDB `HUGEINT` or `UHUGEINT`, a SQL Server `decimal(p,0)` or a Snowflake `NUMBER(p,0)` past 18 digits (each stored as a `BIGINT`), `<path> holds <value> on <conn>, a <origin type> past the signed 64-bit range; the extract stores it as a BIGINT`, why `an extract must hold every value exactly, and a BIGINT holds the signed 64-bit range`; on a DuckDB date or timestamp, `<path> holds <value> on <conn>, a <origin type> that is infinite; the extract stores finite dates and timestamps`, why `an extract must hold every value exactly, and a build stages only finite dates and timestamps`; on a Snowflake `TIMESTAMP_TZ`, `<path> holds <value> on <conn>, a <origin type> whose instant falls outside years 1 to 9999; the extract stores timestamps in years 1 to 9999`, why `an extract must hold every value exactly, and its timestamps hold years 1 to 9999`; each with no fix (`fix: []`). A build failure, never a load finding: the build fails, reported as its `SourceFailure` (v0 `code` `extract_finding` with this message as `reason`; v1 `reason` `EXTRACT_FINDING` with it as `message`), with the finding as `extractFinding`. Under a host's run the previous generation keeps serving; in a standalone run the run's manifest has no entry for the failed extract, so once the run commits the extract stops serving its previous generation and awaits a build (409 `SOURCE_REFUSED` (`load-table-unbuilt`)), as for any extract that fails in a standalone run | `an extract must hold every value exactly, and its timestamps hold microseconds` (NaN: `an extract must hold every value exactly, and a DECIMAL holds no NaN`) | a cast of the column to microseconds at the origin, `requiresConfirmation: true`, note `truncates to the microsecond at the origin` (on Trino, whose cast rounds, `rounds to the microsecond at the origin`); none (`fix: []`) for NaN |
| `extract-caller-dependent` | refusal | `<q> reads <what>, so its rows depend on the caller: put the gate or the given on <q>'s source, in its extension, or on a source built on <q>, outside the copied query part` (`<what>` is `the given $<NAME>`, or `<source>, which is protected by an <kind> gate (its own, a joined source's, or inherited from a source it derives from)`) | `an extract is built for no caller, and has no live answer to fall back to` Only the copied query part counts, through its own sources and their extend/derive chains, joins included; a gate or given on the target source itself or in its extension is enforced per caller over the copy and refuses nothing | none |
| `extract-origin-unreachable` | refusal | `<conn> could not describe <q>: <error>`; for a DuckDB path that matches no file, `<conn> could not describe <q>: <path> matches no file` | `an extract's types and collations are read from its origin; it never falls back to Malloy's own types` | none |
| `extract-origin-incompatible` | refusal | `<conn> could not describe <q>: <error>`, for an extract whose origin answered without what its query reads (a table it does not hold, or one it may not read); an origin that could not be reached is `extract-origin-unreachable`. `<error>` is the whole error, each line and each compile problem joined on one line, never cut short; the finding's `detail` names the connection, the query as sent and the error (operator-facing: see below) | `an extract's types and collations are read from its origin; it never falls back to Malloy's own types` | none |
| `extract-origin-unsupported` | refusal | `<conn> is a <dialect> connection, which an extract cannot read from` (Postgres, BigQuery, Snowflake, DuckDB, SQL Server, MySQL, Databricks, Trino, a `publisher` proxy and, for a chained extract, DuckLake are origins) | `an extract's columns are described from its origin, which this dialect cannot do yet` (MotherDuck: `MotherDuck cannot be an extract origin yet: Publisher cannot tell which organization its token reaches, and an extract's table name hashes the dataset it reads`). Through a `publisher` proxy whose remote answers the describe with 400 `EXTRACT_DESCRIBE_ORIGIN_REFUSED`, the same message, with the why `a publisher proxy's remote never describes a DuckDB, DuckLake or MotherDuck connection: DuckDB reads a file at bind time to learn its columns, so a describe could return what a file holds. Retrying fails the same; extract from the data's own warehouse, or on the remote itself`. For a URL with a query string or a fragment, `<q> reads the URL <url> on <conn> with a query string: an extract reads a URL without one, and <conn> carries the credentials` (`<url>` without its userinfo, query or fragment), why `an extract's table name hashes a URL as its address; a query string can carry a credential (a presigned signature) or name the content (a version), which cannot be told apart, so it is neither hashed nor dropped`. For a URL that does not parse, `<q> reads <path> on <conn>, which does not parse as a URL: an extract reads a URL only in a form it can name`, why `an extract's table name hashes a URL as its address, in its normalized form, so one address has one name`. For an other-scheme URL with userinfo, `<q> reads <url> on <conn> by a URL with userinfo: an extract reads a URL of this scheme without one, and <conn> carries the credentials`, why `an extract's table name hashes a URL as its address; on this scheme the userinfo can be part of the address (an abfss container) or a credential, which cannot be told apart, so it is neither hashed nor dropped`. For a DuckLake catalog read outside a chain, `<q> reads <read>, outside a chain: an extract reads a DuckLake catalog only as a chain, through <connection>.table() of another extract's target in its package` (`<read>` is `<conn>.table('<path>'), a managed destination catalog` for a table of the managed database that is no extract's target, `<conn>.sql(…), a managed destination catalog` (or `.virtual(…)`) for any other read of the connection the package extracts into, or `<conn>, a DuckLake catalog` for a DuckLake connection the package does not extract into), why `a DuckLake table that is not another extract's target has no generation a build reads it at, so its copy could change with no change to its table name`. For one with whitespace or a control character, `<q> reads <url> on <conn> by a URL with whitespace or a control character: name the object by its key as written`, why `an extract's table name hashes a URL as its address; a URL parser drops whitespace and control characters, so two objects could share one name`. For one with a dot segment or a percent-escape, `<q> reads <url> on <conn> by a URL with a dot segment or a percent-escape: name the object by its key as written`, why `an extract's table name hashes a URL as its address; a dot segment or an escape would be rewritten into another object's key, so two objects could share one name`. | none |
| `extract-upstream-refused` | refusal | `<target> reads <upstream>, a stored <source, rollup, view or query> the build plan refused (<reason>): an extract is built over the stored table its query reads, never from the origin's raw rows, so it is not built` (`<upstream>` is the source, `the rollups of <base>` when every rollup of that base is refused, `<s>.<v>` for a view, or the query; `<reason>` is that refusal's `RefusedSource.reason`) | `the build plan refused <upstream> (<reason>), so no table holds what <target> reads` | none (`fix: []`): fix what refused the upstream |
| `extract-key-not-output` | refusal | `<q>'s <key>="<column>" is not an output column of <q>: an incremental extract reads its watermark and merge key on its stored copy, which holds only <q>'s output columns. Name one of them, or add <column> to <q>'s output` (`<key>` is `watermark` or `merge_key`) | `each delta is found and merged on the stored copy, so its keys must be columns the copy holds` | none (`fix: []`) |
| `extract-watermark-unsupported` | refusal | `<q>'s watermark="<column>" is <type> on <conn>, which an incremental extract cannot bound exactly: a watermark is a date, a timestamp, a timestamptz, a number, or a string declared #(column) compare="exact"`; for a `lookback=` that does not fit, `<q>'s lookback="<value>" does not fit its <type> watermark="<column>": a date, timestamp or timestamptz watermark takes a duration, a number one a number, and a string one none`; for a naive timestamp, `<q>'s watermark="<column>" is a timestamp without a time zone on <conn>, whose session time zone Publisher cannot pin to UTC, so its bound cannot be read exactly`; for a string on a dialect whose comparison cannot be made bytewise, `<q>'s watermark="<column>" is a string on <conn>, whose comparison Publisher cannot make bytewise, so its bound would not select the rows its bytewise copy replaces`; for a string on a Postgres server whose encoding is not UTF8, `<q>'s watermark="<column>" is a string on <conn>, whose server_encoding is <encoding>, not UTF8, so COLLATE "C" does not order it as its copy's code points do and its bound would not select the rows its bytewise copy replaces`. `<type>` is the origin type when one is known, otherwise the Malloy type | `each delta starts at a bound read from the stored copy and written into the origin's SQL, so the watermark must render exactly and order alike at the origin and in the copy` | for a string without `compare="exact"`, `set_column_compare` with `value` `"exact"` (always `requiresConfirmation`); otherwise none (`fix: []`) |

A notice refuses nothing and is never a refusal's `finding`, nor an `ExtractFinding` object on any
response. It is reported only as a package load warning, in the same line form as a declaration
finding, `<file>:<line>: [extract-collation-order] <message>: <why>` with a 1-based line (the
`why` appended, since a warning has no field for it), carrying `code`
`extract-collation-order`, its file and the extract query as subject, with severity `warn`: a
`Package.warnings` entry in v0 (`PackageWarning.severity` `warn`, its file in `model`), a
`VersionStatus.warnings` problem in v1 (`Problem.severity` `warn`, its file in `modelPath`). Its code is not an
`ExtractFindingCode`, and an `ExtractFinding`'s `severity` is always `error`.

**Line numbers.** Structured line fields are 0-based (LSP, as in Malloy, `/compile`,
`compile_model` and v1 `Range`): `ExtractFinding.location.line` is one. The one exception is
`ExtractDeclarationFinding.line` (`extractFindings` on a declaration refusal), which is 1-based, as
the `<file>:<line>:` line it is listed beside. Rendered `<file>:<line>:` text, a load line or a
warning line, is 1-based. Either way the line is the target's declaration
(the query, view or source), not its `#(extract)` annotation's.

Postgres `sum`, `min` and `max` over `numeric(p,s)` keep scale `s` with no cast; any other
unconstrained numeric (a bare `numeric`, `avg`, column arithmetic) is
`extract-numeric-unconstrained`. `citext`, a domain over it and `citext[]` are
`extract-collation-unacknowledged` whatever collation they report.

A refused extract appears in `BuildPlan.refusedSources` with `reason` `extract_finding` (v0) or
`EXTRACT_FINDING` (v1), the finding as `extractFinding`, and `neverLive` once it is emitted.

**Build failures.** Four more codes are never decided at load: they fail one build, reported as its `SourceFailure` (v0 `code` `extract_finding`, with the message as `reason`; v1 `reason` `EXTRACT_FINDING`, with it as `message`), the finding as `extractFinding` with `fix: []`. `extract-merge-key-not-unique`, `extract-merge-key-null` and `extract-generation-unconfirmed` are never retryable (v0 `retryable: false`); `extract-build-conflict` is retryable (v0 `retryable: true`). As for any failed build, under a host's run the previous generation keeps serving, and in a standalone run the extract awaits a build. `extract-precision-lost`, above, is the fifth build failure (a timestamp with a digit past the microsecond, a NaN in a Postgres `numeric` column, which the copy's DECIMAL cannot hold, an integer outside the signed 64-bit range the copy's `BIGINT` holds, an infinite date or timestamp, or a Snowflake `TIMESTAMP_TZ` instant outside years 1 to 9999), reported the same way. A value the build cannot cast to its column's declared type (a boolean the origin returns as `'Y'`, an integer past 38 digits) fails the build too, with no code and not retryable (v0 `retryable: false`): the copy holds its declared types or no generation is written.

| Code | Class | Message | What the host does |
|---|---|---|---|
| `extract-merge-key-not-unique` | build failure | `<q>'s merge_key="<column>" is not unique in the delta of generation <n>: a merge needs a key that is non-null and unique within each delta, so <n> was not written` | reseeds with a full generation. In `auto` mode Publisher does so in the same run and reports no failure |
| `extract-merge-key-null` | build failure | `<q>'s merge_key="<column>" is null in the delta of generation <n>: a merge needs a key that is non-null and unique within each delta, so <n> was not written` | reseeds with a full generation. In `auto` mode Publisher does so in the same run and reports no failure |
| `extract-generation-unconfirmed` | build failure | `generation <n> of <address> committed, but its snapshot could not be confirmed: build generation <n+1> next, and never build <n> again` | builds the next generation; never retries generation N, which may exist |
| `extract-build-conflict` | build failure | `generation <n> of <address> was not written: a concurrent build of <address> committed first. Build again` | builds again: nothing was written, and the build that committed first holds the address's head |

**Refused stored sources.** One reason refuses a stored source, not an extract, and never fails
the load: the annotation is valid, but the table cannot be built, so only that source is refused
and the package keeps loading and serving everything else. It appears in `BuildPlan.refusedSources`
with `reason` `extract_reader_stored` (v0) or `EXTRACT_READER_STORED` (v1) and the message below.
Its serve verdict is `extract`, and its materialization summary row says `serves: extract`: it has
no table of its own, and its queries are answered from the extract's copy, never live.
Its warning code and route are the stored source's own mechanism's, as any other refusal of it:
`materialize-not-built` on route `materialize` for a `#(materialize)` source (and a `#@ persist`
source, its synonym), `rollup-not-built` on route `rollup` for a `#(rollup)` rollup, and, for a
persisted view or query, `materialize-view-not-built` or `materialize-query-not-built` on route
`materialize` when written `#(materialize)`, `persist-view-not-built` or `persist-query-not-built`
on route `@` when written `#@ persist`. The package gets a load warning line,
`<file>:<line>: [<code>] <message>` (severity `warn`, 1-based line). The refused source is not stored: a query on it runs over the
extract's copy, never the origin.

| Code | Class | v0 / v1 `reason` | Message |
|---|---|---|---|
| the mechanism's `*-not-built` | stored-source refusal | `extract_reader_stored` / `EXTRACT_READER_STORED` | `<name> stores a table over <reader>, which reads the extract into <target>: an extract's refresh would not rebuild it. Query <reader> itself, which is answered from the extract, or store over the extract query's own source`, in model names, as `st_over stores a table over st_reader, which reads the extract into credible.st_q: …`. It covers a `#(materialize)`, `#(rollup)` or `#@ persist` source that builds on, derives from or joins a definition reading an extract's target, by name or through `.table()`, and is decided from the text, before any catalog read. A rollup on a source rewritten from `storage=`: `<q> stores a table over <q>, which reads the extract into <target>: an extract's refresh would not rebuild it. Drop the rollup, or drop storage= from <q>` |

### The path report

A query that read one or more extracts, a call of an extract's target included, reports
`servedBy.kind: extract`, with `servedBy.extracts`
listing each (`QueryPathExtract`): `target`, the table (`physicalTableName` / `tableName`),
`generation`, `snapshot` (every generation is read at its snapshot) and `dataAsOf`, all required,
and v1's `tableId`. The query result's `servedFrom` is `extract`: an extract answered the query, or
part of it. It does not say every part came from an extract; the path report says which parts did.
Each extract's part is aged by its `servedBy.extracts[].dataAsOf`. When a database table answered
beside the extracts (a mixed answer), `servedFrom` is still `extract`, and `servedBy` also names
that table by its `tableId`, `origin`, `tier` and `via`; its `dataAsOf` is left out, since each
extract carries its own. When a stored leg the router chose failed at run time, its part was read
from the live warehouse: `servedFrom` is still `extract`, and the path report gives that leg's
`READ_FAILED`. The route counter `publisher_query_route_total` counts a query that read an extract
as `leg="extract"`, `outcome="used"`, in place of `live` when no stored leg was chosen, and beside
`live` when a chosen leg fell back. The access record and the `publisher.query` span carry
`servedFrom` / `malloy.model.query.served_from` `extract`.

### The `EXTRACT_*` errors

A reader that cannot be answered fails `409 SOURCE_REFUSED` since 0.25.0, with a `finding`:
`load-table-unbuilt` with no table for its target here, the extract's own `extract-*` code when it
was refused when the package loaded, `load-table-expired` past its freshness bound. None of the
0.24.x reasons, `EXTRACT_AWAITING_BUILD`, `EXTRACT_REFUSED` or `EXTRACT_EXPIRED`, is sent as
`reason`, and 0.26.0 removed the body's `detail.legacyReason` (v1 `details.legacyReason`) that
carried it. A refinement of a target that its copy cannot answer fails 400
`EXTRACT_REFINEMENT_REFUSED` ([above](#targets-and-running-them)); and a query that sets `timezone:`
(its own, on any stage, or its head source's) and reads a stored zone-dependent truncation fails 400
`EXTRACT_TIMEZONE_REFUSED`, its message and `extract.field` naming the field. A query whose every
`timezone:` is the zone the copy was built in (the extract query's own, `'UTC'` when it sets
none, spelled the same way) is answered from the copy: each truncation it reads was computed
there. A stored
zone-dependent truncation is any output the copy holds computed in the build's zone: a truncation
or an extraction of a timestamp (`d is ts.day`, `hour(ts)`, aggregated or not, a date's excepted),
a cast of one to another type, or a function over one, read directly or through any dimension,
join or source built on the copy. None is carried to read time, so every such read is refused,
even where the timestamp itself is stored beside it; a stored timestamp read as itself is not. Each is in the existing
error body: v0 adds `extract`, and v1 carries the same object as
`details` (`ExtractUnavailableDetails`).

| Field | | Meaning |
|---|---|---|
| `target`, the target's form, `modelPath` | required | the extract, as the model names it; never a physical table |
| (`EXTRACT_REFINEMENT_REFUSED`) | | the message's `<detail>` names what the refinement needs |
| `field` | with `EXTRACT_TIMEZONE_REFUSED` | the stored zone-dependent field the query read, in model names |
| `findingCode` | an extract refused when the package loaded (its `extract-*` finding) | the refusing finding's code |

**Retries.** A `409 SOURCE_REFUSED` is not retried on another replica, with one exception: an
extract with no generation bound or visible here, which answers `finding.code`
`load-table-unbuilt` with an `extract` object in the body (over MCP, `details.finding.code` and
`details.extract`), is worth one retry on another replica, which may hold a newer generation.
Branch on those two. One past the bound (`load-table-expired`) is not retried: every replica
computes the same instant from the same binding record. A stored `refuse` table's
`load-table-unbuilt`, which carries no `extract` object, is not retried either. One refused when
the package loaded (an `extract-*` finding code) belongs to the version
itself and is not retried, nor are `EXTRACT_REFINEMENT_REFUSED` and `EXTRACT_TIMEZONE_REFUSED`
(each a 400), which no replica answers.

The message is
`<reason>: the extract into <target> (<what> in <file>) cannot answer: <phrase>[ (<detail>)]. Its readers are answered only from its own table, never from its origin or from another table of <connection>.`
`<phrase>` is `it has no built table here yet`, `it was refused when the package loaded`,
`a refinement of it cannot be answered from its stored copy` or
`a timezone: query reads a stored truncation its copy holds in the build's zone`. `<what>` is `query <q>`,
`view <source>.<view>` or `source <source>`. `<detail>` is `<code>: <finding message>` for a
refusal, and what the refinement
needs for a refused refinement, and the field for a refused `timezone:` query. Branch on `reason`,
never on the message.

### Not in this release

- **More origins.** A `publisher` proxy's remote cannot describe a DuckDB-family origin:
  that needs a per-describe DuckDB instance that replays the connection's attachments with external
  access off, and for URL files a per-connection allowlist (scheme, host and path prefix), with
  link-local, loopback and private addresses refused after DNS resolution and on every redirect.
- **Potential future work.**
  - `into=` optional: `#(extract)` alone defaults the table to the target's name in the package's
    managed connection.
  - A load warning, with a new code that needs sign-off, when a package that declares extracts
    reads `<connection>.table('<name>')` and `<name>` matches no declared `into=`, catching a typo
    in the string form.
