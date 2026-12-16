---
"@malloy-publisher/server": minor
---

A `storage=` declaration is now read as an extract, never answered live

`#(materialize) storage=` and `#@ persist storage=` are retired. At load, each one is rewritten into
an extract of its source, view or named query, in the managed DuckLake connection over the
destination's catalog. That source, view or query is then answered only from the extract's copy.
The rewrite is never written to disk. Each rewritten declaration raises a `storage-rewritten`
package warning naming its extract (`<connection>.<file>__<target>__<4 hex>`, or `name=`'s leaf).
The warning also names what the rewrite inferred: `compare="exact"` on columns that compare
case-insensitively at the origin, a cast on a numeric with no fixed scale, and the connection's
project for a BigQuery table that names none. It names what was not applied as well:
`freshness.fallback`, `queryMetadata`, and `#@ -persist` on a reader. A `#(rollup) storage=` over a
source that is not rewritten drops `storage=` and becomes a database rollup. A rollup over a
rewritten source is refused on its own.

Whether a source converts is the compiler's answer: one whose root, through aliases, `extend`,
`include` and imports, is a query or a `.sql()` read is copied as a query over the name it starts
from (`source: b is a extend { … }` reads as `b is a -> { select: * } extend { … }`). When that
name is itself a rewritten source, the extract reads its copy, as a chained extract. A copy holds
only `a`'s columns, so when `a` defines anything else, `b` fails to load (below).

**What to do before upgrading.**

- Add a managed DuckLake connection (`"managed": true`) over the catalog of each storage destination
  a `storage=` names. Otherwise the package fails to load with
  `[extract-destination-unconfigured] <dest> has no managed DuckLake connection over its catalog: add one`.
- Build each extract once. An extract cannot adopt a `storage=` table, so every rewritten
  declaration answers 409 `EXTRACT_AWAITING_BUILD` until its first generation binds. A host builds it once
  it plans the release; a standalone server's first run builds it.
- Some declarations fail the whole package's load, one `<file>:<line>: [<code>] <message>` line
  each, until you edit the source or drop `storage=`:
  - a declaration the rewrite cannot convert: `inline=`, a nested result (a `nest:`) in its
    output, a source whose own connection is a managed database (drop `storage=`: it builds in that
    connection itself), or a source rooted on a table (`conn.table('x')`, directly or under other
    sources): `[extract-not-query] <q>'s storage="<dest>" is retired, and <q> is not a query: write
    it as a query, e.g. source: <name> is <connection>.table('x') -> { select: * } extend { … }, or
    drop storage=`;
  - a source built on another (`b is a extend { … }`, `a include { … }`, or a bare `b is a`) whose
    head `a` defines anything a copy of its rows cannot carry: a measure, a view, a join, a
    dimension read through a join, a `primary_key`, a `timezone:`, an internal or private field, a
    classified field, or a `#(classification)` or `#(carries)` on `a`. These sources fail to load
    until rewritten, even when `b` reads none of it, and an `include` that leaves such a field out
    fails the same way:
    `[extract-not-query] <q>'s storage="<dest>" is retired, and <q> builds on <head>, whose
    measures (…) a copy of its rows cannot carry: write <q> as a query that selects the columns it
    needs, then extend it, or drop storage=`;
  - a declaring file that does not compile as written (the rewrite never decides from the text);
    when what failed is a read at the origin, the declaration keeps serving a generation already
    bound at its address; without one, an origin that cannot be reached refuses that extract
    alone (`extract-origin-unreachable`, readers answer 409) and one that answers without a table
    the file reads fails the load (`extract-origin-incompatible`, a new finding code). A bound
    generation is held only while the text it was decided from, notes included, is unchanged,
    which its build records in its snapshot tag; a generation built before this release records
    none, and is refused while its origin cannot be read until it is rebuilt;
  - two `storage=` declarations on one definition, or one note over a statement of several;
  - a copied query that reads a given or a gated source;
  - an access gate, or a `where:`, that reads a column inferred to compare exactly, through any
    dimension, rename or join, on the source itself or on any source or query that reads it;
  - a target whose query reads a field with a class, by lineage (renamed, computed or joined),
    which its copy cannot carry;
  - a column no stored type holds;
  - an origin that cannot be described, unless a generation is already bound.

- A generated extract is described at its origin at load. On an origin with no describer yet (any
  connection but Postgres, BigQuery, DuckDB and a `publisher` proxy), the package fails to load
  with `extract-origin-unsupported`; drop `storage=` there until that origin is supported.
- When more than one managed DuckLake connection, or more than one storage destination, is over a
  destination's catalog, name the managed connection after the destination, or the load fails
  naming the candidates.

See [docs/extracts.md](https://github.com/malloydata/publisher/blob/main/docs/extracts.md#rewritten-storage-declarations).
