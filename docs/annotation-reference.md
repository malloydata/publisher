# Annotation reference

Every annotation route Publisher reads, and the routes it reserves for what is not built yet: where
each may be written, what its payload holds, which keys it takes, and the codes Publisher reports
for one written wrong. The routes themselves are documented where they are used:
[authorize.md](authorize.md), [row-level-access.md](row-level-access.md),
[classification.md](classification.md), [givens.md](givens.md), [reports.md](reports.md),
[materialization.md](materialization.md), [preaggregation.md](preaggregation.md) and
[extracts.md](extracts.md).

Everything below the line is generated from the route registry, `PUBLISHER_ROUTES` in
`packages/server/src/service/core/annotations/annotation_reader.ts`. After a change to the registry, run
`bun run generate-annotation-reference` in `packages/server`; `annotation_reference.spec.ts` fails
while this page is stale.

**Placement.** A route attaches to the objects its reader reads it on: the model file (a `##`
note), a source, a named query, a given, or a field of a source (a dimension, a measure, a view or
a join). A note on a route anywhere else is read by nothing, so it fails the load with the route's
`-invalid` code, or with the refusal its own reader already makes there. A note is judged where it
was written: Malloy copies a note onto what derives from its object (an unannotated join of an
annotated source, for one), and a copy never changes the verdict. The fields a join's `extend {}`
declares, and those of an inline query source (`t extend { … } -> { … }`), are checked like a
source's own; a route's own reader that reads only a source's own fields leaves them to the
`-invalid` code. A note in a view's or query's stages (`group_by:`, `nest:`) or on a `run:`
statement is not checked for placement, except a gate: an `#(authorize)` or `#(access_filter)`
written there is never read, so it fails the load with `authorize-invalid` or
`access-filter-invalid`, naming its line. In a `.malloynb` notebook, only code cells are read, and a
finding names its line in the file.

**Statements.** In Malloy a note written before a statement applies to every field, join or
output the statement declares. On a route Publisher reads, a note before a statement that declares
two or more of them fails the load with the route's `-invalid` code, in a source, an `extend {}`,
a view's or query's stages and a query source alike: `dimension:`, `measure:`, `join_one:`,
`join_many:`, `join_cross:`, `view:`, `rename:`, `group_by:`, `select:`, `aggregate:`,
`calculate:` and `nest:`. The same holds for an `include` access list (`public:`, `private:`,
`internal:`) that names two or more fields. Write the note before each field it is for. A note
before a statement or list that covers one field is that field's, and a note before `source:` or
`query:` is the object's.

```malloy
-- fails: classification-invalid
#(classification) "pii"
dimension: email is user_email, phone is user_phone

-- loads
dimension:
  #(classification) "pii"
  email is user_email
  #(classification) "pii"
  phone is user_phone
#(doc) "The order's total, tax included"
dimension: order_total is subtotal + tax
```

**Parsing.** A route whose payload is a tag fails the load with its `-unparseable` code when the
tag does not parse, rather than being dropped. A note that reads the server's environment (`@env.`)
is dropped with its own warning instead.

**Reserved routes** are read by nothing yet, and nothing on a bracketed note on one is checked, so
a package that already writes `#(pipeline) …` still loads. `#(test)` is no longer reserved: it is
read, and checked like any closed route. A bare tag that opens with a reserved route word
(`## pipeline …`, `# contract …`) fails the load like any bare tag named for an owned route: write the
route in brackets, or rename the tag. Holding the name lets the near-miss scan warn about a
misspelling of it. An **alias** is an older spelling read as its route; the near-miss scan never
suggests one, so `#(text)` is not taken for a misspelled `#(test)`.

**Freshness keys.** The `freshness` group on `#(materialize)`, `#@`, `#(rollup)`, `#(extract)` and
`#(index)` is described in [freshness.md](freshness.md). On `#(index)`, Publisher reports
`freshness.window` as the dimension's `indexPolicy` and acts on it nowhere. An index takes only
`freshness.window`, and only over a live source: `refresh=` on it fails the load as
`freshness-key-unknown`, `freshness.fallback=` as `freshness-fallback-not-allowed`, and any
freshness key on a rollup or index whose source has a stored table as `freshness-key-on-follower`.
Each key's value type, and which keys a later check refuses, are listed under its route below.

<!-- annotation-reference:start (generated from PUBLISHER_ROUTES in packages/server/src/service/annotation_reader.ts; run `bun run generate-annotation-reference`) -->

| Route | Attaches to | Payload | Keys |
| --- | --- | --- | --- |
| `#(access_filter)` | source | expression | none |
| `#(agent-hidden)` | deprecated | none | none |
| `#(authorize)` | source | expression | none |
| `#(carries)` | source, join | list | none |
| `#(classification)` | dimension, measure, view, join | list | none |
| `#(column)` | dimension, measure, view, join | tag | closed |
| `#(contract)` | reserved | tag | none |
| `#(dbmeta)` | source, query, dimension, measure, view, join | tag | closed |
| `#(dbt)` | retired | tag | none |
| `#(doc)` | anywhere | prose | none |
| `#(extract)` | source, query, view | tag | closed |
| `#(filter)` | deprecated | tag | closed |
| `#(filters)` | deprecated | list | none |
| `#(index)` | dimension | tag | closed |
| `#(index_values)` | retired | tag | none |
| `#(ingest)` | retired | tag | none |
| `#(markdown)` | model, source, query, given | prose | none |
| `#(materialize)` | source, query, view | tag | closed |
| `#(pipeline)` | reserved | tag | none |
| `#(preaggregate)` | retired | tag | none |
| `#(rollup)` | measure | tag | closed |
| `#(secure)` | given | none | none |
| `#(test)` | source, query, dimension, measure | tag | closed |
| `#(text)` | retired | prose | none |
| `#` (a MOTLY tag) | anywhere | tag | open |
| `#!` | anywhere | tag | open |
| `#@` | source, query, view, measure | tag | closed |

### `#(access_filter)`

- **Attaches to:** A source. The model file (`##`), a named query, a dimension, a measure, a view or a join, among a source's own fields: the gate check's refusal (`assertNoMisplacedAuthorizeAnnotations`). Anywhere else: `access-filter-invalid`, which fails the load.
- **Payload:** An unquoted Malloy expression over the source's fields and declared givens (`$NAME`).
- **Keys:** None: the payload is not a tag.
- **Before a statement that declares two or more fields:** `access-filter-invalid`, which fails the load.

### `#(agent-hidden)`

Deprecated: any note on it where it attaches is `deprecated-agent-hidden`, which warns; nothing reads the route, with the rewrite: remove it. To keep a source from agents, leave it out of the package's `index.malloy` `export { … }` (docs/discovery-and-access.md); a curated-out source is not queryable by name either.

- **Attaches to:** The model file (`##`) or a source. Anywhere else: `agent-hidden-invalid`, which warns (the route's enforcement is `warn`).
- **Payload:** None. Has no effect and is ignored: the source (or, as `##(agent-hidden)`, every source the model file declares) appears in agent retrieval and the agent catalog like any other.

### `#(authorize)`

- **Attaches to:** A source. The model file (`##`), a named query, a dimension, a measure, a view or a join, among a source's own fields: the gate check's refusal (`assertNoMisplacedAuthorizeAnnotations`). Anywhere else: `authorize-invalid`, which fails the load.
- **Payload:** An unquoted Malloy expression over the source's fields and declared givens (`$NAME`).
- **Keys:** None: the payload is not a tag.
- **Before a statement that declares two or more fields:** `authorize-invalid`, which fails the load.

### `#(carries)`

- **Attaches to:** A source or a join. Anywhere else: `carries-invalid`, which fails the load.
- **Payload:** A quoted, comma-separated list of the classes the source may expose: `["phi.clinical", "none"]`.
- **Keys:** None: the payload is not a tag.
- **Before a statement that declares two or more fields:** `carries-invalid`, which fails the load.

### `#(classification)`

- **Attaches to:** A dimension, a measure, a view or a join. Anywhere else: `classification-invalid`, which fails the load.
- **Payload:** A quoted class or a quoted, comma-separated list of classes: `"phi.direct_identifier"`, `["phi.direct_identifier", "gdpr.personal"]`.
- **Keys:** None: the payload is not a tag.
- **Before a statement that declares two or more fields:** `classification-invalid`, which fails the load.

### `#(column)`

- **Attaches to:** A dimension, a measure, a view or a join. Anywhere else: `column-invalid`, which fails the load.
- **Payload:** MOTLY tag properties: how an extract's output column compares.
- **Keys:** `compare`. Closed: any other key is `column-unknown-key`, which fails the load.
  - `compare=`: `"exact"`.
- **Does not parse:** `column-unparseable`, which fails the load.
- **Before a statement that declares two or more fields:** `column-invalid`, which fails the load.

### `#(contract)`

- **Attaches to:** Nothing yet: the route is reserved, not read.
- **Payload:** Reserved: nothing reads it yet, so nothing on a bracketed note is checked. A bare `#` or `##` tag opening with the route word fails the load.
- **Keys:** None yet.

### `#(dbmeta)`

- **Attaches to:** A source, a named query, a dimension, a measure, a view or a join. Anywhere else: `dbmeta-invalid`, which fails the load.
- **Payload:** MOTLY tag properties. A connection with `dbmeta` on writes it.
- **Keys:** `description`. Closed: any other key is `dbmeta-unknown-key`, which fails the load.
  - `description=`: a quoted string (not checked); the database's description of the table or column; a key under it is `dbmeta-unknown-key`.
- **Does not parse:** `dbmeta-unparseable`, which fails the load.
- **Before a statement that declares two or more fields:** `dbmeta-invalid`, which fails the load.

### `#(dbt)`

Retired: any note on it, wherever it is written, is `dbt-retired`, which fails the load, with the rewrite: write `#(pipeline) dbt=…`: dbt and dlt share the reserved `#(pipeline)` route, each by its own key, and nothing reads it yet.

- **Attaches to:** Nowhere: it is retired, and fails the load wherever it is written. The rewrite spells what to write instead.
- **Payload:** Retired: write `#(pipeline) dbt=…`.

### `#(doc)`

- **Attaches to:** Anywhere.
- **Payload:** Free text for a person.
- **Keys:** None: the payload is not a tag.
- **Before a statement that declares two or more fields:** `doc-invalid`, which fails the load.

### `#(extract)`

- **Attaches to:** A source, a named query or a view. The model file (`##`), a given, a dimension, a measure or a join: `extract-invalid`.
- **Payload:** MOTLY tag properties. An extract is never answered live, so it takes no `freshness.fallback`.
- **Keys:** `freshness`, `into`, `lookback`, `merge_key`, `query_metadata`, `refresh`, `watermark`. Closed: any other key is `extract-unknown-key`, which fails the load.
  - `into=`: a quoted table name; required; `<connection>.<table>`, exactly two plain names.
  - `refresh=`: `"full"` or `"incremental"`.
  - `watermark=`: a column name; refused without `refresh="incremental"`.
  - `merge_key=`: a column name, or a list of them; refused without `refresh="incremental"`, `watermark="<column>"`; one column: a list of more than one is `extract-merge-key-invalid`.
  - `lookback=`: a duration, or an unquoted number; refused without `refresh="incremental"`, `watermark="<column>"`; a number over a numeric watermark.
  - `freshness.window=`: a duration: a whole number and `s`, `m`, `h`, `d` or `w` (`"2d"`).
  - `freshness.max=`: a duration: a whole number and `s`, `m`, `h`, `d` or `w` (`"2d"`); no shorter than the window; default twice the window.
  - `query_metadata.<property>=`: a property the author names (`query_metadata.team="growth"`), each a quoted string.
- **Does not parse:** `extract-unparseable`, which fails the load.
- **Before a statement that declares two or more fields:** `extract-invalid`, which fails the load.

### `#(filter)`

Deprecated: any note on it where it attaches is `deprecated-filter`, which warns while the route is still read, with the rewrite: declare a `given:` for each filter and read it in the source (docs/givens.md).

- **Attaches to:** A source. The model file (`##`), a named query, a given, a dimension, a measure, a view or a join: `filter-invalid`, naming the JSON form on a field as the notebook filter-bar setting it is, which warns.
- **Payload:** Deprecated: write `given:` (docs/givens.md). MOTLY tag properties, written above the `source:` statement. Keys and flags are read in any case. The JSON form on a field (`#(filter) {"type": "Star"}`) is a notebook filter-bar setting Publisher does not read.
- **Keys:** `dimension`, `implicit`, `name`, `required`, `type`. Closed: any other key is `filter-unknown-key`, which warns (the route's enforcement is `warn`).
  - `dimension=`: a column name (not checked); required; a dimension of the source.
  - `type=`: `"equal"`, `"in"`, `"like"`, `"greater_than"` or `"less_than"`; required.
  - `name=`: a quoted string (not checked); the dimension's name, by default.
  - `implicit`: a bare flag, with no value.
  - `required`: a bare flag, with no value; never `required=true`.
- **Does not parse:** `filter-unparseable` for a note read as written that is not tag properties; a key it does not read is `filter-unknown-key`, and a missing or bad value `filter-invalid`, which warns (the route's enforcement is `warn`).
- **Before a statement that declares two or more fields:** `filter-invalid`, which warns (the route's enforcement is `warn`).

### `#(filters)`

Deprecated: any note on it where it attaches is `deprecated-filters`, which warns while the route is still read, with the rewrite: declare a `given:` for each filter and read it in the source, which every report renders as a control (docs/givens.md).

- **Attaches to:** The model file (`##`). Anywhere else: `filters-invalid`, which warns (the route's enforcement is `warn`).
- **Payload:** Deprecated: a list of `"source.dimension"` names that configured a notebook's filter panel. Publisher reads nothing on it.

### `#(index)`

- **Attaches to:** A dimension. Anywhere else: `index-invalid`, which fails the load.
- **Payload:** MOTLY tag properties, written `#(index)` exactly, on a line of its own. Publisher reports `freshness.window` as the dimension's `indexPolicy` and acts on it nowhere. A bare word (`#(index) primary_key`), another note on the same line, or a value its key does not take fails the load as `index-invalid`; over a source with a stored table, any key fails as `freshness-key-on-follower`.
- **Keys:** `freshness`, `refresh`. Closed: any other key is `index-unknown-key`, which fails the load.
  - `refresh=`: `"full"` or `"incremental"`; it passes the key check, then any note writing it fails the load as `freshness-key-unknown`.
  - `freshness.window=`: a duration: a whole number and `s`, `m`, `h`, `d` or `w` (`"2d"`).
  - `freshness.fallback=`: `"live"` or `"refuse"`; it passes the key check, then any note writing it fails the load as `freshness-fallback-not-allowed`.
- **Retired keys** (`index-retired-key`, which fails the load):
  - `sharing=`: set materialization.scope in publisher.json.
  - `schedule=`: set materialization.schedule in publisher.json.
- **Does not parse:** `index-unparseable`, or `index-invalid` for a value list, which fails the load.
- **Before a statement that declares two or more fields:** `index-invalid`, which fails the load.

### `#(index_values)`

A retired spelling of `#(index)`, no longer read: any note on it fails the load as `index-values-retired`, with the rewrite to `#(index)`.

### `#(ingest)`

Retired: any note on it, wherever it is written, is `ingest-retired`, which fails the load, with the rewrite: write `#(pipeline) dlt=…`: dbt and dlt share the reserved `#(pipeline)` route, each by its own key, and nothing reads it yet.

- **Attaches to:** Nowhere: it is retired, and fails the load wherever it is written. The rewrite spells what to write instead.
- **Payload:** Retired: write `#(pipeline) dlt=…`.

### `#(markdown)`

- **Attaches to:** The model file (`##`), a source, a named query or a given. Anywhere else: `markdown-invalid`, which fails the load.
- **Payload:** Free text for a person. Markdown, shown as a report's prose.
- **Keys:** None: the payload is not a tag.
- **Before a statement that declares two or more fields:** `markdown-invalid`, which fails the load.

### `#(materialize)`

- **Attaches to:** A source, a named query or a view. Anywhere else: `materialize-invalid`, which fails the load.
- **Payload:** MOTLY tag properties. On a view or a named query it stores the result, as `#@ persist` there did: the keys marked so below are refused there, as `materialize-view-invalid` or `materialize-query-invalid`, or `materialize-retired-key`.
- **Keys:** `freshness`, `inline`, `lookback`, `merge_key`, `name`, `query_metadata`, `refresh`, `storage`, `watermark`. Closed: any other key is `materialize-unknown-key`, which fails the load.
  - `name=`: a quoted table name; the stored table.
  - `storage=`: refused: `storage-retired`, which fails the load; retired: the refusal names the `#(extract)` to write; an empty value is `materialize-invalid`; on a view or a named query: `materialize-retired-key`.
  - `refresh=`: `"full"` or `"incremental"`; on a view or a named query, `incremental` is refused as the incremental keys are.
  - `watermark=`: a column name; refused without `refresh="incremental"`; the column a new row is found by; a list of columns only on an incremental pair table; on a view or a named query: `materialize-view-invalid` or `materialize-query-invalid`.
  - `merge_key=`: a column name, or a list of them; refused without `refresh="incremental"`, `watermark="<column>"`; no column twice, and not the watermark; on a view or a named query: `materialize-view-invalid` or `materialize-query-invalid`.
  - `lookback=`: a duration: a whole number and `s`, `m`, `h`, `d` or `w` (`"2d"`); refused without `refresh="incremental"`, `watermark="<column>"`, `merge_key="<column>"`; how late a row may arrive; at most 365 days, over a date or timestamp watermark; on a view or a named query: `materialize-view-invalid` or `materialize-query-invalid`.
  - `freshness.window=`: a duration: a whole number and `s`, `m`, `h`, `d` or `w` (`"2d"`).
  - `freshness.max=`: a duration: a whole number and `s`, `m`, `h`, `d` or `w` (`"2d"`); no shorter than the window; default twice the window; read from this declaration only.
  - `freshness.fallback=`: `"live"` or `"refuse"`; the retired `stale_ok` and `fail` fail the load.
  - `query_metadata.<property>=`: a property the author names (`query_metadata.team="growth"`), each a quoted string.
  - `inline=`: a list of field names; the source's joins; an empty list is taken; on a view or a named query: `materialize-view-invalid` or `materialize-query-invalid`.
- **Retired keys** (`materialize-retired-key`, which fails the load):
  - `sharing=`: set materialization.scope in publisher.json; a source no longer chooses its own sharing.
  - `schedule=`: set materialization.schedule in publisher.json; a source no longer sets its own schedule.
  - `partition=`: remove it: partition= is not supported, and the stored table is written unpartitioned. It was a layout choice only, so the cost is scan time; what each caller sees is unchanged.
- **Does not parse:** `materialize-unparseable`, which fails the load.
- **Before a statement that declares two or more fields:** `materialize-invalid`, which fails the load.

### `#(pipeline)`

- **Attaches to:** Nothing yet: the route is reserved, not read.
- **Payload:** Reserved: nothing reads it yet, so nothing on a bracketed note is checked. A bare `#` or `##` tag opening with the route word fails the load.
- **Keys:** None yet.

### `#(preaggregate)`

A retired spelling of `#(rollup)`, no longer read: any note on it fails the load as `preaggregate-retired`, with the rewrite to `#(rollup)`.

### `#(rollup)`

- **Attaches to:** A measure. A source, a dimension, a view or a join, among a source's own fields: `rollup-not-a-measure`. Anywhere else: `rollup-invalid`, which fails the load.
- **Payload:** MOTLY tag properties, one declaration per note. The retired `namespace=`, in any case, fails the load as `rollup-retired-key`, with the `name=` to write.
- **Keys:** `freshness`, `grain`, `name`, `storage`. Closed: any other key is `rollup-unknown-key`, which fails the load.
  - `grain=`: a list of field names; required; the dimensions to store the measure at.
  - `name=`: a quoted string; `[container.]prefix`: the container places the table, the prefix names it.
  - `storage=`: refused: `storage-retired`, which fails the load; retired; an empty value is `rollup-invalid`.
  - `freshness.window=`: a duration: a whole number and `s`, `m`, `h`, `d` or `w` (`"2d"`).
  - `freshness.max=`: a duration: a whole number and `s`, `m`, `h`, `d` or `w` (`"2d"`); no shorter than the window; default twice the window.
  - `freshness.fallback=`: `"live"` or `"refuse"`; the retired `stale_ok` and `fail` fail the load.
- **Retired keys** (`rollup-retired-key`, which fails the load):
  - `namespace=`: write name="<namespace>.by_<grain>" in its place; the table is renamed and rebuilt once under the new name, and the auto-run that rebuilds it, or a later one, reclaims the old one under the rename rule (docs/materialization.md#the-rename-rule): a host-instructed run never does, and none does while a run still in progress or a run of another serving line names the old table, while a source the package serves may be at its name, or while another of the rule's guards holds.
- **Does not parse:** `rollup-unparseable`, which fails the load.
- **Before a statement that declares two or more fields:** `rollup-invalid`, which fails the load.

### `#(secure)`

- **Attaches to:** A given. Anywhere else: `secure-invalid`, which fails the load.
- **Payload:** None: the route alone marks the given secure.
- **Keys:** None: the payload is not a tag.
- **Before a statement that declares two or more fields:** `secure-invalid`, which fails the load.

### `#(test)`

- **Attaches to:** A source, a named query, a dimension or a measure. Anywhere else: `test-invalid`, which fails the load.
- **Payload:** MOTLY tag properties, one test per note. The keys a note may write depend on what it is on: a named query states an expectation, a dimension or a measure a check on its values, a source a check on its rows.
- **Keys:** `accepted_values`, `audience`, `cases`, `description`, `expect`, `fixture_rows`, `fixtures`, `givens`, `limit`, `max_failures`, `name`, `not_null`, `now`, `on`, `range`, `recency`, `relationships`, `rows`, `run_as`, `severity`, `skip`, `tags`, `timezone`, `tolerance`, `unique`, `use`, `where`, `xfail`. Closed: any other key is `test-unknown-key`, which fails the load.
  - On every placement:
    - `on=`: `"fixtures"`, `"data"` or `"both"`; where it runs: `fixtures` by default on a named query, `both` elsewhere.
    - `severity=`: `"error"` or `"warn"`; `error` by default.
    - `max_failures=`: an unquoted whole number; at least 0, the failing rows a test allows; 0 by default.
    - `tags=`: a quoted string, or a list of them.
    - `now=`: a quoted string; an ISO timestamp with its zone.
    - `timezone=`: a quoted string; an IANA zone such as "Europe/Berlin".
    - `skip=`: a quoted string; the reason; a bare `skip` is `test-invalid`.
    - `xfail=`: a quoted string; the reason.
    - `name=`: a quoted string; one test's name, in place of the derived one.
    - `description=`: a quoted string.
    - `audience=`: `"readers"` or `"maintainers"`; `readers` by default for an error, `maintainers` for a warning.
    - `run_as=`: `"system"` or `"caller"`; `caller` by default for an expected refusal, `system` otherwise.
    - `givens.<name>=`: a name the author chooses (`givens.REGION="emea"`), each a value or a list of values.
    - `fixtures=`: a quoted string; a fixture set under `tests/fixtures/`.
    - `fixture_rows=`: a list of tables of rows (`[{ table="duckdb.orders" rows=[{ id=1 }] }]`).
    - `use=`: a quoted string; a view of the source, or a named query, that returns the failing rows.
    - `limit=`: an unquoted whole number; at least 1, the failing rows a run shows its caller; 10 by default.
  - By placement, each read only where listed (anywhere else, `test-invalid`):
    - `expect.rows=`, on a named query: a list of rows (`[{ region="emea" revenue=42.5 }]`).
    - `expect.file=`, on a named query: a quoted string; a CSV in the package.
    - `expect.empty`, on a named query: a bare flag, with no value.
    - `expect.refused=`, on a named query: `"denied_lock"`, `"denied_filter"` or `"refused_surface"`.
    - `expect.error=`, on a named query: a quoted string; an error code.
    - `tolerance.abs=`, on a named query: an unquoted finite number; at least 0.
    - `tolerance.rel=`, on a named query: an unquoted finite number; at least 0.
    - `cases=`, on a named query: a list of cases (`[{ id="emea" givens.REGION="emea" expect.rows=[…] }]`), each with its own `id`.
    - `unique`, on a dimension: a bare flag, with no value.
    - `not_null`, on a dimension or a measure: a bare flag, with no value.
    - `accepted_values=`, on a dimension: a list of values, or one quoted string.
    - `relationships=`, on a dimension: a quoted string; one field of another source, `"<source>.<field>"`.
    - `range.min=`, on a dimension or a measure: an unquoted finite number.
    - `range.max=`, on a dimension or a measure: an unquoted finite number.
    - `where=`, on a dimension, a measure or a source: a quoted string; a filter on the rows checked.
    - `unique=`, on a source: a column name, or a list of them; the source's key.
    - `not_null=`, on a source: a column name, or a list of them.
    - `relationships.fields=`, on a source: a list of field names; refused without `relationships.to=["<source>.<field>"]`.
    - `relationships.to=`, on a source: a list of field names; refused without `relationships.fields=["<field>"]`; each `<source>.<field>`, all of one source, paired with `relationships.fields`.
    - `rows.min=`, on a source: an unquoted whole number; at least 0.
    - `rows.max=`, on a source: an unquoted whole number; at least 0.
    - `recency.field=`, on a source: a column name; refused without `recency.max_age="<duration>"`.
    - `recency.max_age=`, on a source: a duration: a whole number and `s`, `m`, `h`, `d` or `w` (`"2d"`); refused without `recency.field="<column>"`.
- **Does not parse:** `test-unparseable`, whose message says a `cases=` list needs commas between its elements, which fails the load.
- **Before a statement that declares two or more fields:** `test-invalid`, which fails the load.

### `#(text)`

Retired, an older spelling of `#(markdown)`: any note on it, wherever it is written, is `text-retired`, which fails the load, with the rewrite: write `(markdown)` in place of `(text)`, at the same level, where `#(markdown)` is read; remove the note anywhere else.

- **Attaches to:** Nowhere: it is retired, and fails the load wherever it is written. The rewrite spells `#(markdown)` where it attaches (the model file (`##`), a source, a named query or a given), and removes the note anywhere else.
- **Payload:** Free text for a person. Markdown, shown as a report's prose.

### `#` (a MOTLY tag)

- **Attaches to:** Anywhere.
- **Payload:** Malloy's MOTLY tags, read by the renderer, and the tags Publisher owns where they attach (below). On a given every key is Publisher's.
- **Keys:** Open: any key is read as written.
- **Does not parse:** Malloy's own compile warning.
- **Tags Publisher owns** (on a given, every key: any other is `given-control-unknown-key`):
  - `artifact`, on the model file (`##`) or a named query: A report: `layout` `grid` or `linear`, `title`, `tiles` the list of tiles, `givens` starting values, `autorun`. Keys `autorun`, `givens`, `layout`, `tiles`, `title`; any other is the report lint's `does nothing in Publisher` warning.
  - `control`, on a given: A given's control: `select` or `multiselect`. It takes a value.
  - `dashboard`, on the model file (`##`): A grid report's width, beside the artifact tag: `## dashboard { columns=N }`. On a query or a view, `# dashboard` is Malloy's render tag. Keys `columns`; any other is `dashboard-unknown-key`, which warns.
  - `description`, on a given: A given's help text. It takes a value.
  - `drill`, on a dimension, a measure, a view or a named query: Report click-through: `to` the report or reports to open, `given` the given the clicked value sets. Keys `given`, `to`; any other is `drill-unknown-key`, which warns.
  - `givens`, on the model file (`##`): Starting values for a report's controls, keyed by given name: `## givens { REGION=f'US' }`. Its keys are the author's own names.
  - `label`, on a given: A given's control label. It takes a value.
  - `query_metadata`, on the model file (`##`): Properties written into every query this file runs, keyed by property name: `## query_metadata.team="growth"`. Its keys are the author's own names.
  - `range_max`, on a given: A numeric given's highest value. It takes a value.
  - `range_min`, on a given: A numeric given's lowest value. It takes a value.
  - `suggest`, on a given: Where a given's control finds its options: a `query`, or a `source` and a `dimension`. Keys `dimension`, `query`, `source`; any other is `given-control-unknown-key`, which warns.

### `#!`

- **Attaches to:** Anywhere.
- **Payload:** Malloy's compiler flags, MOTLY tag properties.
- **Keys:** Open: any key is read as written.
- **Does not parse:** Malloy's own compile warning.

### `#@`

- **Attaches to:** `#@ persist` attaches to a source, a named query or a view. Anywhere else: `persist-invalid`, which fails the load.
- **Payload:** MOTLY tag properties: Malloy's `persist` directive. A positive `#@ persist` an author writes, on a source, a view or a named query, fails the load as `persist-retired`, its rewrite the `#(materialize)` line carrying the same keys; on a view or a named query, each of Publisher's keys it writes also fails as `persist-retired-key`. The retired `preaggregate` directive (`#@ preaggregate`, `#@ -preaggregate`) fails the load as `preaggregate-retired`, with the `#(rollup)` line to write instead.
- **Keys:** `freshness`, `lookback`, `merge_key`, `name`, `persist`, `query_metadata`, `refresh`, `storage`, `watermark`. Closed: any other key is `persist-unknown-key`, which fails the load.
  - `persist`: a bare flag, with no value; `#@ -persist`, a deletion, writes nothing and stays valid: it opts a reader out; it passes the key check, then any note writing it fails the load as `persist-retired`.
  - `name=`: refused: `persist-retired-key`, which fails the load; on a view or a named query; on a source the whole line is `persist-retired`.
  - `storage=`: refused: `persist-retired-key`, which fails the load; on a view or a named query; on a source the whole line is `persist-retired`.
  - `refresh=`: refused: `persist-retired-key`, which fails the load; on a view or a named query; on a source the whole line is `persist-retired`.
  - `watermark=`: refused: `persist-retired-key`, which fails the load; on a view or a named query; on a source the whole line is `persist-retired`.
  - `merge_key=`: refused: `persist-retired-key`, which fails the load; on a view or a named query; on a source the whole line is `persist-retired`.
  - `lookback=`: refused: `persist-retired-key`, which fails the load; on a view or a named query; on a source the whole line is `persist-retired`.
  - `freshness.window=`: refused: `persist-retired-key`, which fails the load; on a view or a named query; on a source the whole line is `persist-retired`.
  - `freshness.max=`: refused: `persist-retired-key`, which fails the load; on a view or a named query; on a source the whole line is `persist-retired`.
  - `freshness.fallback=`: refused: `persist-retired-key`, which fails the load; on a view or a named query; on a source the whole line is `persist-retired`.
  - `query_metadata=`: refused: `persist-retired-key`, which fails the load; on a view or a named query; on a source the whole line is `persist-retired`.
- **Retired keys** (`persist-retired-key`, which fails the load):
  - `sharing=`: set materialization.scope in publisher.json; a source no longer chooses its own sharing.
  - `schedule=`: set materialization.schedule in publisher.json; a source no longer sets its own schedule.
  - `partition=`: remove it: partition= is not supported, and the stored table is written unpartitioned. It was a layout choice only, so the cost is scan time; what each caller sees is unchanged.
  - `realization=`: remove it: every table is built by CREATE TABLE AS SELECT.
- **Does not parse:** `persist-unparseable`, which fails the load.
- **Before a statement that declares two or more fields:** `persist-invalid`, which fails the load.

<!-- annotation-reference:end -->
