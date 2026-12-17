# Annotation reference

Every annotation route Publisher reads, and the routes it reserves for what is not built yet: where
each may be written, what its payload holds, which keys it takes, and the codes Publisher reports
for one written wrong. The routes themselves are documented where they are used:
[authorize.md](authorize.md), [row-level-access.md](row-level-access.md),
[classification.md](classification.md), [givens.md](givens.md), [reports.md](reports.md),
[materialization.md](materialization.md), [preaggregation.md](preaggregation.md) and
[extracts.md](extracts.md).

Everything below the line is generated from the route registry, `PUBLISHER_ROUTES` in
`packages/server/src/service/annotation_reader.ts`. After a change to the registry, run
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
statement is not checked for placement. In a `.malloynb` notebook, only code cells are read, and a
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
a package that already writes `#(test) …` still loads. A bare tag that opens with a reserved route
word (`# test …`, `## pipeline …`) fails the load like any bare tag named for an owned route: write the
route in brackets, or rename the tag. Holding the name lets the near-miss scan warn about a
misspelling of it. An **alias** is an older spelling read as its route; the near-miss scan never
suggests one, so `#(text)` is not taken for a misspelled `#(test)`.

**Freshness keys.** The `freshness` group on `#(materialize)`, `#@`, `#(rollup)`, `#(extract)` and
`#(index)` is described in [freshness.md](freshness.md), with what 0.25.0 does and the planned
freshness design v1. On `#(index)`, Publisher checks `refresh`, `freshness.window` and
`freshness.fallback` and reports them as the dimension's `indexPolicy`, and acts on none of them.
**Planned (freshness design v1), not built:** an index takes only `freshness.window`, and only over
a live source; `fallback` and `refresh` on it, and any freshness key on a rollup or index whose
source has a stored table, fail the load.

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
- **Payload:** MOTLY tag properties. `compare` how an extract's output column compares: `"exact"`.
- **Keys:** `compare`. Closed: any other key is `column-unknown-key`, which fails the load.
- **Does not parse:** `column-unparseable`, which fails the load.
- **Before a statement that declares two or more fields:** `column-invalid`, which fails the load.

### `#(contract)`

- **Attaches to:** Nothing yet: the route is reserved, not read.
- **Payload:** Reserved: nothing reads it yet, so nothing on a bracketed note is checked. A bare `#` or `##` tag opening with the route word fails the load.
- **Keys:** None yet.

### `#(dbmeta)`

- **Attaches to:** A source, a named query, a dimension, a measure, a view or a join. Anywhere else: `dbmeta-invalid`, which fails the load.
- **Payload:** MOTLY tag properties. `description` a quoted string, the database's description of the table or column. A connection with `dbmeta` on writes it.
- **Keys:** `description`. Closed: any other key is `dbmeta-unknown-key`, which fails the load.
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
- **Payload:** MOTLY tag properties. `into` the quoted target table; `freshness.window` and `freshness.max` durations; `refresh`, `watermark`, `merge_key`, `lookback` and `query_metadata` as on `#(materialize)`.
- **Keys:** `freshness`, `into`, `lookback`, `merge_key`, `query_metadata`, `refresh`, `watermark`. Closed: any other key is `extract-unknown-key`, which fails the load.
- **Does not parse:** `extract-unparseable`, which fails the load.
- **Before a statement that declares two or more fields:** `extract-invalid`, which fails the load.

### `#(filter)`

Deprecated: any note on it where it attaches is `deprecated-filter`, which warns while the route is still read, with the rewrite: declare a `given:` for each filter and read it in the source (docs/givens.md).

- **Attaches to:** A source. The model file (`##`), a named query, a given, a dimension, a measure, a view or a join: `filter-invalid`, naming the JSON form on a field as the notebook filter-bar setting it is, which warns.
- **Payload:** Deprecated: write `given:` (docs/givens.md). MOTLY tag properties, written above the `source:` statement: `dimension` the dimension to filter, `type` one of `equal`, `in`, `like`, `greater_than`, `less_than`, `name` the filter's name (the dimension's, by default), and `implicit` and `required`, each a bare flag (`required`, never `required=true`). Keys and flags are read in any case. The JSON form on a field (`#(filter) {"type": "Star"}`) is a notebook filter-bar setting Publisher does not read.
- **Keys:** `dimension`, `implicit`, `name`, `required`, `type`. Closed: any other key is `filter-unknown-key`, which warns (the route's enforcement is `warn`).
- **Does not parse:** `filter-unparseable` for a note read as written that is not tag properties; a key it does not read is `filter-unknown-key`, and a missing or bad value `filter-invalid`, which warns (the route's enforcement is `warn`).
- **Before a statement that declares two or more fields:** `filter-invalid`, which warns (the route's enforcement is `warn`).

### `#(filters)`

Deprecated: any note on it where it attaches is `deprecated-filters`, which warns while the route is still read, with the rewrite: declare a `given:` for each filter and read it in the source, which every report renders as a control (docs/givens.md).

- **Attaches to:** The model file (`##`). Anywhere else: `filters-invalid`, which warns (the route's enforcement is `warn`).
- **Payload:** Deprecated: a list of `"source.dimension"` names that configured a notebook's filter panel. Publisher reads nothing on it.

### `#(index)`

- **Attaches to:** A dimension. Anywhere else: `index-invalid`, which fails the load.
- **Payload:** MOTLY tag properties, written `#(index)` exactly, on a line of its own. `refresh` is `"full"` or `"incremental"`; `freshness.window` and `freshness.fallback` as on `#(materialize)`. A bare word (`#(index) primary_key`), another note on the same line, or a value its key does not take fails the load as `index-invalid`.
- **Keys:** `freshness`, `refresh`. Closed: any other key is `index-unknown-key`, which fails the load.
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
- **Payload:** MOTLY tag properties. `name` a quoted table name; `refresh` `"incremental"`; `watermark` a column; `merge_key` a column or a list of columns; `lookback` how late a row may arrive (`"2d"`, `"48h"`); `freshness.window` a whole number and a unit (`s`, `m`, `h`, `d`, `w`); `freshness.max` the bound, a duration as the window is written (default twice the window), read from this declaration only; `freshness.fallback` `live` or `refuse`, what the source answers past the bound (the retired `stale_ok` reads as `refuse`, with `freshness-stale-ok-retired`); `inline` a list of the source's joins; `storage` a destination name, rewritten to an extract. On a view or a named query it stores the result, as `#@ persist` there does: `name`, `freshness` and `query_metadata` are read; `inline=` and the incremental keys are `materialize-view-invalid` or `materialize-query-invalid`, and `storage=` is `materialize-retired-key`.
- **Keys:** `freshness`, `inline`, `lookback`, `merge_key`, `name`, `query_metadata`, `refresh`, `storage`, `watermark`. Closed: any other key is `materialize-unknown-key`, which fails the load.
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
- **Payload:** MOTLY tag properties. `grain` a list of the dimensions to store the measure at; `name` the quoted table name, whose container places it; `storage` a destination name; `freshness.window`, `freshness.max` and `freshness.fallback` as on `#(materialize)`. The retired `namespace=`, in any case, fails the load as `rollup-retired-key`, with the `name=` to write.
- **Keys:** `freshness`, `grain`, `name`, `storage`. Closed: any other key is `rollup-unknown-key`, which fails the load.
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
- **Payload:** MOTLY tag properties, one test per note. On a named query: an expectation (`expect.rows`, `expect.file`, `expect.empty`, or `expect.refused`/`expect.error`), `tolerance.*`, `cases`. On a dimension or measure: `unique`, `not_null`, `accepted_values`, `relationships`, `range.*`, `where`. On a source: `unique=[…]`, `not_null=[…]`, `relationships.fields`/`relationships.to`, `rows.*`, `recency.*`, `where`. Anywhere: `use`, `on`, `severity`, `max_failures`, `tags`, `now`, `timezone`, `skip`, `xfail`, `name`, `description`, `audience`, `run_as`, `givens.*`, `fixtures`, `fixture_rows`, `limit`.
- **Keys:** `accepted_values`, `audience`, `cases`, `description`, `expect`, `fixture_rows`, `fixtures`, `givens`, `limit`, `max_failures`, `name`, `not_null`, `now`, `on`, `range`, `recency`, `relationships`, `rows`, `run_as`, `severity`, `skip`, `tags`, `timezone`, `tolerance`, `unique`, `use`, `where`, `xfail`. Closed: any other key is `test-unknown-key`, which fails the load.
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
- **Payload:** MOTLY tag properties: Malloy's `persist` directive. On a source, `#@ persist` is a synonym of `#(materialize)`: its own `#@` lines are read as the `#(materialize)` line they mean, under that route's rules, codes and messages. Publisher's keys on it (`name=`, `refresh=`, `freshness.*`, `watermark=`, `merge_key=`, `lookback=`, `query_metadata`) warn `deprecated-persist-keys` on a source, and fail the load as `persist-retired-key` on a view or a named query; write them on `#(materialize)`. The retired `preaggregate` directive (`#@ preaggregate`, `#@ -preaggregate`) fails the load as `preaggregate-retired`, with the `#(rollup)` line to write instead.
- **Keys:** `freshness`, `lookback`, `merge_key`, `name`, `persist`, `query_metadata`, `refresh`, `storage`, `watermark`. Closed: any other key is `persist-unknown-key`, which fails the load.
- **Retired keys** (`persist-retired-key`, which fails the load):
  - `sharing=`: set materialization.scope in publisher.json; a source no longer chooses its own sharing.
  - `schedule=`: set materialization.schedule in publisher.json; a source no longer sets its own schedule.
  - `partition=`: remove it: partition= is not supported, and the stored table is written unpartitioned. It was a layout choice only, so the cost is scan time; what each caller sees is unchanged.
  - `realization=`: remove it: every table is built by CREATE TABLE AS SELECT.
- **Does not parse:** `persist-unparseable`, which fails the load.
- **Before a statement that declares two or more fields:** `persist-invalid`, which fails the load.

<!-- annotation-reference:end -->
