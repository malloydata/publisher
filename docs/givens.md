<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Givens (Runtime Parameters)

> What this is: the base runtime-parameter mechanism that powers notebook filter controls,
> [row-level access](row-level-access.md), and [`#(access_filter)`](authorize.md) gates.
> Runnable example: [examples/governed-analytics](../examples/governed-analytics).

> **Operating model.** Publisher is a microservice. It runs locally with your own permissions, or
> inside your cloud behind the gateway or application that authenticates your users; it does not
> authenticate anyone itself. The controls on this page are evaluated against what each request
> carries, so they enforce your policy only when that gateway authenticates the user, sets the
> givens from the verified identity, and is the only way to reach Publisher. See
> [the operating model](security-posture.md#operating-model-a-microservice-behind-your-gateway).

Givens are Malloy's native mechanism for declaring runtime parameters on a model — one typed value a caller supplies at query time — and the base primitive Publisher builds several features on top of. A model declares a `given:`, queries reference it as `$name`, and the caller supplies a value (or the declared default applies). Publisher introspects declared givens, exposes them through the API, renders inputs in the notebook UI and the model Explorer, and forwards values to Malloy's runtime.

For the authoritative Malloy reference (semantics, supported types, scoping rules), see [Malloy: Givens](https://docs.malloydata.dev/documentation/experiments/givens).

## What givens power

Givens are deliberately simple; the leverage is in what they enable. Jump to the application you care about:

| Application                              | What it does                                                                                                                                                                                                                                                 | Where                                   |
| ---------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | --------------------------------------- |
| **Interactive filters**                  | Each declared given is a typed input that becomes a control — text box, multi-select, date picker, checkbox — in the notebook UI, where changing one re-runs the cells, and in the model Explorer.                                                           | [Notebook UI](#notebook-ui), below      |
| **Row-level filtering & access control** | A source scopes its own rows by a caller-supplied given (e.g. per-tenant), optionally made mandatory with a gate so callers can't opt out.                                                                                                                   | [Row-level access](row-level-access.md) |
| **Source authorization**                 | `#(authorize)` decides whether a caller may reach the source at all and refuses with a 403; `#(access_filter)` is grafted as a row filter, so a caller it matches nowhere gets a normal 200 with zero rows. A 403 also covers either gate failing to attach. | [Authorize](authorize.md)               |

> **Here for access control?** Givens are just the values your gates read. Skim [Declaring Givens](#declaring-givens) for the syntax, then go to [Authorize](authorize.md) to gate a source, or [Row-level access](row-level-access.md) to scope which rows a caller sees. Both enforce policy only behind a trusted tier that sets givens from verified identity — givens are caller-asserted.

> **Runnable example.** [`examples/governed-analytics`](../examples/governed-analytics) is one small
> package that exercises all three applications. It declares filter-control givens in
> [`orders.malloy`](../examples/governed-analytics/orders.malloy) and renders their controls in
> the [`governed-analytics`](../examples/governed-analytics) package; the same package backs the
> [authorize](authorize.md) and [row-level](row-level-access.md) docs.

## Declaring Givens

Givens are an experimental Malloy feature. Enable them once at the top of the model, then declare each given as a top-level statement before the source that uses it:

```malloy
##! experimental.givens

#(description="Product category to spotlight")
given: category :: string is 'Footwear'

#(description="Minimum retail price to include (USD)")
given: min_price :: number is 0

source: spotlight_products is duckdb.table('data/products.parquet') extend {
  primary_key: product_id
  measure: product_count is count()

  view: by_name is {
    where: category = $category and retail_price >= $min_price
    select: name, brand, retail_price
    order_by: retail_price desc
    limit: 10
  }
}
```

A given has a name, a Malloy type, and an optional default. Queries reference the value with `$name`. When a caller supplies an override, Malloy substitutes the supplied value; otherwise the declared default applies.

### Supported Types

| Type          | Example declaration                                                | Use case                             |
| ------------- | ------------------------------------------------------------------ | ------------------------------------ |
| `string`      | `given: category :: string is 'Footwear'`                          | Exact-match dimension values         |
| `number`      | `given: min_price :: number is 0`                                  | Numeric ranges, thresholds           |
| `boolean`     | `given: include_returns :: boolean is false`                       | Toggle predicates                    |
| `date`        | `given: cutoff :: date is @2024-01-01`                             | Date thresholds                      |
| `timestamp`   | `given: since :: timestamp is @2024-01-01 00:00:00`                | Timestamp thresholds                 |
| `timestamptz` | `given: since :: timestamptz is @2024-01-01 00:00:00::timestamptz` | Zone-aware timestamp thresholds      |
| `string[]`    | `given: GROUPS :: string[]`                                        | Several values, read with `in`       |
| `filter<T>`   | `given: REGION :: filter<string> is f''`                           | First-class Malloy filter expression |

An **array given** holds several values of one scalar type: `given: GROUPS :: string[]`, read with
`in` (`where: org_id in $GROUPS`). It is what an `#(access_filter) org_id in $GROUPS` gate reads (see
[row-level-access.md](row-level-access.md#row-level-access-control)). A non-empty literal default
works (`given: G :: string[] is ['a', 'b']`), but an empty one does not: `is []` is a compile error
(`unexpected ']'`). Declare the given with no default instead. A gate's given may carry no default at
all. To let a caller pass a Malloy filter expression rather than a list, use `filter<string>` and send
an expression such as `Footwear, Outerwear`.

The `timestamptz` cast is not decoration. A bare `@2024-01-01 00:00:00` literal is a `timestamp`,
so using it as a `timestamptz` default fails to compile with a type-mismatch error. Declaring the
given with no default at all also works.

A query, notebook cell or dashboard tile that reads a given with no default still loads with its package; it is refused only when it runs without a value for that given.

### Annotations

A given's helper text is presentation, so under the [prefix rule](annotation-rules.md#1-the-prefix-rule)
it is a plain tag, `# description="…"`, beside the other control tags (`label`, `control`,
`rangeMin`, `rangeMax`, `suggest`):

```malloy
# description="Earliest report date to include"
given: report_after :: date is @2024-01-01
```

The server reads it off the declaration and returns it as `Given.description`, and the report builder
writes this form. It compiles clean.

`#(description="…")`, the app-route spelling, is deprecated
([publisher-v1.md](publisher-v1.md#model-annotations)). Malloy reads an annotation's route from the
sigil to the first whitespace, so a description of more than one word makes the route
`#(description="Earliest` and the compiler warns `malformed-route` on every compile.

**What the Console renders today.** The Console's given control still draws its helper text from the
raw `#(…)` annotations, not from `Given.description`, so today only the deprecated spelling shows
helper text there, and the examples on this page still carry it for that reason. Until the control
reads `Given.description`, a model that wants helper text in the Console and a clean compile can
carry both; they are read independently and neither overwrites the other.

| Spelling                                                                  | Compiles                  | Console helper text                                                  |
| ------------------------------------------------------------------------- | ------------------------- | -------------------------------------------------------------------- |
| `# description="Earliest report date to include"`                         | clean                     | none yet; returned as `Given.description`                            |
| `#(description="Earliest report date to include")` (deprecated)           | warns `malformed-route`   | renders                                                              |
| `#(doc) Earliest report date to include`                                  | clean                     | renders as `doc) Earliest report date to include`                    |

## How It Works

When a query executes, Publisher forwards declared and supplied given values to Malloy's runtime:

1. Caller supplies givens as a `{ name: value }` map (request body, query string, or MCP tool argument).
2. Publisher passes the map to Malloy via `runnable.run({ givens })` (query execution) or `queryMaterializer.getSQL({ givens })` (compile-to-SQL).
3. Malloy substitutes the values inline when evaluating `$name` references.
4. Unset givens fall back to their declared defaults.

There is no Publisher-side query rewriting (no `+ { where: ... }` refinement). The substitution happens entirely inside Malloy.

### Accepted JS Shapes

Givens are typed in Malloy, but the wire format is JSON. The mapping is:

| Malloy type      | JS / JSON shape                                         |
| ---------------- | ------------------------------------------------------- |
| `string`         | `"Footwear"`                                            |
| `number`         | `42`                                                    |
| `boolean`        | `true` / `false`                                        |
| `date`           | `"2024-01-01"` (ISO date string)                        |
| `timestamp`      | `"2024-01-01T12:00:00Z"` (ISO timestamp)                |
| `timestamptz`    | `"2024-01-01T12:00:00Z"` (ISO timestamp)                |
| `string[]`       | `["acme", "globex"]` (an array of the element's shape)  |
| `filter<string>` | `"us-east, us-west"` (Malloy filter syntax as a string) |

See the [Malloy accepted JS shapes table](https://docs.malloydata.dev/documentation/experiments/givens#accepted-js-shapes) for the full list.

### Validation and errors

Malloy validates supplied givens when it prepares the query: an unknown given name (a typo, or a name the model doesn't declare) and a value that doesn't fit the given's declared type both throw a `runtime-given-*` error, which the publisher maps to a **400** with Malloy's message (unknown names come with a "did you mean?" hint).

A `filter<T>` value is checked by the publisher itself, after the authorize check and before the query runs: a value that doesn't parse as a `T` filter gets a **400** that names the given, quotes the parser's reason, and says how to fix it.

There is one exception. On a source guarded by `#(access_filter)`, the authorize check runs first and binds the full supplied givens map, and it fails closed: a bad given (unknown name _or_ wrong-typed value) makes that check throw and the gate denies, so the request returns **403** rather than 400. That looks like access denied, not validation. If a gated query returns 403 unexpectedly, check the given names and values against the model before assuming it's a permission problem.

The `/compile` endpoint (with `includeSql: true`) follows the same handling: a bad given is surfaced rather than silently omitting `sql`.

A given the entry model does not surface, but that some gate reads, is withheld from the query so the gate can still see it. It is not withheld when the query itself also reads a given of that name, for example a `where:` on a source imported from another file that declares its own `HIDE` with a default. Withholding it there would run that `where:` at its default and ignore the value the caller sent, so the request returns a **400** (`unknown given`). To fix it, import the given at the entry model so the query can bind the caller's value.

### A gate's givens must be on the gating model's own surface

There is no longer a separate "whole-source (given-only)" gate class — every `#(access_filter)` gate is a
row filter, compiled into the query at **package load** rather than evaluated by a separately-probed
condition at request time. That makes it stricter about where its givens live: a given the gate
references that is not on the gating model's own surface is refused at load, rather than silently
guessed at or deferred to request time. Malloy merges a `given:` declaration only one `import` hop
into a model's namespace, so declare the given on the gating model, importing it by name if it lives
elsewhere (`import { NAME } from "…"`).

## API

### Introspection

Givens declared on a model appear on `CompiledModel.givens` and on each `Source.givens` in the API response. The bundled `governed-analytics` package publishes its surface through [`index.malloy`](../examples/governed-analytics/index.malloy), which imports `orders.malloy` and exports `sales`, so address the API at the surface file — `orders.malloy` is off it and answers 404. Givens declared in an imported file reach the surface unchanged:

```json
{
  "givens": [
    {
      "name": "REGION",
      "type": "filter<string>",
      "annotations": [
        "#(description=\"Region to focus on — leave empty for all regions\")"
      ]
    },
    {
      "name": "MIN_AMOUNT",
      "type": "number",
      "annotations": [
        "#(description=\"Only include orders at or above this amount (USD)\")"
      ]
    }
  ]
}
```

Callers use this metadata to render input widgets without out-of-band knowledge of the model.

### REST Endpoints

**Execute a model query** — `POST /api/v0/environments/:env/packages/:package/models/:model/query`

```json
{
  "query": "run: sales -> by_region",
  "givens": {
    "REGION": "us-east",
    "MIN_AMOUNT": 500
  }
}
```

**Compile Malloy source** — `POST /api/v0/environments/:env/packages/:package/models/:model/compile`

```json
{
  "source": "run: sales -> by_region",
  "includeSql": true,
  "givens": { "REGION": "us-east" }
}
```

**Execute a report cell** — a report's tile, or a legacy `.malloynb`'s code cell, runs through the query endpoint above: its `run:` statement as the `query`, which for a `.malloynb` cell is the `runQuery` the reports read serves on it, and the report's path as the model, with `givens` in the body. Every cell of a `.malloynb` compiles into that one model, so every cell takes the notebook's givens. That works over REST and in the report panel MCP `show_report` draws; the MCP `execute_query` tool does not take a `.malloynb` path.

### MCP Tool

The `execute_query` tool accepts a `givens` parameter on the same wire shape:

```json
{
  "environmentName": "examples",
  "packageName": "governed-analytics",
  "modelPath": "index.malloy",
  "query": "run: sales -> by_region",
  "givens": {
    "REGION": "us-east"
  }
}
```

## Notebook UI

This is the **interactive-filters** application of givens: each given is a typed input that becomes a control, chosen automatically from its Malloy type. Declare the parameters once on the model and the UI gives your users the controls for them, with no per-notebook wiring. When a notebook's model declares givens, the Publisher UI automatically renders a Parameters panel above the notebook content, one widget per given:

![A notebook Parameters panel with REGION and MIN_AMOUNT controls generated from the model's givens](screenshots/givens-parameters-panel.png)

Change a control and every cell re-runs with the new value, no reload and no rewiring:

![Typing into the Parameters panel re-runs the notebook's dashboard live](screenshots/givens-live.gif)

The example above ships in Publisher's default `examples` environment — open [`examples/governed-analytics`](../examples/governed-analytics/) to try it.

The model Explorer shows the same Filters panel whenever the model it opens declares givens, and sends the values with every Run, so a source gated on a given can be explored from the Console. See [Explorer: filters](explorer.md#filters).

| Malloy type                                                | Widget                                                                                                                                                |
| ---------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------- |
| `number`                                                   | Numeric input with × clear                                                                                                                            |
| `boolean`                                                  | Checkbox                                                                                                                                              |
| `date`, `timestamp`, `timestamptz`                         | Date picker with native clear                                                                                                                         |
| `filter<date>`, `filter<timestamp>`, `filter<timestamptz>` | Time-range control: Today, last 7/30/90 days, last 12 months, or a custom range of days; a single day keeps the date picker                           |
| `filter<boolean>`                                          | Dropdown of true and false; blank uses the model's default, so no filter when that is `f''`. Other spellings, such as `not true`, keep the text input |
| `string`, `filter<…>`, anything else                       | Text input with × clear                                                                                                                               |

The UI can also render a two-handled range slider for a `filter<number>` and a
single- or multi-pick dropdown for a `filter<string>`, driven by the `label`,
`control`, `rangeMin`, `rangeMax` and `suggest` fields on a given, which the
server derives from the declaration's own tags (`# label="…" control="select"
range_min=0 range_max=250 suggest { … }`). Where those fields are absent the
control degrades to its row in the table rather than failing. A slider,
dropdown or time-range control appears only where it can represent the filter
faithfully: a `filter<number>` holding a half-open range or a negation, a
`filter<string>` holding anything but a plain list of values, or a date filter
holding anything but a preset window or a range of whole days, keeps the text
box rather than showing a control that would rewrite the author's filter on
first use. The custom day range is inclusive on both ends as picked, and encodes
Malloy's half-open `A to B` by writing the day after the last one.

A dropdown's option list comes from its `suggest` query, which runs on the same
governed endpoint as everything else. When the source it reads is gated by an
`#(access_filter)` expression or scoped by a source-level `where:` that reads a
given, the server names those givens on the suggest (`suggest.givenNames`), and
the UI sends the current values of exactly those with the option query: enough
for a gated source's options to load, and no more, so the list still does not
depend on the page's other filters and is cached across them.

A generated suggest (`suggest { source=… dimension=… }`) fetches the first
1,000 values in order. When the dimension has more, the dropdown says so, and
typing searches the whole dimension on the server instead of filtering those
1,000: after a 250ms pause it runs the same suggest with a case-insensitive
"contains" on the dimension (`strpos(lower(dim::string), '…') > 0`, which every
dialect compiles), returning up to 200 matches. The typed text is a plain string
literal, so quotes, backslashes and pattern characters are matched as written.
A list of 1,000 or fewer is filtered in the browser and sends nothing more. A
named suggest (`suggest { query=… }`) is a whole query with nowhere to add a
condition, so its list is filtered in the browser; when it comes back at the
server's 1,000-row cap, the dropdown says the list is partial and that a value
not listed can still be typed.

`#(description="...")` annotations render as MUI helper text beneath the input (the Console does
not yet render the `# description="..."` tag; see [Annotations](#annotations)). A
**Reset** button appears next to the "Filters" heading whenever the controls
differ from where the document starts them: a value typed, picked, or carried in
by the URL, or a starting value cleared. A value the document itself starts with
(`## artifact { givens { … } }`) is already the reset state, so it shows no
Reset on its own. Whether an empty parameter (`?REGION=`) counts as a value
depends on the type: for a `string` or a `filter<…>` the empty string is a real
value (the empty filter, i.e. "All"), so it does; for a `number`, `boolean` or
date type there is no empty value to mean, so it reads as unset.

Reset clears every control, and a cleared given is left out of the request
entirely rather than sent as an empty value. A given declared with a default
then runs on that default. For one declared **without** a default, what an
omitted given does is a property of the model, not of Reset: see
[Row-level access](row-level-access.md) for the case where that matters most.

Reset restores a notebook's own starting values where a notebook has them, but
nothing populates those yet, so today clearing is all it does. Either way it is
not "back to how I found it": a notebook opened from a shared link starts on the
link's values, and Reset discards those too.

## Coming from `#(filter)`

`#(filter)` is deprecated. Do not add one to a model, not even for `required`,
`implicit`, or a date or number range: each of those has a `given:` form, listed
below. Existing `#(filter)` models still run, and this section is for migrating
them.

A package with a source that declares `#(filter)` lists that source in its
package `warnings` (one warning per source, `filter-deprecated`), as
it lists each `.malloynb` notebook, so a client can say on the package what is
left to migrate.

`#(filter)` is read by the route registry ([annotation-reference.md](annotation-reference.md)):
written above a `source:` statement, with the keys `name`, `dimension`, `type`,
and the bare flags `implicit` and `required` (`required`, never `required=true`).
Keys and flags are read in any case, as they always were. A note that sets
another key, has a bad value or sits anywhere else warns `filter-unknown-key`,
`filter-bad-value` or `filter-misplaced`, and one read as written that is not tag properties
(`dimension=a.b`) warns `filter-unparseable`; the package still loads, and a
later release may fail it.

Two other spellings are not `#(filter)` at all. A field's JSON
`#(filter) {"type": "Star"}` (or `"Retrieval"`, `"DateMinMax"`, `"Boolean"`) and a
model file's `##(filters) ["source.dimension", …]` configured a notebook's filter
bar, which Publisher no longer has. Each warns (`filter-misplaced` on the field,
`filters-deprecated` on the model). Converting the notebook to a [report](reports.md)
replaces them: declare a `given:` for each filter, and the report renders it as
a control bound on its tiles.

The notebook's Filters panel is gone, so a model that relied on `#(filter)` or
`##(filters)` annotations is no longer filterable from a notebook, and one with
a `required` filter cannot be satisfied there at all. `#(filter)` still works
everywhere else. `#(filter)` is not a security boundary against caller-authored query text or `bypassFilters`; use givens + `#(authorize)`. This is the UI half of the migration.

There is no automatic conversion, because the two mechanisms are different
shapes. A `#(filter)` annotation marks an existing dimension as filterable and
the server builds the `where:` clause. A given is a declared parameter that the
model itself uses, so you write the `where:` yourself and gain control over what
it means.

A source annotated like this:

```malloy
#(filter) dimension=region type=in
#(filter) dimension=amount type=greater_than required
source: sales is orders_base extend { }
```

becomes two givens and one `where:`:

```malloy
##! experimental.givens

#(description="Region to focus on — leave empty for all regions")
given: REGION :: filter<string> is f''

#(description="Only include orders above this amount (USD)")
given: MIN_AMOUNT :: number

source: sales is orders_base extend {
  where: region ~ $REGION and amount > $MIN_AMOUNT
}
```

**Mind the boundary when you convert a comparison.** `type=greater_than` builds
`dimension > value`, exclusive, so writing `>=` here would quietly admit the rows
sitting exactly on the threshold that the annotation excluded. `type=less_than`
is exclusive in the same way. There is no inclusive comparator, so a `>=` filter
was already being expressed some other way and should keep whatever spelling it
had.

Things worth knowing while converting:

- **`type=in` and `type=equal` become `filter<string>`**, whose value is filter
  syntax rather than a bare value, so one control can carry several values. The
  empty filter `f''` is the natural "no constraint" starting point.
- **A `required` filter becomes a given with no default**, as `MIN_AMOUNT` is
  above. A query that omits it fails with "Given 'MIN_AMOUNT' has no value and
  no default", which is what `required` did. Where the requirement is really
  about access rather than filtering, use `#(access_filter)` instead. See
  [Row-level access](row-level-access.md).
- **An `implicit` filter becomes `#(access_filter)`**, over a given that a
  trusted tier sets, since the value comes from the system and not the reader.
- **A range (`greater_than` and `less_than` on one dimension) becomes one
  `filter<number>` or `filter<date>` given**, e.g. `where: amount ~ $AMOUNT`,
  and the caller sends a filter expression such as `>= 50`.
- **The name is the reader-facing label**, so it appears in the Filters panel
  and in the URL. `#(description=…)` supplies the helper text underneath.

### Parameters live in the URL

A notebook's parameters are part of its address. Change a control and the URL
gains `?REGION=West`; open that URL and the notebook runs with that value on its
first pass, so a filtered notebook can be linked, bookmarked, and shared.

Changing a control replaces the address rather than adding a history entry, so
Back leaves the notebook instead of walking through every value you tried.

Only the names the model declares are read from the URL, and only those are
written back, so an unrelated query parameter on the page (a tracking tag, say)
is left alone and cannot break the notebook.

A `filter<…>` given is held in the URL in Malloy's own filter syntax, escaped by
the filter parser itself, so a picked value containing a comma, a leading `-`, or
a `%` matches only itself rather than being read as syntax. A plain `string`,
`number`, `boolean` or date given is held as its own literal value.

Two things to know if you hand-edit the query string rather than letting the
controls write it.

**An empty value means "unset" for the types that have no empty value.**
`?MIN_AMOUNT=` on a `number`, `boolean` or date given leaves that given out of
the request entirely, so it behaves exactly as if you had never named it: a
given with a default runs on its default, and one without a default is simply
unset (see [Row-level access](row-level-access.md) for where that matters).
For a `string` or `filter<…>` given the empty string is a value you can mean, so
`?REGION=` keeps it and sends it.

**A `+` in a query string means a space, not a plus.** An offset pasted by hand
into a timestamp, `?SINCE=2024-01-05T10:30:00+05:00`, arrives with the `+`
already eaten. Publisher puts it back when a full date and time precede it, so
that spelling works, but a link you generate elsewhere should percent-encode it
as `%2B` rather than rely on the repair. It cannot be repaired on a bare date:
`?SINCE=2024-01-05+05:00` arrives as `2024-01-05 05:00`, which is a valid time
of day, and is read as one.

**A `date` given refuses a zone that would move the day.** A date is a calendar
day, so `?ORDER_DATE=2024-01-05T00:30:00%2B05:30` resolves to the 4th and is
refused rather than silently filtering on a day you did not write. Where the
value also carries a time and the zone leaves the day alone, as in
`?ORDER_DATE=2024-01-05T00:00:00Z`, it is read normally.

A zone on a **bare** date is refused whatever it is, and for every temporal
type, not just `date`: an offset qualifies a time of day, and a bare date has
none, so there is nothing for it to qualify. `?SINCE=2024-01-05Z` does not
resolve, and neither does the percent-encoded `?SINCE=2024-01-05%2B00:00`.

Watch the `+` here, because it changes the answer rather than just the spelling.
`?SINCE=2024-01-05+00:00` arrives as `2024-01-05 00:00`, which is a bare date
followed by a valid time of day, so it resolves to midnight on the 5th rather
than being refused.

Do **not** percent-encode it to be explicit. That is the right move for a value
that carries a time, which is what the `%2B` advice above is about, and the wrong
one here: `?SINCE=2024-01-05%2B00:00` delivers a real `+`, which makes it a bare
date carrying an offset, and that is refused. No spelling makes an offset work on
a bare date. Add the time you mean, as in `?SINCE=2024-01-05T00:00:00%2B00:00`,
or leave the date bare.

### When a cell cannot run

A cell the server refuses to run now shows "This cell could not be run" and the
reason, in place of its result. Before, the failure went to the browser console
and the reader was left with an empty space. A required given with no value, and
a `#(access_filter)` denial, both surface this way.

## Worked Example

The bundled `examples` environment ships [`governed-analytics`](../examples/governed-analytics), whose [`orders.malloy`](../examples/governed-analytics/orders.malloy) declares `REGION` and `MIN_AMOUNT` givens. Open the package in the Publisher UI:

```
http://localhost:4000/examples/governed-analytics
```

The Filters panel auto-renders above the cells with the declared defaults; change `REGION` (or `MIN_AMOUNT`) and every cell re-executes with the new value.
