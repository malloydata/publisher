---
name: malloy-document
description: 'Add documentation with #(doc) tags to Malloy models so fields and sources are described in plain language. Use when user asks to "add documentation", "add doc tags", "document the model", or wants fields and sources described for natural-language search and discovery. For runtime filters, declare given: parameters (see the malloy-model skill); #(filter) is deprecated. Filters are a runtime/modeling construct (governance, latency, correctness), not a documentation tag.'
---

<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Documenting a Malloy Model

Add `#(doc)` tags to describe sources and fields in plain language so they are easy to find and understand:

| Tag         | Purpose                                                                    | Goes on                                |
| ----------- | -------------------------------------------------------------------------- | -------------------------------------- |
| `#(doc)`    | Plain-language description for natural-language search                     | source, dimension, measure, view, join |
| `#(filter)` | Deprecated. Never add one; declare a `given:` instead (see `malloy-model`) | source                                 |
| `#(index)`  | Puts the dimension's values in value search (see below)                    | dimension                              |

`#(doc)` is a standard Malloy annotation. It documents a field or source with a human-readable description that downstream tools can surface and search against.

## #(doc) Tag

Add before any source, dimension, measure, view, or join. When multiple fields share a keyword, use it once as a block header. Tags and field names are indented under the keyword; tags go on the line(s) directly above the field they annotate.

**Tag ordering** (when a field has multiple tags): `#(doc)` → render tags (`# currency`, `# label`, etc.) → field name. Separate each field group with a blank line:

```malloy
#(doc) Customer who placed the order
join_one: users with user_id

dimension:
  #(doc) Date the order was placed (UTC)
  order_date is created_at::date

measure:
  #(doc) Total revenue from all orders in USD
  # currency
  revenue is sum(total)
```

**A description longer than one line is one block.** Open it with `#|(doc)` on its own line, put the text on the lines after it, and close it with `|#` on its own line, just above the field. Malloy attaches the whole block as one description. Do not stack several `#(doc)` lines. A short description stays a one-line `#(doc)`.

**One annotation per line.** After `#(index)` (or any tag route), the rest of the line is read as tag properties, and a `#` starts a comment, so `#(index) #(doc) "…"` documents nothing. Publisher fails the load on it: put `#(doc)` on its own line.

### `#(index)`: values for value search

`#(index)` on a dimension puts its distinct values in value search, so a question that names a value ("orders from Denver") finds the field that holds it. Write it exactly `#(index)`, on its own line, on a dimension only. Its keys are `refresh=` (`"full"` or `"incremental"`), `freshness.window=` (a whole number and one unit, such as `"24h"`) and `freshness.fallback=` (`"live"` or `"refuse"`). Anything else, or another value, fails the load, naming the line and the fix: `#(index_values)` (write `#(index)`), a bare word such as `#(index) primary_key` (a primary key is declared with `primary_key:` on the source), an unknown key such as `n=`, and `#(index)` on a measure, a view or a join.

```malloy
dimension:
  #(index)
  #(doc) City the store is in
  store_city is city
```

**Index what people say, not a code.** When users ask about "Packers" and `team_code` stores `GB`, tag the team name. An indexed code can return a wrong match: with two-letter country codes indexed, a search for "Canada" returned `US`. When the data stores only codes, add a dimension that spells them out and tag that one: `state_name is code ? pick 'Ontario' when 'CA-ON' pick 'New York' when 'US-NY' else code`. In one test over state codes, "New York" returned `US-NY` and about ten unrelated codes; over names, each place returned only itself. Say what the codes mean in the code field's `#(doc)`, and tag it only when people type the code.

**A local index keeps at most 5,000 values per dimension**, the ones on the most rows. A search for a value it left out returns a wrong near match or nothing, never an error. So count the values before you tag:

```malloy
run: observations -> { aggregate: names is count(species_name) }
```

At 5,000 or fewer, tag the dimension. Over 5,000, use the first of these that fits:

1. **Tag the name where the facts use it, not on the full lookup table.** Each name is on one row of a lookup table, so "the most rows" picks nothing useful there. One bird taxonomy has 17,064 names: the index kept 5,000 and lost a very common bird. Only 919 of the names occur in the sightings, and a dimension on that source indexed them all. Take the tag off the lookup table, unless people search that source on its own: a search scoped to it finds no values without the tag. Then keep the tag there too, and raise the limit as in 3.

   ```malloy
   source: observations is duckdb.table('data/observations.parquet') extend {
     join_one: species on species_code = species.species_code
     dimension:
       #(index)
       #(doc) Common name of the bird that was seen
       species_name is species.common_name
   }
   ```

2. **For local work, index a slice.** Do this too when a source is too large to read in 60 seconds, however few values the field has. Filter the source on a given whose default keeps every row, so other queries do not change: `given: REGION :: filter<string> is f''` and `where: region ~ $REGION`. A file that declares a given starts with `##! experimental.givens`. Then list the slice in the server's own `publisher.config.json`, and restart:

   ```json
   "retrieval": { "dimensionValues": { "givens": {
     "storefront": { "REGION": ["West"] }
   } } }
   ```

   Each listed value is a read of its own that keeps up to 5,000, and a package may list at most 50 combinations. Write each value the way the data stores it: one that matches no rows indexes nothing, with no warning. This file is never published with a package, so it changes only your local index.

3. **Raise the limit** in the package's `publisher.json`: `"retrieval": { "fcj": { "valueCap": 20000 } }`. Every value more is read from the database and, with an embedding provider, sent to it. Stay under 100,000, the most rows a query may return by default (`query.maxRows`): a longer read fails and indexes nothing.

**One read may take 60 seconds, and all the reads of a build 300 seconds.** A field with four values still reads its whole source, so on a very large table it can run out of time and index nothing. Index a slice, as in 2.

**Check what the index holds.** The server log line "Built the search index" lists, under `report.values`, the dimensions that were `cut` at the limit, `skipped` (not read, with the reason and often the fix) and `failed` (out of time or the server was busy: read again later). Listing givens as in 2 gets a skipped source indexed when it filters on a given with no default, or when its only gate is an `#(authorize)` or an `#(access_filter)` of the form `column = $GIVEN`. Any other gated source is never indexed (one with a secure given or another kind of filter, or a gated one that joins a source with a lock or a secure given): its values are read when a search asks, with the caller's `givens`, up to 2,000 in no set order. Then search for a value you know with a `dimensional_value` target scoped to the source. The first search after a restart can come back empty while the index builds: search again after a few seconds. Full rules: docs/configuration.md, "Dimension value search".

### Writing Doc Strings for Retrieval

Doc strings power natural-language search: users type plain-English questions and the system matches against your `#(doc)` strings. Write descriptions that match how analysts would search:

- **Include business meaning**, not code mechanics: what it represents, not how it's implemented
- **Include units** (USD, count, percentage): a unit is part of what a number means. For counts, name the unit being counted and say whether it counts distinct entities or events: "total students enrolled" on a subject×term-grain measure counts enrolments, not students, and a student taking four subjects counts four times. If the model cannot answer the distinct-entity version, say so in the doc.
- **List a categorical field's values only while the list stays short** (roughly ten or fewer). A handful of values makes a description concrete; past that, say what the field captures instead, because the dump crowds out the meaning and goes stale the moment someone adds a value. Treat ten as a rule of thumb, not a hard cap.
- **Avoid Malloy jargon**: never use "filterable", "groupable", "dimension", "measure", "aggregation"

**Good examples:**

- `#(doc) Total revenue from completed orders in USD` matches "what was our revenue?"
- `#(doc) Customer signup date (UTC)` matches "when did the customer join?"
- `#(doc) Order status: pending, processing, shipped, delivered, cancelled` matches "what are the order statuses?"

**Bad examples:**

- `#(doc) Filterable dimension for order status`: no analyst searches for "filterable"
- `#(doc) Groupable by region`: "groupable" is a system concept
- `#(doc) Aggregation of total sales`: "aggregation" doesn't match natural queries

### Mark conventions as conventions

A `#(doc)` must let a reader tell a **measured fact** from a **choice someone made**. Any dimension or measure encoding a threshold, bucket boundary, or business definition that the user did not explicitly confirm must say so in its own doc string:

```malloy
// WRONG - a chosen cutoff stated as fact
#(doc) Popularity band: Hit (70+), Popular (40-69), Moderate (15-39), Obscure (<15)

// RIGHT - the choice is visible and auditable
#|(doc)
Popularity band: Hit (70+), Popular (40-69), Moderate (15-39), Obscure (<15).
70 follows the source dataset's own high-popularity cutoff; 40 and 15 are
working boundaries for this model, not settled by the data.
|#
```

These are governed models: a threshold nobody confirmed is an assumption, and an unlabeled assumption reads as a fact to everyone downstream, including the agents that answer questions from these docs. The hedge in the `#(doc)` is the artifact-time record; the "Flag Ambiguous Descriptions" table below is the conversation-time surface for getting them confirmed, and `modeling-notes.md`'s "Open decisions" section (see `skill:malloy-modeling`) is where they wait for a subject-matter expert.

Do not hedge measured facts: `avg_energy is avg(energy)` needs no caveat. Hedge only where a domain expert could reasonably choose differently.

## #(filter): deprecated, see `malloy-model`

`#(filter)` is deprecated. Never add a `#(filter)` annotation: every use, including `required`, `implicit`, and date/number ranges, has a `given:` form. See `skill:malloy-model` § Parameterizing sources with `given:`.

`#(filter)` is also a `#(...)`-shaped annotation, but unlike `#(doc)` it's a **runtime/modeling construct**: it shapes governance, query latency, and correctness, not discoverability. How to read and migrate an existing one lives in `malloy-model` § Legacy: reading an existing `#(filter)` model.

One rule worth knowing here: a filter the model reads lives on the source, never on the consumer. Ad-hoc reports and notebooks that import a source inherit its givens automatically, and import them by name rather than re-declaring them. A notebook or dashboard may declare a `given:` of its own for a control only its own tiles read, and nothing else.

## `internal:` and `private:`: column-level access in a source

`#(doc)` describes what's exposed. Two access modifiers control what's exposed in the first place, and both live **inside** a source's `include {}` block. They are about the source's public API and data sensitivity, not about documentation, so reach for them when curating which columns callers can pick.

| Mechanism   | Layer                                        | Why you reach for it                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| ----------- | -------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `internal:` | Inside a source (one column in `include {}`) | The column **isn't part of your model's public API**. Common reasons: data is messy (empty/garbage, raw JSON, duplicates), or a documented derived dimension already supersedes it, or the raw column exists only to be joined on / referenced internally and shouldn't appear as a dimension callers can pick. The data may be perfectly fine, it's just not what you want exposed. This is curation, not access control: a caller's query can still read the column through its own `extend` or `include`. |
| `private:`  | Inside a source (one column in `include {}`) | The **data is sensitive**: SSN, raw credit card, password. Governance / security concern; unlike `internal:`, it blocks callers' queries from reading the column.                                                                                                                                                                                                                                                                                                                                            |

In one sentence: **`internal:` and `private:` shape what's inside a source's public API; `#(doc)` describes the fields you do expose.**

## `#(classification)`: what a field _is_, in the policy's words

When a package has an access or data-handling policy, every published dimension and measure should say which class of data it carries, so an agent sees the class before reading the field and a review can check each surface against the policy. One annotation on the field, after the closing parenthesis: one quoted class, or a quoted, comma-separated list when the field sits under several regimes:

```malloy
#(doc) Social security number.
#(classification) "phi.direct_identifier"
dimension: ssn is SSN

#(classification) "none"
measure: order_count is count()

#(classification) ["phi.direct_identifier", "gdpr.personal"]
dimension: member_ssn is SSN
```

- The vocabulary is the policy's, not Malloy's: use the class names the policy document uses (`phi.direct_identifier`, `confidential`, `pci.pan`), and `none` for a field the policy has nothing to say about. Publisher checks only the shape: quoted, and a list in `["a", "b"]` form like every other list-valued annotation. One `#(classification)` per field; an unquoted or space-delimited value warns `classification-unread`.
- Write the value after the route. `#(classification "phi.clinical")` compiles with a `malformed-route` warning and declares nothing.
- Classify a field where it is declared; the classes ride every join to it, survive `extend` and `rename:`, and a field derived from it (`dimension: x is y`, `concat(y, …)`, `count(y)`) inherits them, as the union over everything it reads. Declare classes on a derived field only to override the inherited set (a year derived from a birth date is a quasi-identifier, not a direct one).
- `#(carries) ["<class>", …]` on a source line lists every class a caller may reach from that source. A field with any class off the list, or no class, is a leak, and a leak refuses the package load, so write it on each entry point next to its `#(authorize)` and classify everything it exposes. It is also checked per query: a caller query that reads a field with no class or a class off the list (through `extend`, a join it writes, or a source it declares) is refused with a 400, and a caller cannot write `#(classification)` or `#(carries)` in a query.
- `GET …/packages/{pkg}/classification` returns each published entry point's `#(carries)` and its field count by class, for a scorecard or a CI check.
- Once any field in a package is classified, Publisher warns (`classification-coverage`) about every published field that is not, so classify a package all at once rather than one source at a time. A field under `private:` is never reachable, and an `internal:` field is not demanded one at load; but under `#(carries)` a caller query that reads an `internal:` field through `extend` is refused unless its class is on the list, so classify any `internal:` field a caller could read.
- It changes nothing about what a query returns. Pair it with `private:` to hide a column and with `#(authorize)` / `#(access_filter)` (see `skill:malloy-model`) to control who reads a source.

### Example

A base source pulled from a messy raw table often uses `internal:` to drop raw fields from the public API, while documenting the curated columns with `#(doc)`.

```malloy
// orders_base.malloy
#(doc) Raw orders. Use orders.malloy as the entry point for analysis.
source: orders_base is conn.table('orders_raw')
  include {
    public: id, customer_id, order_date, total
    internal: raw_json_payload, deprecated_status_code, _temp_dedup_marker
  }
  extend {
    primary_key: id
  }
```

```malloy
// orders.malloy
import "orders_base.malloy"

#(doc) Order analysis. Use for revenue, fulfillment, and customer-order joins.
source: orders is orders_base extend {
  // joins, measures, curated dimensions
}
```

The base source stays fully queryable (`run: orders_base -> { ... }` still works); `internal:` only governs which columns appear as public dimensions callers can pick.

## Annotating Columns in Include (Experimental)

With `##! experimental.access_modifiers`, you can add `#(doc)` tags to raw table columns inside `include` blocks. This documents columns without redefining them as dimensions.

```malloy
##! experimental.access_modifiers

source: orders is conn.table('orders') include {
  public:
    #(doc) Order line item identifier
    id

    #(doc) Customer email address
    email

    #(doc) Order status: pending, shipped, delivered
    status

  // internal: only for verified noise (empty cols, raw JSON blobs, duplicates)
}
extend {
  // ... dimensions and measures
}
```

**When to use:**

- Documenting raw columns without creating explicit dimensions
- Curating which columns are public vs internal

## Source-Level Documentation

Document **when to use** a source, not what it contains. Dimensions and measures can already be searched directly, so the source-level `#(doc)` should describe what questions/analyses this source answers.

**Base source files:** Document what the table represents.

```malloy
#(doc) Customer records with demographics and segmentation. One row per customer.
source: customers is conn.table('sales.customers') extend { ... }
```

**Source files:** Document what analytical questions the source answers.

```malloy
#(doc) Customer health analysis. Use for retention, segmentation, churn risk, and lifetime value. For order-level analysis, use order_analysis instead.
source: customer_health is customers extend { ... }
```

**Best practices:**

- Add `#(doc)` to all base source and joined source definitions
- Base source docs: describe what the table is (one row per what)
- Source docs: describe what questions/analyses the source answers
- Documentation happens per-source-file, not in one monolithic file

## Flag Ambiguous Descriptions

After writing `#(doc)` tags, present any that required judgment to the user for confirmation:

| Field    | Proposed doc                                | Confidence | Uncertainty                                       |
| -------- | ------------------------------------------- | ---------- | ------------------------------------------------- |
| `total`  | "Total order amount in USD"                 | Medium     | Could be gross or net, verified with sample query |
| `status` | "Order status: pending, shipped, delivered" | High       | Values confirmed via a query of distinct values   |

Only flag fields where the description required assumptions about business meaning, units, or valid values. When in doubt about valid values, run a quick query against the data to confirm them before writing the description. Use `get_context` to ground yourself in the package's sources and fields and `execute_query` to check distinct values, for example `run: source -> { group_by: status }`.

## Done

Step complete. Output: `#(doc)` tags added to all public fields and sources.
