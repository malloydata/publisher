<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Linear layout

A report with `layout="linear"` renders its tiles one column wide, top to bottom, in `tiles=[…]` order: a question framed in prose, a query that answers it, the next question. Everything not about placement (tiles, text tiles, givens, drill, lint) is in the skill itself.

## A linear report as tiles (the form to author)

```malloy
##! experimental.givens
##" One category at a time: how it sells across the year and which brands carry it.
##| artifact { layout="linear" title="Category review"
  tiles=[
    "intro" { kind="text" },
    "category_tiles -> revenue_trend",
    "category_tiles -> brand_ranking"
  ]
}
|##
import { order_items, products } from "storefront.malloy"

#(doc) Narrow to one product category
# label="Category" control="select" suggest { source="products" dimension="category" }
given: CATEGORY :: filter<string> is f''

##|(markdown) intro
## Category review

Pick a **Category** in the controls above and every chart below re-runs for it.
|##

source: category_tiles is order_items extend {
  # line_chart
  # label="Revenue by month"
  view: revenue_trend is sales_by_month + { where: category ~ $CATEGORY }

  # bar_chart
  # label="Top brands"
  view: brand_ranking is top_brands + { where: category ~ $CATEGORY }
}
```

- **`layout="linear"` is required** when the tag lists tiles; without it the file is read as a grid.
- `dashboard { columns }` has no effect, and a `colspan` or `break` on a tile entry is ignored with a warning (`report-tile-layout-ignored`).
- **Tiles run through the model query endpoint**, against the report's own path, like a grid's.
- **A tile grows to fit what it holds, except a table.** KPI cards and lists show in full and a chart draws at its default height. A table stops at 700px and scrolls inside its tile with its header row pinned. No tag changes that for a table tile.

## Files written as `run:` cells (retired)

An older linear form was a file of `run:` statements with `(markdown)` notes between them, under a tag with no `tiles`. Publisher no longer reads it: such a file is not a report, and the package warnings name it (`report-cells-removed`). Never write one. To bring one back, rewrite it as tiles:

1. Each floating `##(markdown)` note or `##|(markdown)` block becomes a named `##|(markdown) name` block, listed as `"name" { kind="text" }`.
2. Each `run: <source> -> <query>` becomes a `view:` on a `<source>_tiles` extension the report declares, listed as `"<source>_tiles -> <view>"`. The render tags above the `run:` move to the view; a `#"` caption becomes `# label="…"`; a `#(markdown)` note attached to the `run:` becomes a text tile, or the view's `#(doc)` (`#(markdown)` on a view fails the load). A `run:` of a named `query:` is listed by the query's name.
3. List the entries in `tiles=[…]` in reading order, keep `layout="linear"`, and delete every `run:`.

## Multiple models and cross-model joins

A report compiles with **all** its `import`s in scope, so it can import several `.malloy` models, and a tile's source can reference, and **join**, sources from different imported files. Import each model you need at the top; no re-export wrapper is required.

**When the package root holds an `index.malloy`, tiles read only what it exports.** A tile over a source `index.malloy` does not export answers 404, even when the report imports that source's file. A source the report derives from an exported one (`source: mine is customers extend { ... }`) still works. A tile's own source over a raw table (`duckdb.table(...)`) is refused. To use a source, add it to the `export { ... }` in `index.malloy`.

## Style

**Build a story.** Each query should reveal something that motivates the next one. Start broad, then drill into what is interesting. Frame questions in markdown; let queries answer them.

**No data-specific insights in markdown.** Data refreshes will make them stale.

```malloy
##|(markdown) spike_note
WRONG: will become stale when data refreshes. Revenue spiked 23% in March.
|##

##|(markdown) trend_q
RIGHT: frames the question and lets the query answer it. How is revenue trending?
|##
```

Each is a text tile, listed in `tiles=[…]` by name, for example `"trend_q" { kind="text" }`.

To add `limit`, `where`, or other options to an existing view, refine it with `+`: `my_view + { limit: 15 }`.

One query per tile, and remember a chart renders only the **first** aggregate in its result.

## Existing `.malloynb` files

Publisher no longer reads a `.malloynb` (cells delimited by `>>>markdown` and `>>>malloy`). The package loads without it and warns `malloynb-ignored`: it is not compiled, listed or served. **Do not create one.** To keep one's story, rewrite it as a `.malloy` linear report: each query cell a query tile, each markdown cell a text tile. Then delete the `.malloynb`.

## Common mistakes

| Mistake                                                                    | Fix                                                                                             |
| -------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------- |
| A tile list without `layout="linear"`                                        | Read as a grid. Write `layout="linear"`.                                                          |
| A linear tag with no `tiles=[…]`                                           | The retired cell format: no report (`report-cells-removed`). List the tiles.                    |
| `view_name { limit: 10 }`                                                  | Use `+`: `view_name + { limit: 10 }`                                                            |
| Floating `##(markdown)` prose in a tiled report                            | Never shown (`report-markdown-block-unnamed`). Make it a named text tile and list it.         |
| `## Heading` for a section title                                           | That line is model tags, not prose. Write the heading inside a `##\|(markdown) name` text tile. |
| `##\| markdown` or `##\|markdown` (no parentheses)                         | Write `##\|(markdown) name`.                                                                    |
| Text on the opener line after `##\|(markdown)`                             | Only the tile's name may follow it. Put the text on the next line.                              |
| `run:` in a report that lists `tiles=[…]`                                  | Never shown. Define a `view:`, list `"source -> view"` in `tiles`, delete the `run:`.           |
| `tiles=["intro" { kind="text" }, orders_tiles -> headline]` (entry not quoted) | Every `source -> view` entry is a quoted string. Unquoted, the tag does not parse.              |
| A bare `intro` in `tiles` for a `##\|(markdown) intro` block               | A bare name is the query-tile form for a `query:`. Write `"intro" { kind="text" }`.                 |
| `colspan` or `break` on a linear report's tile entry                       | Ignored and reported (`report-tile-layout-ignored`). Remove them, or switch to `layout="grid"`. |
| `#(filter)` in any form                                                    | Deprecated. Declare a `given:` on the model's source instead.                                   |
| Data-specific insights in a text tile                                      | Frame questions instead.                                                                        |
