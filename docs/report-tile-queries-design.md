<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Report tiles that use published views and named queries

**Draft design for Publisher.** This revisits [#1443](https://github.com/malloydata/publisher/pull/1443)
against the current [report format](reports.md). It covers dashboards and notebooks written as
grid and linear `.malloy` reports. Legacy `.malloynb` files keep their existing rules.

**Decision proposed.** When an author adds a view to a report, reference the view directly.
When that tile needs its own filter or presentation, write a named query in the report.
Keep layout on the tile entry wherever the format supports it. Preserve every source, view
and query the author wrote, including extensions, renamed views and modified views.

This changes what the builder generates. It adds no restriction to Malloy, no migration,
no new report format and no requirement to change the API, index or storage.

## What the author sees

Today the [shared creation template](../packages/sdk/src/components/DocumentCreate/newNotebook.ts)
creates a source and a view for the first tile, even when the author only picked a view.
For a report at `dashboards/sales.malloy`, the essential parts look like this.

```malloy
## artifact { layout="grid" tiles=["orders_tiles -> sales_tile"] } dashboard { columns=12 }
import { orders } from "../index.malloy"

source: orders_tiles is orders extend {
  view: sales_tile is sales_by_region
}
```

The proposed file for the same selection is shorter.

```malloy
## artifact { layout="grid" tiles=["orders -> sales_by_region"] } dashboard { columns=12 }
import { orders } from "../index.malloy"
```

Now the author wants a filtered chart next to the original. The first tile still follows the
model. The second has its own label, chart and control binding.

```malloy
##! experimental.givens
## artifact { layout="grid" tiles=["orders -> sales_by_region", "regional_sales"] } dashboard { columns=12 }
import { orders } from "../index.malloy"

given: REGION :: filter<string> is f''

# label="Selected regions"
# viz=bar
query: regional_sales is orders -> sales_by_region + { where: region ~ $REGION }
```

The same two entries work in a notebook with `layout="linear"` and no grid tag.
Both queries pick up a future change to the definition of `sales_by_region`. The builder
only writes the report. An author or agent can follow the import to the published name
without untangling a second set of generated sources and views.

This avoids extra declarations during compilation and makes the file easier to review.
A curated package can already omit report sources from discovery. Measure any further
change in index size or search quality separately.

## Respect the source and view the author chose

Suppose a team publishes the following definitions. The same extension is also valid inside
a report over an imported, published `orders`.

```malloy
source: paid_orders is orders extend {
  where: status = 'paid'
  view: regional is sales_by_region
  view: west is sales_by_region + { where: region = 'West' }
}
```

| What the author picks | What the builder writes for a new tile | What must survive a customization |
| --- | --- | --- |
| Ordinary view | `"orders -> sales_by_region"` | The selected export and view |
| Inherited view | `"paid_orders -> sales_by_region"` | The paid filter, even though the view came from `orders` |
| Renamed view | `"paid_orders -> regional"` | The published name, its tags and the paid filter |
| Renamed and modified view | `"paid_orders -> west"` | Both the paid and West filters, plus any change to grouping, calculation or limit |
| Local alias of an import | Use the actual local binding | Which exported declaration the alias resolves to |
| Existing report-local source or view | Keep the reference or declaration in place | Its own fields, joins, filters, annotations and dependencies |

For example, a chart override on the last published view can use
`query: west_chart is paid_orders -> west`. Rewriting it to `orders -> sales_by_region`
would silently include unpaid orders and other regions. Even a plain rename can carry a
different label or become a refinement in the next edit. Always keep the selected name.
Apply the same rule through any number of extensions. Never infer ownership from a
`_tiles` or `_tile` suffix.

A local extension remains a good way to share a calculation, filter or drill dimension
across tiles. Reusable business definitions can be published in a model. The builder
never moves a definition between these locations or rewrites an authored extension
into a collection of queries on save.

## How edits work

The report file remains the source of truth. Keep the parsed spans and apply the smallest
edit that expresses the user's action. A tile is an **occurrence in the list**. Two entries
can name the same view or query. The entry, the declaration it reads, and the source that
declaration uses have different lifetimes.

| Action | Edit to the report |
| --- | --- |
| Create or add a published view | Insert a direct reference. Reuse a matching import or add a relative named import. Do not pick an existing extension just because it has the right base. |
| Move, resize or duplicate a plain tile | Edit the list and its entry layout. Duplicating creates another occurrence, with no new definition. |
| Override the chart, color, label or subtitle on one direct reference | Declare a local query over the exact selected source and view. Replace just that entry, retaining its layout. Write only explicit overrides. |
| Add a filter | Add a binding to the tile query. Promote a direct reference to a query first. Preserve any other predicates, including inherited ones. |
| Edit a named query shared by two tiles | For a supported shape, copy it under a fresh name and redirect just the edited entry. Never change the other tile. |
| Reset a setting | Remove only that override. When the last override goes away, a query created for this tile in the current edit can return to a direct reference if safe. |
| Remove a tile | Remove its occurrence. Keep all author declarations and references still used elsewhere. Keep the existing last-tile guard. |

**Imports and names.** Offer the package's [published sources](discovery-and-access.md).
For an index-curated package, import from `index.malloy` at the correct relative path.
Respect an explicitly selected exported model elsewhere. Resolve aliases before reusing a
binding. If two files export `orders`, importing one must never silently select the other.
Use an unambiguous local alias or explain the conflict. Allocate query names against all
visible declarations, imports and pending edits, with a deterministic numeric suffix on
collision. Text-held reports keep the run model's bindings and never gain file imports.

**Ownership after reopening.** A query can be the author's public name for an analysis.
A familiar name or a simple-looking body is no proof the builder may delete it. Within
an edit, track which queries the builder just introduced. Remove one only if unused,
unchanged outside the edited settings and free of unrecognized annotations or comments.
After reopening, preserve the declaration on reset or removal. Accept an occasional
redundant query in exchange for never deleting authored code. No persistent ownership tag.

**Existing reports.** Keep the current editing capabilities for local reference, inline
and complex views. Edit a known local binding at its existing span. Keep an authored
`source extend { where: … } -> view` in that form. Never lift or push a predicate through
a stage to make editing easier. For a local named query, support the simple
`source -> view` form and a single refinement with recognized bindings first. Treat
imported queries, unresolved references and unfamiliar pipelines as read-only for the
affected operation. Show the reason and keep safe operations such as moving the entry.
If editing a shared declaration cannot be isolated safely, leave it unchanged.

## Filters, rendering and execution

- **One control can bind several tiles.** Show the actual set before applying the edit.
  Resolve each field in its own source, retaining dotted paths. Write the mapping to
  every selected query in one edit. If any selected tile cannot take it, identify that
  tile and let the author revise the selection. Never silently bind only a subset.
  Preserve deliberate exceptions such as a total next to a filtered chart. Use the
  existing “Doesn't respond” indicator and compiled given dependencies. A missing
  binding alone cannot tell us the author's intent.
- **Keep execution semantics.** Test that the filter applies before grouping even if
  the view drops the field or has multiple stages. Retain existing source filters,
  joined paths, required givens, access checks and row restrictions. Do not turn
  secure givens into controls. Run preview and saved reports through the same binding
  and query checks. Follow Publisher's [operating model](security-posture.md#operating-model-a-microservice-behind-your-gateway).
- **Keep the rendered result.** Resolve inherited chart settings and explicit query
  overrides in the same order in the editor, preview and reader. Reset restores the
  inherited chart. Preserve custom chart arguments and palettes the editor cannot
  represent. If a setting cannot be overridden faithfully, disable that edit with a
  reason. Preserve drill targets and click actions. A drill annotation that belongs on
  a dimension stays there. Never introduce a source or edit the model behind the
  author's back to enable a click action.
- **Validate the actual tiles.** File compilation alone can miss a broken expression
  inside a quoted tile entry. Resolve changed entries as the reader does, including
  `run: regional_sales`. Reparse the proposed text and check the affected references,
  layout and controls before accepting a draft edit. Keep the existing
  [write checks](reports.md#the-write-path), including the expected hash. On a stale
  draft retain the user's text and surface the conflict. No automatic overwrite.

## Delivery and acceptance

Port the focused behavior from [#1443](https://github.com/malloydata/publisher/pull/1443).
The old branch includes unrelated renderer and editor changes. Keep the current report
grammar, layout rules, save path and access checks. No bulk rewrite of examples or packages.

1. **Read and edit first.** Extend [document.ts](../packages/sdk/src/components/ReportBuilder/document.ts)
   and [readDocument.ts](../packages/sdk/src/components/ReportBuilder/readDocument.ts) to locate
   supported query definitions and distinguish repeated entries. In
   [spliceDocument.ts](../packages/sdk/src/components/ReportBuilder/spliceDocument.ts) isolate
   changes by occurrence. Prove a mixed hand-authored report survives open, edit, save,
   reopen, undo and redo. Unchanged spans, comments, prose and unknown tags stay byte-identical.
2. **Verify behavior before changing defaults.** Exercise controls, display settings, preview,
   drill and duplicate handling on both forms. Use the
   [old comparison fixtures](https://github.com/malloydata/publisher/blob/c8e99dd68bf5071065656148780b775d553cef07/packages/sdk/src/components/ReportBuilder/reportForms.compile.spec.ts)
   as a starting point. Keep the old writer until the new form can be edited and executed.
3. **Switch create and add together.** Update the shared creation template and
   [addTileToDocument.ts](../packages/sdk/src/components/ReportBuilder/addTileToDocument.ts).
   Update [reports.md](reports.md), the [report authoring skill](../skills/malloy-reports/SKILL.md), starter examples and Console
   tests together. A rollback can revert the defaults while retaining the reader and editor
   for files already written.

### Regression cases

Use a small DuckDB fixture with `orders(status, region, amount)` and a view
`sales_by_region` that groups by region and sums amount. Load three rows,
`(paid, West, 10)`, `(open, West, 20)` and `(paid, East, 40)`.

| Run | Expected rows |
| --- | --- |
| Old wrapper, direct reference, unfiltered original beside a filtered duplicate | East 40, West 30 each |
| `regional_sales` with REGION set to East | East 40 |
| `paid_orders -> sales_by_region` and `paid_orders -> regional` | East 40, West 10 each |
| `paid_orders -> west` and `west_chart` | West 10 each |

Run these checks for grid and linear reports. Compare result schema and values, including
ordering when specified. Also cover the following before switching defaults.

- **SDK round trips.** Nested relative imports, two exports with the same name, aliased
  imports, duplicate tiles, a query referenced elsewhere, an author-written `_tiles`
  extension, chained refinements, multi-source reports, text-held drafts and name collisions.
  Reset before and after reopening. Verify no model file changes.
- **Server integration.** Compare filtered and unfiltered rows on one-stage and two-stage
  views, joined dimensions and a required given. Test a permitted caller, a denied caller,
  a row filter and a hidden source via both preview and saved execution. Verify existing
  curation still applies and local definitions never expand a curated package's exports.
- **Console.** Create, add, duplicate, resize, customize, bind, reset, save and reopen.
  Check that the untouched sibling still renders its original chart and rows. Exercise an
  unsupported edit, a missing view, a stale save and a model change between edits.
  A new report over a published view must introduce zero sources and zero wrapper views.
