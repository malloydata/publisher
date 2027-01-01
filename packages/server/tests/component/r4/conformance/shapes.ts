// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The conformance fixture's synthetic packages (ms2data/service#7098), each
 * shaped like a construct real packages use. A shape's model text marks every
 * annotated source with `@PERSIST(name)`, which each variant the corpus
 * serves ({@link VARIANTS}) renders as a table built in the origin warehouse:
 *
 *  - `database`: `#(materialize) name=…`, a named table
 *  - `materialize_database`: `#(materialize)`, the table it names itself
 *
 * (`@PERSIST()` renders no `name=`, so the table takes the source's name.)
 * `@PREAGG(dim)` (or `@PREAGG(a, b)`) marks a rollup measure
 * (`#(rollup) grain=[…]`), and `@PVIEW(name)` a persisted view
 * (`#(materialize) name=…`).
 *
 * `storage` and `materialize` render the same markers with `storage="lake"`,
 * which a package loads as a rewritten `#(extract)` (docs/extracts.md); the
 * corpus serves neither.
 *
 * `extract` renders `@PERSIST`, `@PERSIST_SPLIT` and `@PVIEW` as a
 * hand-written `#(extract) into="credible.<name>"` (the source's name, after
 * its file's, when the marker names none) and drops `@PREAGG`, which has no
 * extract form; {@link renderLiveFiles} drops every marker, the origin the
 * extract's answers are compared with. The extract variant
 * (extract_conformance.component.spec.ts) serves every shape with an
 * extract marker, whatever its `variants`; a query's `expect.extract` and a
 * gap keyed `extract` are its own, and nothing else is read there.
 *
 * A shape lists its queries and, per variant and switch, any outcome main does
 * not give yet (a gap): recorded with its reason so the v1 cutover can read
 * the list, and skipped rather than failed.
 */

import { COVERAGE_SHAPES } from "./coverage_shapes";
import type { Tolerance } from "./field_difference";
import { RAW_MODEL } from "./data";
import {
   CROSS_CONNECTION,
   type ExtractExpect,
   NESTED_REFUSED,
   NOT_QUERY,
} from "./extract_expectations";

export type Variant =
   | "storage"
   | "database"
   | "materialize"
   | "materialize_database"
   | "extract";
/** The variants the corpus serves: both build their tables in the origin warehouse. */
export const VARIANTS: Variant[] = ["database", "materialize_database"];

/** The tier a served query must report. */
export type Expect =
   /** A stored table answered (the default). */
   | "served"
   /** Live by design: the query reads no stored source, or opts out. */
   | "live"
   /** A rollup answered (`servedBy: rollup`). */
   | "rollup"
   /** A persisted view answered (`servedBy: view`). */
   | "view"
   /** The extract variant: an extract answered (`servedBy: extract`, the default there). */
   | "extract"
   /** The extract variant: the extract refuses the query, which live answers. */
   | "refused";

export interface ConformanceQuery {
   name: string;
   /** The model file the query runs in (default the shape's entry). */
   model?: string;
   malloy: string;
   givens?: Record<string, unknown>;
   /** Default `served`; by variant when they differ. */
   /**
    * Default `served`; by variant when they differ, and by variant on the
    * Parquet run (`<variant>@parquet`) when that differs again.
    */
   expect?: Expect | Partial<Record<Variant | `${Variant}@parquet`, Expect>>;
   /** On a real warehouse, the tier where one dialect's differs from `expect`. */
   expectOn?: Partial<Record<"bigquery" | "snowflake" | "postgres", Expect>>;
   /**
    * The `extract` variant: metadata differences its answer may have from
    * live's, each named (field_difference.ts); none by default.
    */
   extractTolerate?: Tolerance[];
}

/**
 * Why main does not answer a case as the fixture expects:
 *
 *  - `live`: the answer equals live, but no stored table answered;
 *  - `fallback`: with the switch on, today's serve shape answered (equal to
 *    live), not the served copy;
 *  - `metadata`: the rows are right, the result's field metadata is not;
 *  - `not-live`: a stored table answered a query that must be live;
 *  - `wrong`: a stored table answered with different rows;
 *  - `error`: the served query failed;
 *  - `load`: the package does not load or build in that variant.
 */
export interface Gap {
   kind:
      | "live"
      | "fallback"
      | "metadata"
      | "not-live"
      | "wrong"
      | "error"
      | "load";
   reason: string;
   /** The tracker issue it belongs to, when there is one. */
   issue?: string;
}

/**
 * Gaps keyed by `variant/switch` (`database/cutover`), `variant` (every
 * switch), or `*`; a query's own `gaps` are read first. A gap only the
 * Parquet run has (conformance.component.spec.ts, `LAKES`) adds `@parquet`
 * to its key (`database@parquet`, `*@parquet`), and is read before the
 * others there. The warehouse variant (warehouse/warehouse_shapes.ts) reads
 * `<dialect>:<variant>` and `<dialect>:*` first.
 */
export type GapMap = Partial<Record<string, Gap>>;

export interface Shape {
   /** Short, unique: names the describe block and the gap list row. */
   name: string;
   /** What real-package construct it stands for. */
   about: string;
   issue?: string;
   /** Model files; `@PERSIST(name)` is rendered per variant. The first is the entry. */
   files: Record<string, string>;
   /**
    * The sources of `raw.malloy` whose rows a data file holds, not SQL
    * (rows_as_files.ts). On a warehouse each reads its table by name.
    */
   rowsInFiles?: readonly string[];
   queries: (ConformanceQuery & { gaps?: GapMap })[];
   variants?: Variant[];
   gaps?: GapMap;
   /** Settings the shape is loaded under, over the runner's. */
   env?: Record<string, string>;
   /** The `extract` variant's expectation, when its extract does not load. */
   extract?: ExtractExpect;
}

/** The managed connection an `extract` rendering copies into. */
export const EXTRACT_CONNECTION = "credible";

/** Whether a shape declares anything the `extract` variant copies. */
export function hasExtractMarker(shape: Shape): boolean {
   return Object.values(shape.files).some((t) =>
      /@PERSIST(_SPLIT)?\(|@PVIEW\(/.test(t),
   );
}

/**
 * A shape's files with every marker dropped: each annotated source and view
 * as the origin answers it.
 */
export function renderLiveFiles(
   shape: Shape,
   raw: string = RAW_MODEL,
): Record<string, string> {
   const out: Record<string, string> = { "raw.malloy": raw };
   for (const [file, text] of Object.entries(shape.files)) {
      out[file] = text.replace(
         /^[ \t]*@(PERSIST_SPLIT|PERSIST|PVIEW|PREAGG)\([^)]*\)[^\n]*\n/gm,
         "",
      );
   }
   return out;
}

/**
 * One file in the `extract` rendering: each `@PERSIST(name)` (the rest of its
 * line dropped) and `@PERSIST_SPLIT(name)` an `#(extract)` into `name`, or,
 * with no name, into `<file>_<source>`; each `@PVIEW(name)` one into `name`;
 * each `@PREAGG(…)` line dropped.
 */
function renderExtract(file: string, text: string): string {
   const stem = file.replace(/\.malloy$/, "").replace(/\W/g, "_");
   const lines = text.split("\n");
   const out: string[] = [];
   for (let i = 0; i < lines.length; i++) {
      const marker =
         /^([ \t]*)@(PERSIST_SPLIT|PERSIST|PVIEW|PREAGG)\(([^)]*)\)/.exec(
            lines[i],
         );
      if (!marker) {
         out.push(lines[i]);
         continue;
      }
      const [, indent, kind, name] = marker;
      if (kind === "PREAGG") continue;
      let target = name.trim();
      if (!target) {
         const declared = lines
            .slice(i + 1)
            .map((l) => /^source:\s*`?([^`\s]+)`?\s+is/.exec(l)?.[1])
            .find((n) => n !== undefined);
         target = `${stem}_${declared}`;
      }
      out.push(`${indent}#(extract) into="${EXTRACT_CONNECTION}.${target}"`);
   }
   return out.join("\n");
}

/** Render a shape's files for one variant. */
export function renderFiles(
   shape: Shape,
   variant: Variant,
   raw: string = RAW_MODEL,
): Record<string, string> {
   const out: Record<string, string> = { "raw.malloy": raw };
   if (variant === "extract") {
      for (const [file, text] of Object.entries(shape.files)) {
         out[file] = renderExtract(file, text);
      }
      return out;
   }
   // `@PREAGG(a, b)`: the grain as a list.
   const grainList = (grain: string) =>
      grain
         .split(",")
         .map((g) => `"${g.trim()}"`)
         .join(", ");
   for (const [file, text] of Object.entries(shape.files)) {
      out[file] = text
         .replace(/@PREAGG\(([^)]*)\)/g, (_m, grain: string) =>
            variant === "storage" || variant === "materialize"
               ? `#(rollup) grain=[${grainList(grain)}] storage="lake"`
               : `#(rollup) grain=[${grainList(grain)}]`,
         )
         .replace(/@PVIEW\(([^)]*)\)/g, (_m, name: string) =>
            variant === "storage"
               ? `#(materialize) name="${name}" storage="lake"`
               : `#(materialize) name="${name}"`,
         )
         .replace(/@PERSIST_SPLIT\(([^)]*)\)/g, (_m, name: string) =>
            variant === "storage"
               ? `#(materialize) name="${name}"\n#@ storage="lake"`
               : `#(materialize)\n#@ name="${name}"`,
         )
         .replace(/@PERSIST\(([^)]*)\)/g, (_m, name: string) => {
            switch (variant) {
               case "storage":
                  return `#(materialize)${name ? ` name="${name}"` : ""} storage="lake"`;
               case "database":
                  return `#(materialize)${name ? ` name="${name}"` : ""}`;
               case "materialize":
                  return `#(materialize) storage="lake"`;
               case "materialize_database":
                  return `#(materialize)`;
            }
         });
   }
   return out;
}

const HEADER = "##! experimental { persistence }";

const GIVENS_HEADER = "##! experimental { persistence givens }";

/** A `#(materialize)` view is planned and read only with the materialize switch on. */
const PERSISTED_VIEW_OFF: Gap = {
   kind: "live",
   reason: "a #(materialize) view is planned and served (the view leg)",
};

/** Guard 1: a v1 `#(materialize)` in a file without the flag is not planned before the cutover. */
const UNFLAGGED_BEFORE_CUTOVER: Gap = {
   kind: "live",
   reason:
      "a model file without ##! experimental.persistence plans no #(materialize) source before the cutover (guard 1); the cutover's build copy carries the flag (D3)",
};

/** A query live answers wrong on Malloy 0.0.438, whose stored answer is right. */
export const LIVE_WRONG_NEST: Gap = {
   kind: "wrong",
   reason:
      "live is wrong here, not the stored answer: Malloy 0.0.438 (malloydata/malloy#3208) drops nested rows under a NULL parent key live (malloydata/malloy#3220); served_copy_conformance_gaps checks the stored answer against the truth",
};

/** The warehouse conformance variant's Postgres stand-in (warehouse/targets.ts). */
const POSTGRES_NEST: Gap = {
   kind: "live",
   reason:
      "the Postgres stand-in stores the nest in types the model does not declare (served-copy-not-served), so the served copy declines the source and it answers live",
};

/**
 * `inline=` on a string key is built only where Publisher proves both sides
 * compare under one collation (docs/materialization.md, `inline=`): never
 * on Snowflake, whose collations it does not read, and on BigQuery and
 * Postgres only when both sides are plain columns of tables, which a
 * `wh.sql()` source and a query source are not. The source answers live.
 */
const STRING_KEY_UNREAD: Gap = {
   kind: "live",
   reason:
      "inline= on a string key whose collation Publisher cannot read (Snowflake; a side that is not a plain table column) is refused, so the source answers live (materialize-not-built)",
};

/** BigQuery: a string compared through a query-shaped source over raw SQL. */
const BIGQUERY_STRING_THROUGH_QUERY: Gap = {
   kind: "live",
   reason:
      "a query that compares a string read through a query-shaped source is answered live on BigQuery: Publisher judges a raw SQL source's strings there by the entry source's own fields, and does not trace one that comes from the pipeline beneath it",
   issue: "https://github.com/malloydata/publisher/issues/2795",
};

export const SHAPES: Shape[] = [
   {
      name: "baseline",
      about: "A query-shaped persisted source with an extend block, its view and an extension (the bundled persist-test package's shape)",
      files: {
         "m.malloy": `${HEADER}
import "raw.malloy"

@PERSIST(daily)
source: daily is orders_raw -> {
  group_by: region, order_date
  aggregate: total is amount.sum(), n is count()
} extend {
  dimension: big is total > 300
  measure: grand is total.sum()
  view: by_region is { group_by: region; aggregate: grand }
}

source: daily_ext is daily extend {
  measure: avg_total is total.avg()
}
`,
      },
      queries: [
         {
            name: "group by a stored dimension",
            malloy: "run: daily -> { group_by: region, big; aggregate: grand }",
         },
         { name: "a declared view", malloy: "run: daily -> by_region" },
         {
            name: "an extension's measure",
            malloy:
               "run: daily_ext -> { group_by: region; aggregate: avg_total }",
         },
      ],
   },
   {
      name: "imports and re-exports",
      about: "The persisted source in one file, re-exported by an index, imported under another name and extended in an importer",
      files: {
         "index.malloy": `import "facts.malloy"
import "dash.malloy"
export { daily, daily_ext, d_plus, by_status }
`,
         "facts.malloy": `${HEADER}
import "raw.malloy"

@PERSIST(daily)
source: daily is orders_raw -> {
  group_by: region, status, order_date
  aggregate: total is amount.sum(), n is count()
} extend {
  measure: grand is total.sum()
}

source: daily_ext is daily extend {
  measure: orders is n.sum()
}
`,
         "dash.malloy": `${HEADER}
import { d is daily } from "facts.malloy"

source: d_plus is d extend {
  dimension: is_returned is status = 'returned'
}

source: by_status is d -> {
  group_by: status
  aggregate: s is total.sum()
}
`,
      },
      queries: [
         {
            name: "through the index's re-export",
            malloy: "run: daily -> { group_by: region; aggregate: grand }",
         },
         {
            name: "an extension through the re-export",
            extractTolerate: ["number-subtype"],
            malloy: "run: daily_ext -> { group_by: status; aggregate: orders }",
         },
         {
            name: "imported under another name, in the importer",
            model: "dash.malloy",
            malloy: "run: d -> { group_by: region; aggregate: grand }",
         },
         {
            name: "an importer's extension of the renamed import",
            malloy:
               "run: d_plus -> { group_by: is_returned; aggregate: grand }",
         },
         {
            name: "an importer's query-shaped source over it",
            gaps: { "bigquery:*": BIGQUERY_STRING_THROUGH_QUERY },
            malloy:
               "run: by_status -> { group_by: status; aggregate: t is s.sum() }",
         },
      ],
   },
   {
      name: "renames",
      about: "rename: in the persisted source's extend block, a chain of renames through extensions, and an aliased group_by",
      files: {
         "m.malloy": `${HEADER}
import "raw.malloy"

@PERSIST(daily_r)
source: daily_r is orders_raw -> {
  group_by: area is region, order_date
  aggregate: total is amount.sum()
} extend {
  rename: order_day is order_date
  measure: grand is total.sum()
}

source: daily_r2 is daily_r extend {
  rename: zone is area
}

source: daily_r3 is daily_r2 extend {
  rename: territory is zone
  dimension: day_month is order_day.month
}
`,
      },
      queries: [
         {
            name: "a field renamed in the extend block",
            malloy: "run: daily_r -> { group_by: order_day; aggregate: grand }",
         },
         {
            name: "a rename in an extension",
            malloy: "run: daily_r2 -> { group_by: zone; aggregate: grand }",
         },
         {
            name: "a rename of a rename, and a dimension over a renamed field",
            malloy:
               "run: daily_r3 -> { group_by: territory, day_month; aggregate: grand }",
         },
      ],
   },
   {
      name: "inline extend in joins",
      extract: {
         refusal: {
            duckdb:
               "Cannot join 'cust', which is on connection 'duckdb', into a source on connection 'credible'",
            postgres:
               "Cannot join 'cust', which is on connection 'pg', into a source on connection 'credible'",
         },
         reason: CROSS_CONNECTION,
      },
      about: "A persisted query that reads through a join to an inline-extended source; an extension, in another file, joining an inline-extended warehouse source",
      files: {
         "m.malloy": `${HEADER}
import "raw.malloy"

@PERSIST(by_customer)
source: by_customer is orders_raw extend {
  join_one: c is customers_raw extend {
    dimension: seg_up is upper(segment)
  } on customer_id = c.id
} -> {
  group_by: customer_id, c.seg_up
  aggregate: total is amount.sum(), n is count()
}
`,
         "plus.malloy": `${HEADER}
import "raw.malloy"
import "m.malloy"

source: by_customer_plus is by_customer extend {
  join_one: cust is customers_raw extend {
    dimension: home is upper(home_region)
  } on customer_id = cust.id
  measure: grand is total.sum()
}
`,
      },
      queries: [
         {
            name: "a stored column computed through the inline join",
            malloy:
               "run: by_customer -> { group_by: seg_up; aggregate: t is total.sum() }",
         },
         {
            name: "a join's inline dimension on the extension",
            model: "plus.malloy",
            malloy:
               "run: by_customer_plus -> { group_by: cust.home; aggregate: grand }",
         },
         {
            name: "a join-level aggregate on the extension",
            model: "plus.malloy",
            malloy:
               "run: by_customer_plus -> { group_by: seg_up; aggregate: grand, customers is cust.count() }",
         },
      ],
   },
   {
      name: "multi-line annotations",
      about: "The persist annotation inside a block of annotations, a #(doc) over two lines, annotations on the query's output fields and on the extend block's measure, and a model-level tag",
      files: {
         "m.malloy": `${HEADER}
## renderer_hint=table
import "raw.malloy"

#(doc) "Orders per region and month."
#(doc) "Rebuilt nightly."
@PERSIST(annotated)
# dashboard
source: annotated is orders_raw -> {
  group_by:
    #(doc) "The order's region"
    # label="Region"
    region
    order_month is order_date.month
  aggregate:
    # currency
    total is amount.sum()
} extend {
  #(doc) "Total over every row"
  # currency
  # number="#,##0.00"
  measure: grand is total.sum()
}
`,
      },
      queries: [
         {
            name: "an annotated output field and an annotated measure",
            malloy:
               "run: annotated -> { group_by: region, order_month; aggregate: grand }",
         },
         {
            name: "a stored measure column re-aggregated",
            malloy:
               "run: annotated -> { group_by: order_month; aggregate: t is total.sum() }",
         },
      ],
   },
   {
      name: "split persist annotation",
      about: "The persist tag's properties over two #@ lines (v1 only)",
      variants: ["database"],
      files: {
         "m.malloy": `${HEADER}
import "raw.malloy"

@PERSIST_SPLIT(split_daily)
source: split_daily is orders_raw -> {
  group_by: region
  aggregate: total is amount.sum()
}
`,
      },
      queries: [
         {
            name: "the source the split tag persists",
            malloy:
               "run: split_daily -> { group_by: region; aggregate: t is total.sum() }",
         },
      ],
   },
   {
      name: "query-shaped: two stages",
      about: "A persisted multi-stage query (`-> {…} -> {…}`)",
      files: {
         "m.malloy": `${HEADER}
import "raw.malloy"

@PERSIST(two_stage)
source: two_stage is orders_raw -> {
  group_by: customer_id, region
  aggregate: t is amount.sum()
} -> {
  group_by: region
  aggregate: customers is count(), t2 is t.sum()
}
`,
      },
      queries: [
         {
            name: "the second stage's columns",
            extractTolerate: ["number-subtype"],
            malloy:
               "run: two_stage -> { group_by: region; aggregate: c is customers.sum(), t is t2.sum() }",
         },
      ],
   },
   {
      name: "query-shaped: from a view",
      about: "A source persisted from a view (`source: x is base -> view`), a query-shaped reader over it, and a named query on it",
      files: {
         "m.malloy": `${HEADER}
import "raw.malloy"

source: orders_v is orders_raw extend {
  view: by_region_status is {
    group_by: region, status
    aggregate: total is amount.sum(), n is count()
  }
}

@PERSIST(from_view)
source: from_view is orders_v -> by_region_status

source: from_view_rollup is from_view -> {
  group_by: status
  aggregate: total2 is total.sum()
}

query: top_regions is from_view -> {
  group_by: region
  aggregate: t is total.sum()
  order_by: t desc
  limit: 2
}
`,
      },
      queries: [
         {
            name: "the view's output",
            extractTolerate: ["number-subtype"],
            malloy:
               "run: from_view -> { group_by: status; aggregate: n2 is n.sum() }",
         },
         {
            name: "a query-shaped reader",
            gaps: { "bigquery:*": BIGQUERY_STRING_THROUGH_QUERY },
            malloy:
               "run: from_view_rollup -> { group_by: status; aggregate: t is total2.sum() }",
         },
         {
            name: "a named query",
            malloy: "run: top_regions",
         },
      ],
   },
   {
      name: "query-shaped: a nest",
      extract: {
         refusedAlone: "extract-type-unmapped",
         reason: NESTED_REFUSED,
      },
      about: "A persisted query with a nest: (a repeated record column)",
      files: {
         "m.malloy": `${HEADER}
import "raw.malloy"

@PERSIST(nested)
source: nested is orders_raw -> {
  group_by: region
  aggregate: total is amount.sum()
  nest: by_status is {
    group_by: status
    aggregate: n is count()
  }
}
`,
      },
      queries: [
         {
            name: "the top level",
            malloy:
               "run: nested -> { group_by: region; aggregate: t is total.sum() }",
            gaps: {
               // The local Postgres stand-in. Snowflake serves this query
               // from the table: it leaves the nest out per query.
               "postgres:*": POSTGRES_NEST,
            },
         },
         {
            name: "through the nested rows",
            malloy:
               "run: nested -> { group_by: by_status.status; aggregate: n is by_status.n.sum() }",
            gaps: {
               "database/cutover": LIVE_WRONG_NEST,
               "materialize_database/cutover": LIVE_WRONG_NEST,
            },
         },
      ],
   },
   {
      name: "reserved-word names",
      about: "A source and its fields named by reserved words, quoted in backticks, persisted under a reserved table name; stored output columns named month and group (campaign P2-44)",
      files: {
         "m.malloy": `${HEADER}
import "raw.malloy"

@PERSIST(order)
source: \`order\` is orders_raw -> {
  group_by: \`order\`, \`select\` is status
  aggregate: \`count\` is count(), amt is amount.sum()
} extend {
  measure: \`group\` is amt.sum()
}

@PERSIST(month)
source: \`month\` is orders_raw -> {
  group_by: \`month\` is month(order_date), \`group\` is region
  aggregate: total is amount.sum()
}
`,
      },
      queries: [
         {
            name: "reserved-word fields",
            extractTolerate: ["number-subtype"],
            malloy:
               "run: `order` -> { group_by: `select`, `order`; aggregate: c is `count`.sum(), `group` }",
         },
         {
            name: "stored columns named month and group",
            extractTolerate: ["number-subtype"],
            malloy:
               "run: `month` -> { group_by: `month`, `group`; aggregate: t is total.sum(); order_by: `month`, `group` }",
         },
         {
            name: "a filter on the stored month and group columns",
            malloy:
               "run: `month` -> { where: `month` > 0 and `group` != 'none'; group_by: `group`; aggregate: t is total.sum() }",
         },
      ],
   },
   {
      name: "a name with a space",
      about: "A stored column whose name has a space, quoted in backticks",
      files: {
         "m.malloy": `${HEADER}
import "raw.malloy"

@PERSIST(spaced)
source: spaced is orders_raw -> {
  group_by: status
  aggregate: \`line total\` is amount.sum()
}
`,
      },
      queries: [
         {
            name: "the spaced column",
            malloy:
               "run: spaced -> { group_by: status; aggregate: lt is `line total`.sum() }",
         },
      ],
   },
   {
      name: "same-named sources in two models",
      issue: "#6644",
      about: "Two models each persisting a source named summary, and a third importing both under other names",
      files: {
         "a.malloy": `${HEADER}
import "raw.malloy"

@PERSIST(summary_placed)
source: summary is orders_raw -> {
  where: status = 'placed'
  group_by: region
  aggregate: total is amount.sum()
}
`,
         "b.malloy": `${HEADER}
import "raw.malloy"

@PERSIST(summary_shipped)
source: summary is orders_raw -> {
  where: status = 'shipped'
  group_by: region
  aggregate: total is amount.sum()
}
`,
         "c.malloy": `${HEADER}
import { placed is summary } from "a.malloy"
import { shipped is summary } from "b.malloy"
`,
      },
      queries: [
         {
            name: "summary in a.malloy",
            model: "a.malloy",
            malloy:
               "run: summary -> { group_by: region; aggregate: t is total.sum() }",
         },
         {
            name: "summary in b.malloy",
            model: "b.malloy",
            malloy:
               "run: summary -> { group_by: region; aggregate: t is total.sum() }",
         },
         {
            name: "a.malloy's summary imported as placed",
            model: "c.malloy",
            malloy:
               "run: placed -> { group_by: region; aggregate: t is total.sum() }",
         },
         {
            name: "b.malloy's summary imported as shipped",
            model: "c.malloy",
            malloy:
               "run: shipped -> { group_by: region; aggregate: t is total.sum() }",
         },
      ],
   },
   {
      name: "same-named sources in two models, no name=",
      issue: "#6644",
      about: "Two models each persisting a source named summary with no name=: each takes a readable name of its own (its model and source, hashed), so both build and serve",
      files: {
         "a.malloy": `${HEADER}
import "raw.malloy"

@PERSIST()
source: summary is orders_raw -> {
  where: status = 'placed'
  group_by: region
  aggregate: total is amount.sum()
}
`,
         "b.malloy": `${HEADER}
import "raw.malloy"

@PERSIST()
source: summary is orders_raw -> {
  where: status = 'shipped'
  group_by: region
  aggregate: total is amount.sum()
}
`,
      },
      queries: [
         {
            name: "summary in a.malloy",
            model: "a.malloy",
            malloy:
               "run: summary -> { group_by: region; aggregate: t is total.sum() }",
         },
         {
            name: "summary in b.malloy",
            model: "b.malloy",
            malloy:
               "run: summary -> { group_by: region; aggregate: t is total.sum() }",
         },
      ],
   },
   {
      name: "joined persisted source from another file",
      extract: {
         refusal:
            "which is on connection 'credible', into a source on connection",
         reason: CROSS_CONNECTION,
      },
      issue: "#6643",
      about: "A persisted dimension source declared in one file, joined by a persisted fact in a second, queried through an index that imports only the second",
      files: {
         "index.malloy": `import "facts.malloy"
export { order_facts }
`,
         "dims.malloy": `${HEADER}
import "raw.malloy"

@PERSIST(customer_dim)
source: customer_dim is customers_raw -> {
  select: id, segment, home_region
} extend {
  primary_key: id
}
`,
         "facts.malloy": `${HEADER}
import "raw.malloy"
import "dims.malloy"

@PERSIST(order_facts)
source: order_facts is orders_raw -> {
  select: id, customer_id, region, amount
} extend {
  join_one: c is customer_dim on customer_id = c.id
}
`,
         "live_join.malloy": `${HEADER}
import "raw.malloy"
import "dims.malloy"

source: orders_j is orders_raw extend {
  join_one: c is customer_dim on customer_id = c.id
}
`,
      },
      queries: [
         {
            name: "a persisted fact through its join, from the index",
            malloy:
               "run: order_facts -> { group_by: c.segment; aggregate: t is amount.sum() }",
         },
         {
            name: "a persisted fact through its join, in its own file",
            model: "facts.malloy",
            malloy:
               "run: order_facts -> { group_by: c.segment; aggregate: t is amount.sum() }",
         },
         {
            name: "the joined source directly, in its own file",
            model: "dims.malloy",
            malloy:
               "run: customer_dim -> { group_by: segment; aggregate: n is count() }",
         },
         {
            name: "a warehouse source joining it",
            model: "live_join.malloy",
            malloy:
               "run: orders_j -> { group_by: c.segment; aggregate: t is amount.sum() }",
            gaps: {
               "database/off": {
                  kind: "live",
                  issue: "#6643",
                  reason:
                     "a warehouse source joining a database persisted source is answered live: the database manifest is not applied to a joined source",
               },
               "database/on": {
                  kind: "live",
                  issue: "#6643",
                  reason:
                     "a warehouse source joining a database persisted source is answered live: the database manifest is not applied to a joined source",
               },
            },
         },
      ],
   },
   {
      name: "joined persisted source with hidden fields, from an index",
      issue: "#1666",
      about: "A persisted dimension source with an internal column, and measures over it (one private), held by the index only as a join of a persisted fact in another file (P3 with #6643's shape)",
      files: {
         "index.malloy": `import "facts.malloy"
export { order_facts }
`,
         "dims.malloy": `##! experimental { persistence access_modifiers }
import "raw.malloy"

@PERSIST(customer_dim)
source: customer_dim is customers_raw -> {
  select: id, segment, home_region
} include { internal: home_region; public: * } extend {
  primary_key: id
  private measure: west_rows is count() { where: home_region = 'west' }
  measure: west_n is west_rows + 0
}
`,
         "facts.malloy": `${HEADER}
import "raw.malloy"
import "dims.malloy"

@PERSIST(order_facts)
source: order_facts is orders_raw -> {
  select: id, customer_id, region, amount
} extend {
  join_one: c is customer_dim on customer_id = c.id
}
`,
      },
      queries: [
         {
            name: "a measure over the joined source's internal column, from the index",
            malloy:
               "run: order_facts -> { group_by: c.segment; aggregate: w is c.west_n, t is amount.sum() }",
         },
         {
            name: "the joined source's measure, in its own file",
            model: "dims.malloy",
            malloy:
               "run: customer_dim -> { group_by: segment; aggregate: west_n }",
         },
      ],
   },
   {
      name: "keyed join_one with",
      extract: {
         refusal:
            "which is on connection 'credible', into a source on connection",
         reason: CROSS_CONNECTION,
      },
      issue: "#6983",
      about: "A persisted source with primary_key: joined by `join_one: … with`, from a persisted source and from a warehouse source",
      files: {
         "m.malloy": `${HEADER}
import "raw.malloy"

@PERSIST(cust)
source: cust is customers_raw -> {
  select: id, segment, home_region
} extend {
  primary_key: id
}

@PERSIST(order_facts)
source: order_facts is orders_raw -> {
  select: id, customer_id, region, amount
} extend {
  join_one: c is cust with customer_id
}
`,
         "live_join.malloy": `${HEADER}
import "raw.malloy"
import "m.malloy"

source: orders_k is orders_raw extend {
  join_one: c is cust with customer_id
}
`,
      },
      queries: [
         {
            name: "a persisted source joining it with `with`",
            malloy:
               "run: order_facts -> { group_by: c.segment, region; aggregate: t is amount.sum() }",
         },
         {
            name: "a warehouse source joining it with `with`",
            model: "live_join.malloy",
            malloy:
               "run: orders_k -> { group_by: c.segment; aggregate: t is amount.sum() }",
            gaps: {
               "database/off": {
                  kind: "live",
                  issue: "#6983",
                  reason:
                     "a warehouse source joining a database persisted source is answered live: the database manifest is not applied to a joined source",
               },
               "database/on": {
                  kind: "live",
                  issue: "#6983",
                  reason:
                     "a warehouse source joining a database persisted source is answered live: the database manifest is not applied to a joined source",
               },
            },
         },
      ],
   },
   {
      name: "doc, percent and timeframes carried",
      issue: "#7089",
      about: "Stored timeframe columns, #(doc) and # percent on stored and extend-block fields; results' types and annotations must match live",
      files: {
         "m.malloy": `${HEADER}
import "raw.malloy"

@PERSIST(monthly)
source: monthly is orders_raw -> {
  group_by:
    #(doc) "Calendar month of the order"
    order_month is order_date.month
    created_hour is created_at.hour
    order_week is order_date.week
    region
  aggregate:
    total is amount.sum()
    # percent
    discount_rate is discount.avg()
} extend {
  #(doc) "Share of all orders' amount"
  # percent
  measure: share is total.sum() / all(total.sum())
}
`,
      },
      queries: [
         {
            name: "a stored month, with its doc",
            malloy:
               "run: monthly -> { group_by: order_month; aggregate: share }",
         },
         {
            name: "a stored hour and week",
            malloy:
               "run: monthly -> { group_by: created_hour, order_week; aggregate: t is total.sum() }",
         },
         {
            name: "a filter on a stored timeframe",
            malloy:
               "run: monthly -> { where: order_month = @2025-01; group_by: region; aggregate: t is total.sum() }",
         },
         {
            name: "a percent column selected",
            malloy:
               "run: monthly -> { select: region, discount_rate; order_by: region, discount_rate }",
         },
      ],
   },
   {
      name: "extensions of persisted sources",
      extract: {
         refusal: "into a source on connection 'credible'",
         reason: CROSS_CONNECTION,
      },
      about: "A chain of extensions with a where: and a dimension; a query-shaped source over an extension; an extension in another file; and one joining a warehouse source",
      files: {
         "m.malloy": `${HEADER}
import "raw.malloy"

@PERSIST(base_daily)
source: base_daily is orders_raw -> {
  group_by: customer_id, region, status, order_date
  aggregate: total is amount.sum(), n is count()
}

source: ext1 is base_daily extend {
  where: status != 'returned'
  measure: grand is total.sum()
}

source: ext2 is ext1 extend {
  dimension: winter is order_date.month = @2025-01 or order_date.month = @2024-12
}

source: ext2_rollup is ext2 -> {
  group_by: region, winter
  aggregate: g is grand
}
`,
         "other.malloy": `${HEADER}
import "m.malloy"

source: ext_other is ext1 extend {
  measure: orders is n.sum()
}
`,
         "joined.malloy": `${HEADER}
import "raw.malloy"
import "m.malloy"

source: ext_joined is ext2 extend {
  join_one: c is customers_raw on customer_id = c.id
}
`,
      },
      queries: [
         {
            name: "an extension with a where:",
            malloy: "run: ext1 -> { group_by: region; aggregate: grand }",
         },
         {
            name: "an extension of an extension",
            malloy: "run: ext2 -> { group_by: winter; aggregate: grand }",
         },
         {
            name: "a query-shaped source over an extension",
            gaps: { "bigquery:*": BIGQUERY_STRING_THROUGH_QUERY },
            malloy:
               "run: ext2_rollup -> { group_by: winter; aggregate: t is g.sum() }",
         },
         {
            name: "an extension in another file",
            model: "other.malloy",
            malloy:
               "run: ext_other -> { group_by: status; aggregate: orders, grand }",
         },
         {
            name: "an extension joining a warehouse source",
            model: "joined.malloy",
            malloy:
               "run: ext_joined -> { group_by: c.segment; aggregate: grand }",
         },
      ],
   },
   {
      name: "a warehouse join beside a stored source",
      extract: {
         refusal:
            "which is on connection 'credible', into a source on connection",
         reason: CROSS_CONNECTION,
      },
      about: "One model holding a persisted source and, beside it, a warehouse source that joins it: a query on the persisted source alone must still be served",
      files: {
         "m.malloy": `${HEADER}
import "raw.malloy"

@PERSIST(cust_b)
source: cust_b is customers_raw -> {
  select: id, segment
} extend {
  primary_key: id
}

source: orders_b is orders_raw extend {
  join_one: c is cust_b with customer_id
}
`,
      },
      queries: [
         {
            name: "the persisted source alone",
            malloy:
               "run: cust_b -> { group_by: segment; aggregate: n is count() }",
         },
         {
            name: "the warehouse source through its join",
            malloy:
               "run: orders_b -> { group_by: c.segment; aggregate: t is amount.sum() }",
            gaps: {
               "database/off": {
                  kind: "live",
                  issue: "#6643",
                  reason:
                     "a warehouse source joining a database persisted source is answered live: the database manifest is not applied to a joined source",
               },
               "database/on": {
                  kind: "live",
                  issue: "#6643",
                  reason:
                     "a warehouse source joining a database persisted source is answered live: the database manifest is not applied to a joined source",
               },
            },
         },
      ],
   },
   {
      name: "givens and access filters",
      about: "A per-caller where: on a persisted source's extend block, and #(access_filter) gates on an extension of it and on a persisted source itself",
      rowsInFiles: ["orders_raw"],
      files: {
         "m.malloy": `${GIVENS_HEADER}
import "raw.malloy"

given: REGION :: string is 'north'
given: REGIONS :: string[]

@PERSIST(scoped)
source: scoped is orders_raw -> {
  select: id, region, status, amount, order_date
} extend {
  where: region = $REGION
  measure: total is amount.sum()
}

#(access_filter) region in $REGIONS
source: gated_ext is scoped extend {}

#(access_filter) region in $REGIONS
@PERSIST(gated)
source: gated is orders_raw -> {
  select: id, region, status, amount
} extend {
  measure: total is amount.sum()
}
`,
      },
      queries: [
         {
            name: "a per-caller where:, one caller",
            malloy: "run: scoped -> { group_by: status; aggregate: total }",
            givens: { REGION: "north" },
         },
         {
            name: "a per-caller where:, another caller",
            malloy: "run: scoped -> { group_by: status; aggregate: total }",
            givens: { REGION: "east" },
         },
         {
            // The extension's own gate over the `scoped` table. A v1
            // extension inherits `#(materialize)` and stores into that table under
            // its own gate, so plan admits the table past it on either tier
            // (G3). A `#(materialize)` extension inherits nothing, and its
            // base's table holds only ungated rows, so it is a G3 table on
            // every tier too (g-mixed, question 14): served.
            name: "an access-filtered extension",
            malloy: "run: gated_ext -> { group_by: status; aggregate: total }",
            givens: { REGION: "south", REGIONS: ["south", "west"] },
            // Text on Snowflake is not known to be stored unchanged, so its rule is applied live.
            expectOn: { snowflake: "live" },
         },
         {
            // Its own gate: read past it from the table on every tier (G3).
            name: "an access-filtered persisted source",
            malloy: "run: gated -> { group_by: region; aggregate: total }",
            givens: { REGIONS: ["north", "east"] },
            expectOn: { snowflake: "live" },
         },
         {
            // The same table, another caller: a table is read past its own
            // gate (G3), each caller's rows only.
            name: "an access-filtered persisted source, another caller",
            malloy: "run: gated -> { group_by: region; aggregate: total }",
            givens: { REGIONS: ["west"] },
            expectOn: { snowflake: "live" },
         },
         {
            name: "an access-filtered extension, another caller",
            malloy: "run: gated_ext -> { group_by: status; aggregate: total }",
            givens: { REGION: "west", REGIONS: ["west"] },
            expectOn: { snowflake: "live" },
         },
      ],
   },
   {
      name: "#@ -persist readers",
      about: "An extension that opts out with #@ -persist, a reader built on it, and a sibling that does not opt out",
      files: {
         "m.malloy": `${HEADER}
import "raw.malloy"

@PERSIST(summary)
source: summary is orders_raw -> {
  group_by: region, status
  aggregate: total is amount.sum()
}

#@ -persist
source: summary_fresh is summary extend {
  measure: grand is total.sum()
}

source: summary_fresh_rollup is summary_fresh -> {
  group_by: region
  aggregate: g is grand
}

source: summary_kept is summary extend {
  measure: grand is total.sum()
}
`,
      },
      queries: [
         {
            // Malloy core's opt-out, honoured in v1 and v2 alike (plan,
            // question 5, decided 2026-11-12): the reader recomputes live.
            name: "the opted-out reader",
            malloy:
               "run: summary_fresh -> { group_by: region; aggregate: grand }",
            expect: "live",
         },
         {
            name: "a reader built on the opted-out one",
            malloy:
               "run: summary_fresh_rollup -> { group_by: region; aggregate: t is g.sum() }",
            expect: "live",
         },
         {
            name: "a sibling that does not opt out",
            malloy:
               "run: summary_kept -> { group_by: region; aggregate: grand }",
         },
      ],
   },
   {
      name: "chained persisted sources",
      about: "A persisted source built over another, in one file and across files (the bundled persist-multi-level package's shape)",
      files: {
         "rollup.malloy": `${HEADER}
import "base.malloy"

@PERSIST(orders_rollup_x)
source: orders_rollup_x is orders_base -> {
  group_by: region
  aggregate: statuses is count(), t is total_amount.sum()
}
`,
         "base.malloy": `${HEADER}
import "raw.malloy"

@PERSIST(orders_base)
source: orders_base is orders_raw -> {
  group_by: region, status
  aggregate: total_amount is amount.sum()
}

@PERSIST(orders_rollup)
source: orders_rollup is orders_base -> {
  group_by: status
  aggregate: regions is count(), t is total_amount.sum()
}
`,
      },
      queries: [
         {
            name: "the downstream source in the same file",
            extractTolerate: ["number-subtype"],
            model: "base.malloy",
            malloy:
               "run: orders_rollup -> { group_by: status; aggregate: r is regions.sum(), t2 is t.sum() }",
         },
         {
            name: "the downstream source in another file",
            extractTolerate: ["number-subtype"],
            malloy:
               "run: orders_rollup_x -> { group_by: region; aggregate: s is statuses.sum(), t2 is t.sum() }",
         },
         {
            name: "the upstream source through the importer",
            malloy:
               "run: orders_base -> { group_by: status; aggregate: t is total_amount.sum() }",
         },
      ],
   },
   {
      name: "persist on a raw SQL source",
      about: "The persist annotation directly on a duckdb.sql(...) source, with no -> query",
      files: {
         "m.malloy": `${HEADER}

@PERSIST(raw_direct)
source: raw_direct is duckdb.sql("""
  SELECT region, CAST(amount AS DOUBLE) AS amount
  FROM read_csv('data/orders.csv', header=true, all_varchar=true)
""") extend {
  measure: total is amount.sum()
}
`,
      },
      queries: [
         {
            name: "the source itself",
            malloy: "run: raw_direct -> { group_by: region; aggregate: total }",
         },
      ],
   },
   {
      name: "two persisted sources joined across files",
      about: "A persisted dimension source and a persisted fact source in one model, each alone, and the fact joined to the dimension in another file (fixed annotations, not rendered per variant)",
      variants: ["database"],
      files: {
         "m.malloy": `${HEADER}
import "raw.malloy"

#(materialize) name="dim_database"
source: dim_c is customers_raw -> {
  select: id, segment
} extend {
  primary_key: id
}

#(materialize) name="fact_database"
source: fact_s is orders_raw -> {
  select: id, customer_id, region, amount
} extend {
  measure: total is amount.sum()
}
`,
         "joined.malloy": `${HEADER}
import "m.malloy"

source: fact_joined is fact_s extend {
  join_one: c is dim_c with customer_id
}
`,
      },
      queries: [
         {
            name: "the dimension source alone",
            malloy:
               "run: dim_c -> { group_by: segment; aggregate: n is count() }",
         },
         {
            name: "the fact source alone",
            malloy: "run: fact_s -> { group_by: region; aggregate: total }",
         },
         {
            name: "the fact source joined to the dimension",
            model: "joined.malloy",
            malloy:
               "run: fact_joined -> { group_by: c.segment; aggregate: total }",
         },
      ],
   },
   {
      name: "materialize: a refined source with an inline join",
      extract: { refusal: "[extract-not-query]", reason: NOT_QUERY },
      about: "#(materialize) on a source declared by refinement, with an inline-extended join_one and computed dimensions (v2 only: v1 persists query-shaped sources)",
      variants: ["materialize_database"],
      files: {
         "m.malloy": `${HEADER}
import "raw.malloy"

@PERSIST(enriched)
source: enriched is orders_raw extend {
  join_one: c is customers_raw extend {
    dimension: seg_up is upper(segment)
  } on customer_id = c.id
  dimension:
    #(doc) "Month of the order"
    order_month is order_date.month
    big is amount > 100
  measure: total is amount.sum()
}

source: enriched_ext is enriched extend {
  measure: n is count()
}
`,
      },
      queries: [
         {
            name: "a computed timeframe dimension",
            malloy:
               "run: enriched -> { group_by: order_month; aggregate: total }",
         },
         {
            name: "the inline join's dimension",
            malloy:
               "run: enriched -> { group_by: c.seg_up, big; aggregate: total }",
         },
         {
            name: "an extension",
            malloy:
               "run: enriched_ext -> { group_by: region; aggregate: n, total }",
         },
      ],
   },
   {
      name: "materialize: an inline join_one on a composite key",
      extract: { refusal: "[extract-not-query]", reason: NOT_QUERY },
      // The warehouse conformance variant: each warehouse refuses the
      // string key (region) and the source answers live. A query's own gap
      // is read first.
      gaps: {
         "snowflake:materialize_database": STRING_KEY_UNREAD,
         "bigquery:materialize_database": STRING_KEY_UNREAD,
         "postgres:materialize_database": STRING_KEY_UNREAD,
      },
      about: "#(materialize) inline= on a join_one keyed by (region, order_date): each order meets its region's day, stored as columns of the order (v2 only)",
      variants: ["materialize_database"],
      files: {
         "m.malloy": `${HEADER}
import "raw.malloy"

source: region_day is orders_raw -> {
  group_by: region, order_date
  aggregate: day_total is amount.sum(), day_orders is count()
}

@PERSIST(with_day) inline=["d"]
source: with_day is orders_raw extend {
  join_one: d is region_day on
    region = d.region
    and order_date = d.order_date
  measure: total is amount.sum()
}
`,
      },
      queries: [
         {
            name: "a joined dimension",
            malloy:
               "run: with_day -> { group_by: region, d.day_orders; aggregate: total }",
         },
         {
            name: "a row-grain aggregate through the join",
            malloy:
               "run: with_day -> { group_by: region; aggregate: day_share is sum(amount / d.day_total) }",
         },
         {
            name: "an order filtered on its day's total",
            malloy:
               "run: with_day -> { where: d.day_total > 100; aggregate: total, n is count() }",
         },
         {
            name: "an aggregate at the join's own grain",
            malloy:
               "run: with_day -> { group_by: region; aggregate: day_rows is d.count() }",
            gaps: {
               "materialize_database/cutover": {
                  kind: "live",
                  reason:
                     "an aggregate at an inlined join_one's own grain is answered live (COUNT_SEMANTICS): a record computes it once per row of the source",
               },
            },
         },
      ],
   },
   {
      name: "materialize: a refined source",
      extract: { refusal: "[extract-not-query]", reason: NOT_QUERY },
      about: "#(materialize) on a source declared by refinement with a where:, computed dimensions and an extension (v2 only)",
      variants: ["materialize_database"],
      files: {
         "m.malloy": `${HEADER}
import "raw.malloy"

@PERSIST(east_west)
source: east_west is orders_raw extend {
  where: region = 'east' or region = 'west'
  dimension:
    #(doc) "Month of the order"
    order_month is order_date.month
    big is amount > 100
  measure: total is amount.sum()
}

source: east_west_ext is east_west extend {
  measure: n is count()
}
`,
      },
      queries: [
         {
            name: "a computed timeframe dimension",
            malloy:
               "run: east_west -> { group_by: order_month; aggregate: total }",
         },
         {
            name: "a computed boolean dimension",
            malloy: "run: east_west -> { group_by: big; aggregate: total }",
         },
         {
            name: "an extension",
            malloy:
               "run: east_west_ext -> { group_by: region; aggregate: n, total }",
         },
      ],
   },
   {
      name: "rollup on annotated measures",
      about: "A #(rollup) rollup over measures carrying # currency and #(doc)",
      files: {
         "m.malloy": `${HEADER}
import "raw.malloy"

source: orders is orders_raw extend {
  dimension: zone is upper(region)
  # currency
  #(doc) "Revenue"
  @PREAGG(region)
  measure: total is amount.sum()
  #(doc) "Orders"
  @PREAGG(region)
  measure: n is count()
}
`,
      },
      queries: [
         {
            name: "covered by the rollup",
            malloy: "run: orders -> { group_by: region; aggregate: total, n }",
            expect: "rollup",
         },
         {
            name: "a measure expression over the rollup",
            malloy:
               "run: orders -> { group_by: region; aggregate: avg_ is total / n }",
            expect: "rollup",
         },
         {
            name: "not covered (status)",
            malloy: "run: orders -> { group_by: status; aggregate: total }",
            expect: "live",
         },
      ],
   },
   {
      name: "rollup: a distinct count of a grain field",
      about: "#(rollup) on count(x) with x in the grain: the rollup keeps one row per value of x, and a coarser query counts the stored values; x has NULLs; at the grain, coarser, with no grain, grouped by x, filtered on a grain field, on x, on a joined field and outside the grain, a having, two distinct counts in one rollup, a nest, all() and exclude(), counts through a one-to-one, a many-to-one and a one-to-many join, a truncated time in the grain; edge values (0 and -0, NaN) and a source with no rows",
      variants: ["materialize_database"],
      files: {
         "m.malloy": `${HEADER}
import "raw.malloy"

source: orders is orders_raw extend {
  join_one: customers is customers_raw with customer_id
  join_one: twin is orders_raw with id
  join_many: lines is lines_raw on lines.order_id = id
  dimension: created_day is created_at.day
  @PREAGG(region, customer_id)
  measure: buyers is count(customer_id)
  @PREAGG(region, customer_id)
  measure: shipped_buyers is count(customer_id) { where: status = 'shipped' }
  @PREAGG(region, customer_id)
  measure: revenue is amount.sum()
  @PREAGG(region, customer_id)
  measure: revenue_per_buyer is amount.sum() / count(customer_id)
  @PREAGG(region, customers.segment)
  measure: segments is count(customers.segment)
  @PREAGG(region, twin.status)
  measure: twin_statuses is count(twin.status)
  @PREAGG(region, lines.sku)
  measure: skus is count(lines.sku)
  @PREAGG(region, customer_id, status)
  measure: buyers_rs is count(customer_id)
  @PREAGG(region, customer_id, status)
  measure: statuses is count(status)
  @PREAGG(region, customer_id, status)
  measure: orders_rs is count()
  @PREAGG(region, created_day)
  measure: order_days is count(created_day)
}

source: edges is duckdb.sql("""
  SELECT CAST(id AS BIGINT) AS id, region, who, CAST(x AS DOUBLE) AS x
  FROM (VALUES (1, 'north', 'Bob', '0.0'), (2, 'south', 'bob', '-0.0'),
               (3, 'north', 'BOB', 'NaN'), (4, 'south', 'al', 'NaN'),
               (5, 'east', NULL, NULL), (6, 'east', 'al', '1.5')) t(id, region, who, x)
""") extend {
  primary_key: id
  @PREAGG(region, who)
  measure: whos is count(who)
  @PREAGG(region, x)
  measure: xs is count(x)
}

source: no_orders is duckdb.sql("""
  SELECT CAST(id AS BIGINT) AS id, region, CAST(customer_id AS BIGINT) AS customer_id
  FROM (VALUES (1, 'north', 1)) t(id, region, customer_id) WHERE false
""") extend {
  primary_key: id
  @PREAGG(region, customer_id)
  measure: none_buyers is count(customer_id)
}
`,
      },
      queries: [
         {
            name: "the query grain equal to the rollup's",
            malloy:
               "run: orders -> { group_by: region, customer_id; aggregate: buyers }",
            expect: "rollup",
         },
         {
            name: "a coarser grain, beside a sum",
            malloy:
               "run: orders -> { group_by: region; aggregate: buyers, revenue }",
            expect: "rollup",
         },
         {
            name: "no grain at all",
            malloy: "run: orders -> { aggregate: buyers }",
            expect: "rollup",
         },
         {
            name: "grouped by the counted field",
            malloy:
               "run: orders -> { group_by: customer_id; aggregate: buyers }",
            expect: "rollup",
         },
         {
            name: "a filter on a grain field",
            malloy:
               "run: orders -> { where: region = 'north' or region = null; aggregate: buyers }",
            expect: "rollup",
         },
         {
            name: "a filter on the counted field",
            malloy:
               "run: orders -> { where: customer_id > 3; group_by: region; aggregate: buyers }",
            expect: "rollup",
         },
         {
            name: "a having on the distinct count",
            malloy:
               "run: orders -> { group_by: region; aggregate: buyers; having: buyers > 3 }",
            expect: "rollup",
         },
         {
            name: "a filtered distinct count",
            malloy:
               "run: orders -> { group_by: region; aggregate: shipped_buyers }",
            expect: "rollup",
         },
         {
            name: "a ratio of a sum and a distinct count",
            malloy:
               "run: orders -> { group_by: region; aggregate: revenue_per_buyer }",
            expect: "rollup",
         },
         {
            name: "two distinct counts beside a count, one rollup",
            malloy:
               "run: orders -> { group_by: region; aggregate: buyers_rs, statuses, orders_rs }",
            expect: "rollup",
         },
         {
            name: "nested by a grain field",
            malloy:
               "run: orders -> { group_by: region; aggregate: buyers; nest: by_customer is { group_by: customer_id; aggregate: buyers; order_by: customer_id } }",
            expect: "rollup",
         },
         {
            name: "beside all() and exclude() of it",
            malloy:
               "run: orders -> { group_by: region, customer_id; aggregate: buyers, total is all(buyers), in_region is exclude(buyers, customer_id) }",
            expect: "rollup",
         },
         {
            name: "a distinct count through a many-to-one join",
            malloy: "run: orders -> { group_by: region; aggregate: segments }",
            expect: "rollup",
         },
         {
            name: "a distinct count through a one-to-one join",
            malloy:
               "run: orders -> { group_by: region; aggregate: twin_statuses }",
            expect: "rollup",
         },
         {
            name: "a distinct count through a one-to-many join, grouped by its path",
            malloy:
               "run: orders -> { group_by: region, lines.sku; aggregate: skus }",
            expect: "rollup",
         },
         {
            name: "a distinct count through a one-to-many join, coarser than its path (live)",
            malloy: "run: orders -> { group_by: region; aggregate: skus }",
            expect: "live",
         },
         {
            name: "a distinct count of a truncated time, coarser",
            malloy:
               "run: orders -> { group_by: region; aggregate: order_days }",
            expect: "rollup",
         },
         {
            name: "grouped by the raw time the grain truncates (live)",
            malloy:
               "run: orders -> { group_by: created_at; aggregate: order_days }",
            expect: "live",
         },
         {
            name: "a distinct count of the raw time the query writes (live)",
            malloy:
               "run: orders -> { group_by: region; aggregate: t is count(created_at) }",
            expect: "live",
         },
         {
            name: "a filter on a joined field (live)",
            malloy:
               "run: orders -> { where: customers.segment = 'smb'; aggregate: buyers }",
            expect: "live",
         },
         {
            name: "a filter outside the grain (live)",
            malloy:
               "run: orders -> { where: status = 'placed'; aggregate: buyers }",
            expect: "live",
         },
         {
            name: "byte-exact text, coarser",
            malloy: "run: edges -> { aggregate: whos }",
            expect: "rollup",
         },
         {
            name: "0 and -0, and NaN, coarser",
            malloy: "run: edges -> { aggregate: xs }",
            expect: "rollup",
         },
         {
            name: "a source with no rows",
            malloy: "run: no_orders -> { aggregate: none_buyers }",
            expect: "rollup",
         },
      ],
   },
   {
      // Its own database: a `COLLATE` in one answers its text live.
      name: "rollup: a distinct count of NOCASE text",
      about: "#(rollup) on count(x) with x in the grain, x a DuckDB string under NOCASE",
      variants: ["materialize_database"],
      files: {
         "m.malloy": `${HEADER}

source: edges_nocase is duckdb.sql("""
  SELECT CAST(id AS BIGINT) AS id, region, who COLLATE NOCASE AS who
  FROM (VALUES (1, 'north', 'Bob'), (2, 'south', 'bob'), (3, 'north', 'BOB'),
               (4, 'south', 'al'), (5, 'east', NULL)) t(id, region, who)
""") extend {
  primary_key: id
  @PREAGG(region, who)
  measure: whos is count(who)
}
`,
      },
      queries: [
         {
            // The copy cannot prove it compares as NOCASE does: live on
            // both tiers, though a database rollup would keep the collation.
            name: "NOCASE text, coarser (live)",
            malloy: "run: edges_nocase -> { aggregate: whos }",
            expect: "live",
         },
      ],
   },
   {
      name: "persisted view",
      about: "#(materialize) on a view, served only to a query that calls the view exactly (the view leg)",
      variants: ["database"],
      files: {
         "m.malloy": `${HEADER}
import "raw.malloy"

source: ov is orders_raw extend {
  # currency
  #(doc) "Revenue"
  measure: total is amount.sum()
  @PVIEW(ov_by_region)
  view: by_region is { group_by: region; aggregate: total }
}
`,
      },
      gaps: {
         // The view leg exists only with the materialize switch on.
         "database/off": PERSISTED_VIEW_OFF,
      },
      queries: [
         {
            name: "the view called",
            extractTolerate: ["drill-metadata"],
            malloy: "run: ov -> by_region",
            expect: "view",
         },
         {
            name: "a later stage after the view",
            malloy: "run: ov -> by_region -> { select: region, total }",
            expect: "view",
         },
         {
            name: "a refinement (live)",
            malloy: "run: ov -> by_region + { limit: 2 }",
            expect: "live",
         },
      ],
   },
   {
      name: "materialize: a base with measures and views",
      extract: { refusal: "[extract-not-query]", reason: NOT_QUERY },
      about: "A #(materialize) source extending a base that declares measures and a view in the same file (G8: the re-root replaces the base, so it keeps the base's blocks)",
      variants: ["materialize_database"],
      files: {
         "m.malloy": `${HEADER}
import "raw.malloy"

source: orders_base is orders_raw extend {
  # currency
  measure: total is amount.sum()
  measure: n is count()
  view: by_region is { group_by: region; aggregate: total, n }
}

@PERSIST()
source: orders_m is orders_base extend {
  dimension: zone is upper(region)
}
`,
      },
      queries: [
         {
            name: "a base measure by a stored dimension",
            malloy: "run: orders_m -> { group_by: zone; aggregate: total }",
         },
         { name: "the base's view", malloy: "run: orders_m -> by_region" },
         {
            name: "a base measure in a nest",
            malloy:
               "run: orders_m -> { group_by: status; nest: by_zone is { group_by: zone; aggregate: n; order_by: zone } }",
         },
      ],
   },
   {
      name: "a file without the persistence flag",
      about: "A v1 #(materialize) in a model file with no ##! experimental.persistence: Malloy plans it only with the flag, so before the cutover it is never planned (guard 1); the cutover plans it from a build copy that carries the flag (D3)",
      files: {
         "m.malloy": `import "raw.malloy"

@PERSIST(daily_nf)
source: daily_nf is orders_raw -> {
  group_by: region, order_date
  aggregate: total is amount.sum()
} extend {
  measure: grand is total.sum()
}
`,
      },
      gaps: {
         "database/off": UNFLAGGED_BEFORE_CUTOVER,
         "database/on": UNFLAGGED_BEFORE_CUTOVER,
      },
      queries: [
         {
            name: "a stored measure by region",
            malloy: "run: daily_nf -> { group_by: region; aggregate: grand }",
         },
      ],
   },
   {
      name: "an extend block that drops and re-hides stored columns",
      about: "A persisted query whose extend block drops a stored column with except:, and one that renames a stored column and re-hides it with include (review F3: the stored table holds both, and the author's own text removes and re-hides them again)",
      files: {
         "m.malloy": `##! experimental { persistence access_modifiers }
import "raw.malloy"

@PERSIST(dropped)
source: dropped is orders_raw -> {
  select: id, region, status, amount
} extend {
  except: status
  measure: total is amount.sum()
}

@PERSIST(rehidden)
source: rehidden is customers_raw -> {
  select: id, segment, home_region
} extend {
  rename: region_raw is home_region
} include { internal: region_raw; public: * } extend {
  measure: n is count()
  measure: west_n is count() { where: region_raw = 'west' }
}
`,
      },
      variants: ["database"],
      queries: [
         {
            name: "a measure beside the excepted column",
            malloy: "run: dropped -> { group_by: region; aggregate: total }",
         },
         {
            name: "a measure over the re-hidden column",
            malloy:
               "run: rehidden -> { group_by: segment; aggregate: n, west_n }",
         },
      ],
   },
   ...COVERAGE_SHAPES,
];
