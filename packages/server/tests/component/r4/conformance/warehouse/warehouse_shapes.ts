// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The shapes the warehouse conformance variant runs, and how each renders on
 * a real warehouse.
 *
 * Every conformance shape whose model is plain Malloy over the fixture's raw
 * sources runs unchanged ({@link portableShapes}); the few that write DuckDB
 * SQL (`duckdb.sql(…)`) cannot, and their warehouse counterparts are
 * {@link WAREHOUSE_SHAPES}, over tables of the types only a warehouse has.
 *
 * Rendering differs from the DuckDB fixture's in one way: a table built in
 * the warehouse (the `database` and `materialize_database` variants) is
 * named into the run's scratch schema or dataset, since BigQuery refuses a
 * table outside a dataset and the connection's default schema is shared. A
 * `@PERSIST()` with no name gets one too (`<case>_p<n>`), so these variants
 * do not exercise the readable default name.
 *
 * A finding on a warehouse is a gap like any other, keyed by dialect:
 * `bigquery:<variant>`, `snowflake:*` and so on, on the shape or the query,
 * in shapes.ts and coverage_shapes.ts for the shared shapes and here for the
 * warehouse's own. The DuckDB keys apply too: a gap main has on every
 * engine is a gap here.
 */

import {
   type ConformanceQuery,
   type Expect,
   type Gap,
   type GapMap,
   type Shape,
   SHAPES,
   type Variant,
   VARIANTS,
} from "../shapes";
import { sqlTable, warehouseRawModel } from "./fixture_data";
import type { Dialect, Scratch } from "./targets";

const HEADER = "##! experimental { persistence }";

/** Postgres stores the query-shaped source's sums in types the model does not declare. */
const POSTGRES_DATABASE: Gap = {
   kind: "live",
   reason:
      "on Postgres the database table's stored column types differ from the model's (served-copy-not-served), so it answers live",
};

export const WAREHOUSE_SHAPES: Shape[] = [
   {
      name: "warehouse types: big integers, NUMERIC, zoned timestamps, a mixed-case name",
      about: "A #(materialize) source over a warehouse table carrying INT64/NUMBER(38,0) past 2^53 and negative, a NUMERIC with nine decimal places, a zoned timestamp (BigQuery TIMESTAMP, Snowflake TIMESTAMP_TZ) across offsets, a quoted mixed-case column, and NULLs in each; the next shape is its query-shaped counterpart",
      files: {
         "m.malloy": `${HEADER}
import "raw.malloy"

@PERSIST(typed_p)
source: typed is typed_raw extend {
  measure: big_sum is big.sum()
  measure: big_max is big.max()
  measure: dec_sum is dec.sum()
  measure: n is count()
}
`,
      },
      queries: [
         {
            name: "every column, row by row",
            malloy:
               "run: typed -> { select: id, big, dec, ts, `MixedCase`, g; order_by: id }",
         },
         {
            name: "a sum and a max past 2^53, by group",
            malloy:
               "run: typed -> { group_by: g; aggregate: big_sum, big_max; order_by: g }",
         },
         {
            name: "a NUMERIC sum",
            malloy:
               "run: typed -> { group_by: g; aggregate: dec_sum; order_by: g }",
         },
         {
            name: "grouped by a quoted mixed-case column",
            malloy:
               "run: typed -> { group_by: `MixedCase`; aggregate: n, big_sum; order_by: `MixedCase` }",
         },
         {
            name: "a zoned timestamp's day and hour",
            malloy:
               "run: typed -> { group_by: d is ts.day, h is ts.hour; aggregate: n; order_by: d, h }",
         },
         {
            name: "a zoned timestamp under a query time zone",
            malloy:
               "run: typed -> { timezone: 'Asia/Kolkata'; group_by: d is ts.day; aggregate: n; order_by: d }",
         },
         {
            name: "filtered on a big integer",
            malloy:
               "run: typed -> { where: big > 9007199254740993; aggregate: n, big_sum }",
         },
         {
            name: "NULLs grouped",
            malloy:
               "run: typed -> { group_by: no_big is big is null; aggregate: n, dec_sum; order_by: no_big }",
         },
      ],
   },
   {
      name: "warehouse types, query-shaped",
      about: "A query-shaped persisted source over the warehouse-typed table, as v1 #@ persist and v2 both build it: big-integer and NUMERIC aggregates, a zoned timestamp's minimum and a quoted mixed-case column in its grain",
      files: {
         "m.malloy": `${HEADER}
import "raw.malloy"

@PERSIST(typed_q)
source: typed_q is typed_raw -> {
  group_by: g, \`MixedCase\`, d is ts.day
  aggregate:
    big_sum is big.sum()
    big_max is big.max()
    dec_sum is dec.sum()
    first_ts is ts.min()
    n is count()
} extend {
  measure: total_big is big_sum.sum()
  measure: total_dec is dec_sum.sum()
}
`,
      },
      queries: [
         {
            name: "the stored rows",
            malloy:
               "run: typed_q -> { select: *; order_by: g, `MixedCase`, d }",
         },
         {
            name: "a big-integer and a NUMERIC total, by group",
            malloy:
               "run: typed_q -> { group_by: g; aggregate: total_big, total_dec; order_by: g }",
         },
         {
            name: "by the quoted mixed-case column",
            malloy:
               "run: typed_q -> { group_by: `MixedCase`; aggregate: total_big; order_by: `MixedCase` }",
         },
         {
            name: "a stored zoned timestamp's minimum",
            malloy:
               "run: typed_q -> { group_by: g; aggregate: m is first_ts.min(); order_by: g }",
         },
      ],
      gaps: {
         "postgres:database": POSTGRES_DATABASE,
         "postgres:materialize_database": POSTGRES_DATABASE,
      },
   },
   {
      name: "persist on a warehouse SQL source",
      about: "The persist annotation directly on a wh.sql(...) source, with no -> query: the warehouse port of the DuckDB fixture's 'persist on a raw SQL source'",
      files: {
         "m.malloy": `${HEADER}

@PERSIST(raw_direct)
source: raw_direct is wh.sql("""
  SELECT @COL(region), @COL(amount) FROM @TABLE(orders)
""") extend {
  measure: total is amount.sum()
}
`,
      },
      queries: [
         {
            name: "the source itself",
            malloy:
               "run: raw_direct -> { group_by: region; aggregate: total; order_by: region }",
         },
      ],
   },
   {
      name: "warehouse types under a rollup",
      about: "A rollup over the warehouse-typed table, summing a big integer past 2^53 and a NUMERIC by a string grain",
      files: {
         "m.malloy": `${HEADER}
import "raw.malloy"

source: typed_r is typed_raw extend {
  @PREAGG(g)
  measure: big_sum is big.sum()
  @PREAGG(g)
  measure: dec_sum is dec.sum()
  @PREAGG(g)
  measure: n is count()
}
`,
      },
      queries: [
         {
            name: "a big-integer sum by the grain",
            malloy:
               "run: typed_r -> { group_by: g; aggregate: big_sum; order_by: g }",
            expect: "rollup",
         },
         {
            name: "a NUMERIC sum by the grain",
            malloy:
               "run: typed_r -> { group_by: g; aggregate: dec_sum; order_by: g }",
            expect: "rollup",
         },
         {
            name: "a count, rolled up past the grain",
            malloy: "run: typed_r -> { aggregate: n, big_sum }",
            expect: "rollup",
         },
      ],
   },
   {
      name: "warehouse nested columns: an array and a struct",
      about: "A #(materialize) source over a table with an ARRAY<STRING> and a STRUCT (Snowflake ARRAY and OBJECT), empty and NULL among them. A query that reads the struct or the array is answered live; one that reads neither is served from the table (docs/materialization.md, 'A column the served copy cannot carry')",
      files: {
         "m.malloy": `${HEADER}
import "raw.malloy"

@PERSIST(nested_p)
source: nested is nested_raw extend {
  measure: n is count()
}
`,
      },
      queries: [
         {
            name: "a struct's field",
            gaps: {
               "postgres:*": {
                  kind: "error",
                  reason:
                     "the Postgres stand-in stores the struct as JSONB, which Malloy reads as no struct",
               },
            },
            malloy:
               "run: nested -> { group_by: label is attrs.label; aggregate: n; order_by: label }",
            expect: "live",
         },
         {
            name: "an array's elements",
            malloy:
               "run: nested -> { group_by: tag is tags.each; aggregate: n; order_by: tag }",
            expect: "live",
         },
         {
            name: "a count over the source",
            malloy: "run: nested -> { aggregate: n }",
            // Reads neither column, which the served copy leaves out per
            // query (docs/materialization.md).
            expect: "served",
         },
      ],
   },
   {
      name: "warehouse nest: a big integer and a NUMERIC inside a nest",
      about: "A query-shaped #(materialize) source whose nest carries a sum and a max past 2^53 and a NUMERIC with nine decimal places. docs/materialization.md says a nest of a database table outside DuckDB is never on its table and sends every query over the source live; this checks which queries are served and that each served answer equals live exactly",
      files: {
         "m.malloy": `${HEADER}
import "raw.malloy"

@PERSIST(typed_nest)
source: typed_nest is typed_raw -> {
  group_by: g
  aggregate:
    big_sum is big.sum()
    dec_sum is dec.sum()
    n is count()
  nest: by_kind is {
    group_by: \`MixedCase\`
    aggregate:
      kind_big_sum is big.sum()
      kind_big_max is big.max()
      kind_dec_sum is dec.sum()
  }
}
`,
      },
      queries: [
         {
            name: "the top level, reading no nest",
            malloy:
               "run: typed_nest -> { select: g, big_sum, dec_sum, n; order_by: g }",
         },
         {
            name: "the stored rows, nest included",
            malloy: "run: typed_nest -> { select: *; order_by: g }",
         },
         {
            name: "through the nested rows: a big integer and a NUMERIC",
            malloy:
               "run: typed_nest -> { group_by: k is by_kind.`MixedCase`; aggregate: b is by_kind.kind_big_sum.sum(), m is by_kind.kind_big_max.max(), d is by_kind.kind_dec_sum.sum(); order_by: k }",
         },
      ],
   },
];

/** A shape that writes DuckDB SQL cannot run on another engine. */
function isPortable(shape: Shape): boolean {
   const text = [
      ...Object.values(shape.files),
      ...shape.queries.map((q) => q.malloy),
   ].join("\n");
   return !/\bduckdb\b|\.sql\(/.test(text);
}

/** The shared conformance shapes (coverage_shapes.ts's among them) that run on a warehouse unchanged. */
export function portableShapes(): Shape[] {
   return SHAPES.filter(isPortable);
}

/**
 * Every shape the warehouse variant runs, narrowed by
 * `WAREHOUSE_CONFORMANCE_SHAPES` (a regular expression over shape names).
 */
export function warehouseShapes(): Shape[] {
   const all = [...portableShapes(), ...WAREHOUSE_SHAPES];
   const only = process.env.WAREHOUSE_CONFORMANCE_SHAPES;
   return only ? all.filter((s) => new RegExp(only, "i").test(s.name)) : all;
}

/** The variants a shape runs, narrowed by `WAREHOUSE_CONFORMANCE_VARIANTS`. */
export function warehouseVariants(shape: Shape): Variant[] {
   // An empty setting (the workflow passes "" when no input names one)
   // narrows nothing.
   const only = process.env.WAREHOUSE_CONFORMANCE_VARIANTS?.split(",")
      .map((v) => v.trim())
      .filter(Boolean);
   // Only the variants the corpus serves: a shape's own list may name the
   // extract variant, which extract_conformance.component.spec.ts runs.
   return (shape.variants ?? VARIANTS).filter(
      (v) => VARIANTS.includes(v) && (!only?.length || only.includes(v)),
   );
}

/** A grain or name as a table-name leaf: letters, digits, single underscores. */
function leaf(text: string): string {
   return (
      text
         .toLowerCase()
         .replace(/[^a-z0-9]+/g, "_")
         .replace(/^_+|_+$/g, "") || "t"
   );
}

/**
 * Render a shape's files for one variant on one warehouse. `tag` names the
 * case, so two cases' tables in the one scratch area never meet. As
 * shapes.ts renders them, but every table is named into the scratch area.
 */
export function renderWarehouseFiles(
   shape: Shape,
   variant: Variant,
   scratch: Scratch,
   tag: string,
): Record<string, string> {
   const named = (name: string) => scratch.name(`${tag}_${leaf(name)}`);
   let unnamed = 0;
   const out: Record<string, string> = {
      "raw.malloy": warehouseRawModel(scratch),
   };
   const grainList = (grain: string) =>
      grain
         .split(",")
         .map((g) => `"${g.trim()}"`)
         .join(", ");
   for (const [file, text] of Object.entries(shape.files)) {
      out[file] = qualifyLiteralNames(text, named)
         .replace(/@TABLE\(([^)]*)\)/g, (_m, table: string) =>
            sqlTable(scratch.dialect, scratch, table),
         )
         // A fixture column, quoted: Snowflake's are lower-case, created quoted.
         .replace(/@COL\(([^)]*)\)/g, (_m, column: string) =>
            scratch.dialect === "bigquery" ? `\`${column}\`` : `"${column}"`,
         )
         .replace(
            /@PREAGG\(([^)]*)\)/g,
            (_m, grain: string) =>
               `#(rollup) grain=[${grainList(grain)}] name="${named(`r_${grain}`)}"`,
         )
         .replace(
            /@PVIEW\(([^)]*)\)/g,
            (_m, name: string) => `#(materialize) name="${named(name)}"`,
         )
         .replace(
            /@PERSIST_SPLIT\(([^)]*)\)/g,
            (_m, name: string) => `#@ persist\n#@ name="${named(name)}"`,
         )
         .replace(/@PERSIST\(([^)]*)\)/g, (_m, name: string) => {
            const qualified = named(name || `p${++unnamed}`);
            return variant === "database"
               ? `#@ persist name="${qualified}"`
               : `#(materialize) name="${qualified}"`;
         });
   }
   return out;
}

/**
 * A shape's own materialization annotations, written as text rather than a
 * marker, placed in the scratch area too: an unqualified `name="x"` becomes
 * the case's `named(x)`, and a bare `#(materialize)` or `#@ persist` line
 * (with no `#@ name=` on the next line) gets a name. BigQuery has no default
 * dataset, so an unplaced table there would refuse its build. Runs before the
 * markers are rendered, so it sees only the shape's literal annotations.
 */
function qualifyLiteralNames(
   text: string,
   named: (name: string) => string,
): string {
   let bare = 0;
   const lines = text.split("\n");
   return lines
      .map((line, i) => {
         if (!/^\s*#(\(materialize\)|@ persist\b|\(rollup\))/.test(line)) {
            return line;
         }
         if (/\bname="[^".]*"/.test(line)) {
            return line.replace(
               /\bname="([^".]*)"/,
               (_m, n: string) => `name="${named(n)}"`,
            );
         }
         const splitName = /^\s*#@ name=/.test(lines[i + 1] ?? "");
         if (/\bname=/.test(line) || splitName || /\(rollup\)/.test(line)) {
            return line;
         }
         return `${line} name="${named(`lit${++bare}`)}"`;
      })
      .join("\n");
}

/** The tier a served query must report, as the DuckDB fixture expects it. */
export function expectedTier(
   query: ConformanceQuery,
   variant: Variant,
): Expect {
   return typeof query.expect === "string"
      ? query.expect
      : (query.expect?.[variant] ?? "served");
}

/**
 * The gap a case is declared with: the dialect's own first
 * (`bigquery:database`, `bigquery:*`), then the DuckDB fixture's under the
 * shipped switch (`<variant>/cutover`, the variant, `*`).
 */
export function warehouseGapFor(
   shape: Shape,
   query: { gaps?: GapMap },
   variant: Variant,
   dialect: Dialect,
): Gap | undefined {
   for (const map of [query.gaps, shape.gaps]) {
      const gap =
         map?.[`${dialect}:${variant}`] ??
         map?.[`${dialect}:*`] ??
         map?.[`${variant}/cutover`] ??
         map?.[variant] ??
         map?.["*"];
      if (gap) return gap;
   }
   return undefined;
}
