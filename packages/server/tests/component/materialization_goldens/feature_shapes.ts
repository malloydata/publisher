// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The goldens' feature packages: one per materialization feature the
 * conformance fixture does not reach, each over the fixture's synthetic data
 * (`data/*.csv`, and `raw.malloy`'s `orders_raw`, `customers_raw` and
 * `lines_raw`). Annotations are written as they are, not rendered per
 * variant. The models follow the R4 specs that test each feature; these
 * freeze the plan, the generated text and the path reports, not the rows,
 * which the R4 specs assert.
 *
 * `storage="lake"` names the destination the package harness wires.
 */

import { RAW_MODEL } from "../r4/conformance/data";
import type { GoldenQuery } from "./package_case";

export interface FeatureShape {
   /** Short and unique: names the golden files. */
   name: string;
   /** Model files; the first is where queries run unless they say otherwise. */
   files: Record<string, string>;
   queries: GoldenQuery[];
   /** Settings beyond the harness's; see `GoldenCase.env`. */
   env?: Record<string, string>;
}

const raw = { "raw.malloy": RAW_MODEL };

/** A `storage=""` on each route that reads a destination. */
const EMPTY_STORAGE: [string, string][] = [
   [
      "a v1 persist",
      `#@ persist storage=""
source: p_empty is orders_raw -> { group_by: region; aggregate: n is count() }`,
   ],
   [
      "a materialize",
      `#(materialize) storage=""
source: m_empty is orders_raw extend { measure: n is count() }`,
   ],
   [
      "a persisted view",
      `source: views is orders_raw extend {
  measure: n is count()
  #@ persist storage=""
  view: v_empty is { group_by: region; aggregate: n }
}`,
   ],
   [
      "a v2 rollup",
      `source: rollups is orders_raw extend {
  #(rollup) grain=["status"] storage=""
  measure: r_empty is amount.max()
}`,
   ],
   [
      "a v1 rollup",
      `source: v1_rollups is orders_raw extend {
  #@ preaggregate grain="region" storage=""
  measure: v1_empty is amount.min()
}`,
   ],
];

/** Gates over rollups and materialized sources, under G3. */
const GATED: Pick<FeatureShape, "files" | "queries"> = {
   files: {
      "m.malloy": `##! experimental { givens access_modifiers }
given: REGION :: string
given: ROLE :: string

import "raw.malloy"

#(access_filter) region = $REGION
source: by_column is orders_raw extend {
  #(rollup) grain=["status", "region"]
  measure: total is amount.sum()
}

#(authorize) 'admin' = $ROLE
source: by_lock is orders_raw extend {
  #(rollup) grain=["status"]
  measure: total is amount.sum()
}

#(access_filter) region = $REGION
#(materialize) storage="lake"
source: gated_mat is orders_raw extend {
  measure:
 n is count()
 total is amount.sum()
}

#(authorize) 'admin' = $ROLE
#(materialize) storage="lake"
source: locked_mat is orders_raw extend {
  measure: n is count()
}
`,
      ...raw,
   },
   queries: [
      {
         name: "a row filter over a rollup",
         malloy: "run: by_column -> { group_by: status; aggregate: total }",
         givens: { REGION: "north", ROLE: "viewer" },
      },
      {
         name: "a lock admitting over a rollup",
         malloy: "run: by_lock -> { group_by: status; aggregate: total }",
         givens: { REGION: "north", ROLE: "admin" },
      },
      {
         name: "a lock refusing",
         malloy: "run: by_lock -> { group_by: status; aggregate: total }",
         givens: { REGION: "north", ROLE: "viewer" },
      },
      {
         name: "a row filter over a materialized source",
         malloy: "run: gated_mat -> { group_by: status; aggregate: n, total }",
         givens: { REGION: "south", ROLE: "viewer" },
      },
      {
         name: "a lock over a materialized source",
         malloy: "run: locked_mat -> { group_by: region; aggregate: n }",
         givens: { REGION: "south", ROLE: "admin" },
      },
   ],
};

export const FEATURE_SHAPES: FeatureShape[] = [
   {
      name: "v1 preaggregate",
      files: {
         "m.malloy": `##! experimental { persistence composite_sources }
import "raw.malloy"

source: orders is orders_raw extend {
  dimension: m is created_at.month
  #@ preaggregate grain="region,m"
  measure: total is amount.sum()
  measure: n is count()
}
`,
         ...raw,
      },
      queries: [
         {
            name: "a covered grain",
            malloy: "run: orders -> { group_by: region; aggregate: total }",
         },
         {
            name: "the timeframe grain",
            malloy: "run: orders -> { group_by: m; aggregate: total }",
         },
         {
            name: "an uncovered dimension",
            malloy: "run: orders -> { group_by: status; aggregate: total }",
         },
         {
            name: "a measure the rollup does not hold",
            malloy: "run: orders -> { group_by: region; aggregate: n }",
         },
      ],
   },
   {
      name: "persisted views",
      files: {
         "m.malloy": `import "raw.malloy"

source: orders is orders_raw extend {
  measure:
    n is count()
    total is amount.sum()
  #@ persist storage="lake"
  view: by_region is { group_by: region; aggregate: n, total }
  #@ persist name="orders_by_status"
  view: by_status is { group_by: status; aggregate: n }
  #@ persist storage="lake"
  view: two_stage is { group_by: region; aggregate: n } -> { select: region, n; where: n > 1 }
  #@ persist storage="lake"
  view: recent is { where: created_at > now - 30 days; group_by: region; aggregate: n }
  view: plain is { group_by: status; aggregate: total }
}

source: north_orders is orders extend {
  where: region = 'north'
}
`,
         ...raw,
      },
      queries: [
         { name: "a storage= view", malloy: "run: orders -> by_region" },
         { name: "a database view", malloy: "run: orders -> by_status" },
         { name: "a two-stage view", malloy: "run: orders -> two_stage" },
         { name: "a rolling-window view", malloy: "run: orders -> recent" },
         { name: "an unpersisted view", malloy: "run: orders -> plain" },
         {
            name: "a persisted view refined",
            malloy: "run: orders -> by_region + { where: region = 'north' }",
         },
         {
            name: "a persisted view through an extension",
            malloy: "run: north_orders -> by_region",
         },
      ],
   },
   {
      name: "materialize with an inline join_one",
      files: {
         "m.malloy": `import "raw.malloy"

source: customers is customers_raw extend {
  dimension: loud_name is upper(name)
  measure: customer_count is count()
}

#(materialize) storage="lake" inline=["customers"]
source: orders_wide is orders_raw extend {
  join_one: customers with customer_id
  dimension: customer_region is customers.home_region
  measure:
    order_count is count()
    total is amount.sum()
    customers_ordering is count(customers.id)
  view: by_segment is { group_by: customers.segment; aggregate: order_count, total }
}

#(materialize) name="orders_wide_local" inline=["customers"]
source: orders_wide_local is orders_raw extend {
  join_one: customers with customer_id
  dimension:
    customer_region is customers.home_region
    customer_segment is customers.segment
  measure:
    order_count is count()
    total is amount.sum()
}
`,
         ...raw,
      },
      queries: [
         {
            name: "a joined dimension, storage=",
            malloy:
               "run: orders_wide -> { group_by: customers.segment; aggregate: order_count, total }",
         },
         {
            name: "a dimension reading the join",
            malloy:
               "run: orders_wide -> { group_by: customer_region; aggregate: customers_ordering }",
         },
         { name: "a declared view", malloy: "run: orders_wide -> by_segment" },
         {
            name: "the joined source's own measure",
            malloy:
               "run: orders_wide -> { group_by: region; aggregate: customers.customer_count }",
         },
         {
            name: "a joined dimension, database",
            malloy:
               "run: orders_wide_local -> { group_by: customers.loud_name; aggregate: total }",
         },
      ],
   },
   {
      // A join_one keyed by two columns, checked as a tuple and stored as
      // columns of each order, beside a key of two columns refused.
      name: "materialize inline= composite key",
      files: {
         "m.malloy": `import "raw.malloy"

source: region_day is orders_raw -> {
  group_by: region, order_date
  aggregate: day_total is amount.sum(), day_orders is count()
}

#(materialize) storage="lake" inline=["d"]
source: orders_day is orders_raw extend {
  join_one: d is region_day on
    region = d.region
    and order_date = d.order_date
  measure: n is count()
}

// Refused: a term that is not an equality between two fields.
#(materialize) storage="lake" inline=["d"]
source: orders_day_filtered is orders_raw extend {
  join_one: d is region_day on region = d.region and d.day_orders > 1
  measure: n is count()
}
`,
         ...raw,
      },
      queries: [
         {
            name: "a joined dimension, served",
            malloy:
               "run: orders_day -> { group_by: d.day_orders; aggregate: n }",
         },
         {
            name: "a refused shape, live",
            malloy:
               "run: orders_day_filtered -> { group_by: d.day_orders; aggregate: n }",
         },
      ],
   },
   {
      // Two inlined join_ones whose uniqueness check could pass while the
      // join matched a row twice, refused and answered live, beside the
      // remedy, which builds.
      name: "materialize inline= join key refusals",
      files: {
         "m.malloy": `##! experimental { parameters }
import "raw.malloy"

source: orders_in(s::string is 'placed') is orders_raw extend {
  where: status = s
}

// Refused: its check would read the default, s = 'placed'.
#(materialize) storage="lake" inline=["shipped"]
source: customers_shipped is customers_raw extend {
  join_one: shipped is orders_in(s is 'shipped') on shipped.customer_id = id
  measure: n is count()
}

// Refused: a bigint key compared to a double.
#(materialize) storage="lake" inline=["customers"]
source: orders_by_amount is orders_raw extend {
  join_one: customers is customers_raw on customers.id = amount
  measure: n is count()
}

// Built: an integer compared to a bigint key, an exact widening.
#(materialize) storage="lake" inline=["customers"]
source: orders_by_int is orders_raw extend {
  dimension: customer_int is customer_id::"INTEGER"
  join_one: customers is customers_raw on customers.id = customer_int
  measure: n is count()
}

// Built: the key compared to a dimension of its own type.
#(materialize) storage="lake" inline=["customers"]
source: orders_by_cast is orders_raw extend {
  dimension: amount_id is amount::"BIGINT"
  join_one: customers is customers_raw on customers.id = amount_id
  measure: n is count()
}
`,
         ...raw,
      },
      queries: [
         {
            name: "a join with arguments, live",
            malloy:
               "run: customers_shipped -> { group_by: shipped.region; aggregate: n }",
         },
         {
            name: "a key compared across types, live",
            malloy:
               "run: orders_by_amount -> { group_by: customers.segment; aggregate: n }",
         },
         {
            name: "an integer key against a bigint, served",
            malloy:
               "run: orders_by_int -> { group_by: customers.segment; aggregate: n }",
         },
         {
            name: "a key compared to a cast dimension, served",
            malloy:
               "run: orders_by_cast -> { group_by: customers.segment; aggregate: n }",
         },
      ],
   },
   {
      name: "pair tables",
      files: {
         "m.malloy": `import "raw.malloy"

source: lines is lines_raw extend {
  measure: qty_total is qty.sum()
}

// One join_many: a one-hop pair table.
#(materialize) storage="lake" inline=["lines"]
source: orders_pair is orders_raw extend {
  join_many: lines on lines.order_id = id
  measure:
    order_n is count()
    amount_sum is amount.sum()
    line_n is lines.count()
    qty_sum is lines.qty.sum()
}

source: orders_with_lines is orders_raw extend {
  join_many: lines on lines.order_id = id
}

// A path of two join_manys: one table, a row flag per level.
#(materialize) storage="lake" inline=["orders", "orders.lines"]
source: customers_path is customers_raw extend {
  join_many: orders is orders_with_lines on orders.customer_id = id
  measure:
    customer_n is count()
    order_n is orders.count()
    qty_sum is orders.lines.qty.sum()
}

// A path and another join_many: two blocks of one table.
#(materialize) storage="lake" inline=["orders.lines", "big_orders"]
source: customers_blocks is customers_raw extend {
  join_many: orders is orders_with_lines on orders.customer_id = id
  join_many: big_orders is orders_raw on big_orders.customer_id = id
  measure:
    customer_n is count()
    qty_sum is orders.lines.qty.sum()
    big_n is big_orders.count()
}
`,
         ...raw,
      },
      queries: [
         {
            name: "one hop: child measures by a parent dimension",
            malloy:
               "run: orders_pair -> { group_by: region; aggregate: order_n, amount_sum, line_n, qty_sum }",
         },
         {
            name: "one hop: grouped by the child",
            malloy:
               "run: orders_pair -> { group_by: lines.sku; aggregate: qty_sum }",
         },
         {
            name: "one hop: parent only",
            malloy: "run: orders_pair -> { aggregate: order_n }",
         },
         {
            name: "a path: the leaf by the root",
            malloy:
               "run: customers_path -> { group_by: segment; aggregate: customer_n, qty_sum }",
         },
         {
            name: "a path: the middle level beside the leaf",
            malloy:
               "run: customers_path -> { group_by: segment; aggregate: order_n, qty_sum }",
         },
         {
            name: "blocks: the first block",
            malloy:
               "run: customers_blocks -> { group_by: segment; aggregate: qty_sum }",
         },
         {
            name: "blocks: the second block",
            malloy:
               "run: customers_blocks -> { group_by: segment; aggregate: big_n }",
         },
         {
            name: "blocks: both blocks",
            malloy:
               "run: customers_blocks -> { group_by: segment; aggregate: qty_sum, big_n }",
         },
      ],
   },
   {
      name: "hidden fields",
      files: {
         "m.malloy": `##! experimental { givens access_modifiers }
given: GROUPS :: string[]

source: base is duckdb.table('data/orders.csv') include { private: id; internal: customer_id; public: * } extend {
  internal dimension: region_code is upper(region)
}

#(access_filter) region in $GROUPS
#(materialize) storage="lake"
source: orders is base extend {
  private dimension: secret is amount * 2
  dimension: north is region_code = 'NORTH'
  measure:
    total is amount.sum()
    n is count()
    secret_total is secret.sum()
}

#(materialize) storage="lake"
source: wide is duckdb.table('data/orders.csv') include { private: amount; public: * } extend {
  measure: amt is amount.sum()
}
`,
      },
      queries: [
         {
            name: "a private dimension's measure under a row filter",
            malloy:
               "run: orders -> { group_by: region; aggregate: total, n, secret_total }",
            givens: { GROUPS: ["north", "south"] },
         },
         {
            name: "an internal dimension",
            malloy: "run: orders -> { group_by: north; aggregate: n }",
            givens: { GROUPS: ["north", "east"] },
         },
         {
            name: "an internal raw column",
            malloy: "run: orders -> { select: customer_id; order_by: 1 }",
            givens: { GROUPS: ["west"] },
         },
         {
            name: "a measure over a private column",
            malloy: "run: wide -> { group_by: status; aggregate: amt }",
         },
      ],
   },
   {
      name: "given terms",
      files: {
         "m.malloy": `##! experimental { givens access_modifiers }
given:
  REGION :: string is 'north'
  MIN_AMT :: number is 0

import "raw.malloy"

// Its own given-reading where:.
#(materialize) storage="lake"
source: own is orders_raw extend {
  where: region = $REGION
  measure:
    n is count()
    total is amount.sum()
}

source: base is orders_raw extend {
  where: region = $REGION
  dimension: at_least is amount >= $MIN_AMT
}

// A where: it inherits from its base.
#(materialize) storage="lake"
source: inherited is base extend {
  measure:
    n is count()
    total is amount.sum()
}

// A where: on a base's given-reading dimension.
#(materialize) storage="lake"
source: by_base_dimension is base extend {
  where: at_least
  measure: n is count()
}

// Both: an inherited term and one of its own.
#(materialize) storage="lake"
source: both is base extend {
  where: amount >= $MIN_AMT
  measure: n is count()
}
`,
         ...raw,
      },
      queries: [
         {
            name: "own term, default given",
            malloy: "run: own -> { group_by: status; aggregate: n, total }",
         },
         {
            name: "own term, a caller's given",
            malloy: "run: own -> { group_by: status; aggregate: n, total }",
            givens: { REGION: "south" },
         },
         {
            name: "inherited term",
            malloy: "run: inherited -> { group_by: status; aggregate: n }",
            givens: { REGION: "east" },
         },
         {
            name: "a base's dimension",
            malloy:
               "run: by_base_dimension -> { group_by: status; aggregate: n }",
            givens: { REGION: "west", MIN_AMT: 50 },
         },
         {
            name: "inherited and own",
            malloy: "run: both -> { group_by: status; aggregate: n }",
            givens: { REGION: "north", MIN_AMT: 100 },
         },
      ],
   },
   {
      name: "rolling windows",
      files: {
         "m.malloy": `import "raw.malloy"

// Lower bound: rows newer than a moving instant.
#(materialize) storage="lake"
source: recent is orders_raw extend {
  where: created_at >= now - 30 days
  measure: n is count()
}

// Upper bound: rows older than a moving instant.
#(materialize) storage="lake"
source: older is orders_raw extend {
  where: created_at < now - 30 days
  measure: n is count()
}

// Two-sided.
#(materialize) storage="lake"
source: between is orders_raw extend {
  where: created_at >= now - 60 days and created_at < now - 30 days
  measure: n is count()
}

source: older_base is orders_raw extend {
  where: now - 30 days > created_at
}

// Inherited from a base.
#(materialize) storage="lake"
source: older_inherited is older_base extend {
  measure: n is count()
}
`,
         ...raw,
      },
      queries: [
         {
            name: "lower",
            malloy: "run: recent -> { group_by: region; aggregate: n }",
         },
         {
            name: "upper",
            malloy: "run: older -> { group_by: region; aggregate: n }",
         },
         {
            name: "two-sided",
            malloy: "run: between -> { group_by: region; aggregate: n }",
         },
         {
            name: "inherited upper",
            malloy:
               "run: older_inherited -> { group_by: region; aggregate: n }",
         },
         {
            name: "upper, narrowed by the query",
            malloy:
               "run: older -> { where: created_at < now - 60 days; group_by: region; aggregate: n }",
         },
      ],
   },
   {
      name: "extension tables and name=",
      files: {
         "m.malloy": `##! experimental.givens
given: REGION :: string is 'east'

import "raw.malloy"

source: orders is orders_raw extend {
  measure:
    n is count()
    total is amount.sum()
}

#(materialize) storage="lake" name="stored_t"
source: stored is orders extend {
  dimension: is_big is amount > 100
}

#(materialize) storage="lake" name="east_t"
source: east is stored extend {
  where: region = 'east'
}

#(materialize) storage="lake" name="east_big_t"
source: east_big is east extend {
  where: is_big
}

#(materialize) storage="lake" name="by_given_t"
source: by_given is stored extend {
  where: region = $REGION
}

#(materialize) storage="lake" name="renamed_t"
source: renamed is stored extend {
  rename: order_id is id
  measure: id_total is order_id.sum()
}

#(materialize) name="database_ext_t"
source: database_ext is orders extend {
  where: status = 'shipped'
}
`,
         ...raw,
      },
      queries: [
         {
            name: "the parent",
            malloy: "run: stored -> { group_by: is_big; aggregate: n, total }",
         },
         {
            name: "an extension with a fixed where:",
            malloy: "run: east -> { group_by: status; aggregate: n }",
         },
         {
            name: "two deep",
            malloy: "run: east_big -> { aggregate: n, total }",
         },
         {
            name: "a given-reading extension",
            malloy: "run: by_given -> { group_by: status; aggregate: n }",
            givens: { REGION: "west" },
         },
         {
            name: "a rename",
            malloy: "run: renamed -> { group_by: region; aggregate: id_total }",
         },
         {
            name: "a database extension",
            malloy: "run: database_ext -> { group_by: region; aggregate: n }",
         },
      ],
   },
   {
      name: "preaggregate rollups and a join to a rollup",
      files: {
         "m.malloy": `import "raw.malloy"

source: lines is lines_raw extend {
  #(rollup) grain=["order_id"]
  measure: qty_total is qty.sum()
  #(rollup) grain=["order_id", "sku"]
  measure: line_n is count()
}

source: orders is orders_raw extend {
  join_many: lines on lines.order_id = id
  dimension: m is created_at.month
  #(rollup) grain=["region"]
  measure: total is amount.sum()
  #(rollup) grain=["region", "m"] storage="lake"
  measure: n is count()
  view: by_region is { group_by: region; aggregate: total }
}
`,
         ...raw,
      },
      queries: [
         {
            name: "a database rollup",
            malloy: "run: orders -> { group_by: region; aggregate: total }",
         },
         {
            name: "a storage= rollup",
            malloy: "run: orders -> { group_by: m; aggregate: n }",
         },
         { name: "a declared view", malloy: "run: orders -> by_region" },
         {
            name: "a join to a rollup",
            malloy:
               "run: orders -> { group_by: region; aggregate: lines.qty_total }",
         },
         {
            name: "a join to a rollup, filtered by the parent",
            malloy:
               "run: orders -> { where: id = 4; aggregate: lines.qty_total, lines.line_n }",
         },
         {
            name: "not covered",
            malloy: "run: orders -> { group_by: status; aggregate: total }",
         },
      ],
   },
   {
      // Reads of a rollup whose rows are not the ones the query reads,
      // answered live by #2160's rules: a join, or an extension, that passes
      // the rolled-up source other arguments than its defaults, and a join
      // keyed across types. Beside them, the defaults written out, served.
      name: "rollup join key and argument refusals",
      files: {
         "m.malloy": `##! experimental { parameters }
import "raw.malloy"

source: lines_in(s::string is 'sku-1') is lines_raw extend {
  where: sku = s
  #(rollup) grain=["order_id"]
  measure: qty_total is qty.sum()
}

source: lines is lines_raw extend {
  #(rollup) grain=["order_id"]
  measure: qty_total is qty.sum()
}

// Live: the rollup holds the rows s = 'sku-1' keeps.
source: orders_args is orders_raw extend {
  join_many: lines is lines_in(s is 'sku-2') on lines.order_id = id
}

// Past the arguments rule: the defaults, written out (live here only for
// its parent key, which the goldens do not check).
source: orders_defaults is orders_raw extend {
  join_many: lines is lines_in(s is 'sku-1') on lines.order_id = id
}

// Live: an extension of an invocation with other arguments.
source: lines_other is lines_in(s is 'sku-2') extend { dimension: one is 1 }

// Live: a bigint key compared to a double.
source: orders_typed is orders_raw extend {
  join_one: lines on lines.order_id = amount
}
`,
         ...raw,
      },
      queries: [
         {
            name: "a join with arguments, live",
            malloy:
               "run: orders_args -> { group_by: region; aggregate: lines.qty_total }",
         },
         {
            name: "a join with the defaults written out, past the arguments rule",
            malloy:
               "run: orders_defaults -> { group_by: region; aggregate: lines.qty_total }",
         },
         {
            name: "an extension of an invocation, live",
            malloy: "run: lines_other -> { aggregate: qty_total }",
         },
         {
            name: "a key compared across types, live",
            malloy:
               "run: orders_typed -> { group_by: region; aggregate: lines.qty_total }",
         },
      ],
   },
   {
      // A `storage=` rollup read through a join_many keyed on the query
      // source's primary key: the join-to-rollup branch reads the query source's
      // stored table beside it, so the plan checks each stored source's key at
      // its own build (the plan's stored-table key checks).
      name: "a storage= rollup read through a join_many",
      files: {
         "m.malloy": `import "raw.malloy"

source: lines is lines_raw extend {
  #(rollup) grain=["order_id"] storage="lake"
  measure: qty_total is qty.sum()
}

#(materialize) storage="lake"
source: orders is orders_raw extend {
  join_many: lines on lines.order_id = id
  measure: n is count()
}
`,
         ...raw,
      },
      queries: [
         {
            name: "the rollup through the join",
            malloy:
               "run: orders -> { group_by: region; aggregate: lines.qty_total }",
         },
         {
            name: "the materialized source alone",
            malloy: "run: orders -> { group_by: region; aggregate: n }",
         },
      ],
   },
   {
      name: "time zones",
      files: {
         "m.malloy": `import "raw.malloy"

source: orders is orders_raw extend {
  dimension: m is created_at.month
  #(rollup) grain=["region", "m"]
  measure: total is amount.sum()
}

source: zoned is orders_raw extend {
  timezone: 'America/Los_Angeles'
  dimension: m is created_at.month
  #(rollup) grain=["region", "m"]
  measure: total is amount.sum()
}

source: rezoned is orders extend { timezone: 'America/New_York' }

#(materialize) storage="lake"
source: mat is orders_raw extend {
  dimension: created_day is created_at.day
  measure: n is count()
}

#(materialize) storage="lake" inline=["customers"]
source: wide is orders_raw extend {
  join_one: customers is customers_raw with customer_id
  measure: n is count()
}
`,
         ...raw,
      },
      queries: [
         {
            name: "a rollup, no zone",
            malloy: "run: orders -> { group_by: m; aggregate: total }",
         },
         {
            name: "a rollup under a query time zone",
            malloy:
               "run: orders -> { timezone: 'America/Los_Angeles'; group_by: m; aggregate: total }",
         },
         {
            name: "a rollup under a nest's time zone",
            malloy:
               "run: orders -> { group_by: region; nest: n is { timezone: 'America/Los_Angeles'; group_by: m; aggregate: total } }",
         },
         {
            name: "a zoned source's rollup",
            malloy: "run: zoned -> { group_by: m; aggregate: total }",
         },
         {
            name: "an extension that sets its own zone",
            malloy: "run: rezoned -> { group_by: m; aggregate: total }",
         },
         {
            name: "a materialized source's stored day, no zone",
            malloy: "run: mat -> { group_by: created_day; aggregate: n }",
         },
         {
            name: "a materialized source's stored day under a query time zone",
            malloy:
               "run: mat -> { timezone: 'America/Los_Angeles'; group_by: created_day; aggregate: n }",
         },
         {
            name: "an inlined join under a query time zone",
            malloy:
               "run: wide -> { timezone: 'America/Los_Angeles'; group_by: customers.segment; aggregate: n }",
         },
      ],
   },
   { name: "gated sources", ...GATED },
   {
      // Every way a declaration names its destination, on every route that
      // reads one: `storage=` beside the route's key (`#@ persist
      // storage=`), inside it (`#@ persist { storage= }`), and on a v1 and a
      // v2 pre-aggregate. Frozen so one placement rule can be shown to read
      // each as it was read before; an empty one, per route, follows.
      name: "storage placement",
      files: {
         "m.malloy": `##! experimental { persistence composite_sources }
import "raw.malloy"

#@ persist storage="lake"
source: p_sibling is orders_raw -> { group_by: region; aggregate: n is count() }

#@ persist { storage="lake" }
source: p_nested is orders_raw -> { group_by: region; aggregate: n is count() }

#@ persist name="p_named" storage="lake"
source: p_named_sibling is orders_raw -> { group_by: status; aggregate: n is count() }

#@ persist { name="p_named_nested" storage="lake" }
source: p_named_nested is orders_raw -> { group_by: status; aggregate: n is count() }

#(materialize) storage="lake"
source: m_storage is orders_raw extend { measure: n is count() }

source: views is orders_raw extend {
  measure: n is count()
  #@ persist storage="lake"
  view: v_sibling is { group_by: region; aggregate: n }
  #@ persist { storage="lake" }
  view: v_nested is { group_by: status; aggregate: n }
}

source: rollups is orders_raw extend {
  #(rollup) grain=["region"] storage="lake"
  measure: r_storage is amount.sum()
}

source: v1_rollups is orders_raw extend {
  #@ preaggregate grain="region" storage="lake"
  measure: v1_sibling is amount.sum()
  #@ preaggregate { grain="status" storage="lake" }
  measure: v1_nested is amount.max()
}
`,
         ...raw,
      },
      queries: [
         { name: "sibling persist", malloy: "run: p_sibling -> { select: * }" },
         { name: "nested persist", malloy: "run: p_nested -> { select: * }" },
         { name: "sibling view", malloy: "run: views -> v_sibling" },
         { name: "nested view", malloy: "run: views -> v_nested" },
         {
            name: "a v2 rollup with a destination",
            malloy:
               "run: rollups -> { group_by: region; aggregate: r_storage }",
         },
         {
            name: "a v1 rollup, sibling",
            malloy:
               "run: v1_rollups -> { group_by: region; aggregate: v1_sibling }",
         },
         {
            name: "a v1 rollup, nested",
            malloy:
               "run: v1_rollups -> { group_by: status; aggregate: v1_nested }",
         },
      ],
   },
   {
      // Texts two readings of Malloy tell apart, where the rewriters read
      // them: non-ASCII names and a `"""` block with a `%{ … }`, each on a
      // stored source the served copy re-roots. (A backtick name with an
      // escape does not compile as a source name; the lexer corpus pins it.)
      name: "lexer edges",
      files: {
         "m.malloy": `##! experimental { persistence }
import "raw.malloy"

#@ persist storage="lake"
source: café is orders_raw -> { group_by: region; aggregate: größe is count() } extend {
  measure: summe is größe.sum()
}

#(materialize) storage="lake" name="orders_cjk"
source: 注文 is orders_raw extend {
  dimension: 地域 is region
  measure: 件数 is count()
}

#@ persist storage="lake"
source: via_sql is duckdb.sql("""select * from %{ orders_raw -> { select: region, amount } }""") -> { group_by: region; aggregate: total is amount.sum() }
`,
         ...raw,
      },
      queries: [
         {
            name: "a non-ASCII source and field",
            malloy: "run: café -> { group_by: region; aggregate: summe }",
         },
         {
            name: "a CJK source, dimension and measure",
            malloy: "run: 注文 -> { group_by: 地域; aggregate: 件数 }",
         },
         {
            name: "a source over a SQL block with Malloy in it",
            malloy: "run: via_sql -> { select: * }",
         },
      ],
   },
   ...EMPTY_STORAGE.map(([route, declaration]) => ({
      name: `storage placement, an empty destination on ${route}`,
      files: {
         "m.malloy": `##! experimental { persistence composite_sources }
import "raw.malloy"

${declaration}
`,
         ...raw,
      },
      queries: [],
   })),
];
