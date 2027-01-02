// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extract over a stored source, on a real server (docs/extracts.md, "An
 * extract over a stored source"): an extract whose query reads a
 * `#(materialize)` source, a `#(rollup)` base, a `#(materialize)` view it calls
 * or a `#(materialize)` query is built over that stored table, never from the
 * origin's raw rows. Each stored table is changed after the first run (ids
 * shifted by 100) while the origin gains a row (id 9): the extract's next
 * generation holds the stored table's rows, never the new origin row.
 *
 * Each extract records its stored upstreams (`extract.upstreams` of kind
 * `stored`), takes its `dataAsOf` from the run that built them, and waits
 * on them in the build graph. One whose stored upstream the build plan
 * refused is refused alone, answering 409 naming it, and the package
 * loads; one whose stored upstream's target schema does not exist is
 * planned, awaits its build, and is built once the schema is there; one no
 * stored table answers fails its build; and a host's run that names an
 * extract without its stored upstream's table fails it.
 *
 * Opt-in: set PUBLISHER_TEST_POSTGRES_URL to a Postgres server the test may
 * create and drop databases on.
 */

import { DuckDBInstance } from "@duckdb/node-api";
import { PostgresConnection } from "@malloydata/db-postgres";
import {
   afterAll,
   beforeAll,
   describe,
   expect,
   it,
   setDefaultTimeout,
} from "bun:test";
import * as fs from "fs";
import * as path from "path";
import {
   pollUntil,
   spawnServer,
   tempDir,
   type SpawnedServer,
} from "../../harness/spawn_server";

/**
 * A 409's reason as 0.24.x named it, from the body: an extract's refusal
 * answers SOURCE_REFUSED since 0.25.0, told apart by its finding
 * (`load-table-unbuilt`, `load-table-expired`, or the extract's own code),
 * and carries no `detail` since 0.26.0.
 */
function extractReasonOf(body: unknown): unknown {
   const b = body as {
      reason?: unknown;
      finding?: { code?: string };
      extract?: unknown;
   };
   expect(b ?? {}).not.toHaveProperty("detail");
   if (b?.reason !== "SOURCE_REFUSED") return b?.reason;
   const code = b.finding?.code;
   if (code === "load-table-expired") return "EXTRACT_EXPIRED";
   if (!b.extract) return b.reason;
   return code === "load-table-unbuilt"
      ? "EXTRACT_AWAITING_BUILD"
      : "EXTRACT_REFUSED";
}

setDefaultTimeout(600_000);

const url = process.env.PUBLISHER_TEST_POSTGRES_URL;
const ENV = "e";

const H = "##! experimental.persistence\n";

/**
 * An extract over a stored day that two queries in one `zone` pass on, one of
 * them through a join.
 */
function zonedPassed(zone: string, then = ""): string {
   const tz = `timezone: '${zone}'`;
   return `${H}source: v is pg.table('public.orders') -> { ${tz}; group_by: id, order_day is updated_at.day${then} }
source: q is v -> { ${tz}; group_by: id, order_day } extend { primary_key: id }
source: b is pg.table('public.orders') extend { ${tz} join_one: q on id = q.id }
#(materialize)
source: t is b -> { ${tz}; group_by: id, order_day is q.order_day }

#(extract) into="credible.e_zp" freshness.window="1h"
query: e_zp_extract is t -> { ${tz}; group_by: id, order_day }

source: e_zp is credible.table('e_zp') extend { measure: n is count() }
`;
}

/** Extracts over `s`, whose stored table does not give `d.amount` back exactly. */
const JOINED_AMOUNTS = {
   e_ja_all: "s -> { group_by: id, amount is d.amount }",
   e_ja_sum: "s -> { aggregate: top is max(d.amount), n is count() }",
   e_ja_where: "scoped -> { group_by: id }",
   e_ja_filter: "s -> { where: d.amount > 1.5; group_by: id }",
   e_ja_both: "both -> { group_by: id, amount is d.amount, other is t.id }",
   e_ja_again: "again -> { group_by: id, shown }",
   e_ja_again_where: "again -> { where: id != 1; group_by: id, shown }",
   // The plan refuses the table of `refused`, and with it that of `over_refused`.
   e_ja_over_again: "refused -> { group_by: id, next }",
   e_ja_over_over: "over_refused -> { group_by: next, n }",
   e_ja_total:
      "s -> { aggregate: is_over_one is pick 1 when own.sum() > 1 else 0 }",
   // The plan refuses the table of `summed`.
   e_ja_over_total: "summed -> { group_by: id }",
};

/** Extracts over a stored source whose table the plan refuses. */
const REFUSED_STRICT = {
   e_js_again: "refused -> { group_by: id, next }",
   e_js_over: "over_refused -> { group_by: next, n }",
   e_js_total:
      "summed -> { group_by: id, is_over_one is pick 1 when z > 1 else 0 }",
};

/** `keys` of `s`, and `over` of each stored source that is refused or is over one. */
const joinedAmounts = (keys = "", over = "") => `${H}
source: d is pg.table('public.orders') extend { primary_key: id }
#(materialize) inline=["d"] ${keys}
source: s is pg.table('public.orders') extend {
  primary_key: id
  join_one: d on id = d.id
  dimension:
    own is d.id
    shown is length(amount::string)
}
#(materialize)
source: t is pg.table('public.orders') extend { primary_key: id }
#(materialize) ${over}
source: summed is s -> { group_by: id; aggregate: z is own.sum() }
source: scoped is s extend { where: d.amount > 1.5 }
source: both is s extend { join_one: t on id = t.id }
source: again is s extend { except: amount } extend {
  dimension: amount is 7
  where: id != 9
}
#(materialize)
source: texted is pg.sql("select id, amount from public.orders") extend {
  dimension:
    a is id
    next is a + 1
}
#(materialize) ${over}
source: refused is texted extend { except: a } extend {
  dimension: a is 7
} -> { group_by: id, next }
#(materialize) ${over}
source: over_refused is refused -> { group_by: next; aggregate: n is count() }
`;

/**
 * Each package, and the reader of its extract when it builds one. One with no stored
 * table that holds what its query reads as live does is built from its origin.
 */
const PKGS: Record<
   string,
   {
      text: string;
      reader?: string;
      files?: Record<string, string>;
      /** What its `publisher.json` says under this key. */
      materialization?: Record<string, unknown>;
   }
> = {
   over_mat: {
      reader: "e_mat",
      text: `${H}#(materialize)
source: m is pg.table('public.orders') extend { measure: total is amount.sum() }

#(extract) into="credible.e_mat" freshness.window="1h"
query: e_mat_extract is m -> { group_by: id; aggregate: total }

source: e_mat is credible.table('e_mat') extend { measure: n is count() }
`,
   },
   over_rollup: {
      reader: "e_roll",
      text: `${H}source: r is pg.table('public.orders') extend {
  #(rollup) grain=[id]
  measure: total is amount.sum()
}

#(extract) into="credible.e_roll" freshness.window="1h"
query: e_roll_extract is r -> { group_by: id; aggregate: total }

source: e_roll is credible.table('e_roll') extend { measure: n is count() }
`,
   },
   over_view: {
      reader: "e_view",
      text: `${H}source: v is pg.table('public.orders') extend {
  measure: total is amount.sum()
  #(materialize)
  view: by_id is { group_by: id; aggregate: total }
}

#(extract) into="credible.e_view" freshness.window="1h"
query: e_view_extract is v -> by_id

source: e_view is credible.table('e_view') extend { measure: n is count() }
`,
   },
   over_pq: {
      reader: "e_pq",
      text: `${H}#(materialize)
query: pq is pg.table('public.orders') -> { group_by: id; aggregate: total is amount.sum() }

#(extract) into="credible.e_pq" freshness.window="1h"
query: e_pq_extract is pq

source: e_pq is credible.table('e_pq') extend { measure: n is count() }
`,
   },
   // A rollup base declared in a file the model imports, and a persisted
   // query over a source its own file imports: Malloy inlines an imported
   // source, which each leg reads under its declared name.
   imp_rollup: {
      reader: "e_iroll",
      files: {
         "f.malloy": `${H}source: r is pg.table('public.orders') extend {
  #(rollup) grain=[id]
  measure: total is amount.sum()
}
`,
      },
      text: `${H}import "f.malloy"

#(extract) into="credible.e_iroll" freshness.window="1h"
query: e_iroll_extract is r -> { group_by: id; aggregate: total }

source: e_iroll is credible.table('e_iroll') extend { measure: n is count() }
`,
   },
   imp_pq: {
      reader: "e_ipq",
      files: {
         "g.malloy": `${H}source: s is pg.table('public.orders') extend { measure: total is amount.sum() }
`,
         "f.malloy": `${H}import "g.malloy"

#(materialize)
query: pq is s -> { group_by: id; aggregate: total }
`,
      },
      text: `${H}import "f.malloy"

#(extract) into="credible.e_ipq" freshness.window="1h"
query: e_ipq_extract is pq

source: e_ipq is credible.table('e_ipq') extend { measure: n is count() }
`,
   },
   // Names holding `__`: a view, a query and a source.
   over_view_dunder: {
      reader: "e_vd",
      text: `${H}source: v is pg.table('public.orders') extend {
  measure: total is amount.sum()
  #(materialize)
  view: by__id is { group_by: id; aggregate: total }
}

#(extract) into="credible.e_vd" freshness.window="1h"
query: e_vd_extract is v -> by__id

source: e_vd is credible.table('e_vd') extend { measure: n is count() }
`,
   },
   over_pq_dunder: {
      reader: "e_pqd",
      text: `${H}#(materialize)
query: p__q is pg.table('public.orders') -> { group_by: id; aggregate: total is amount.sum() }

#(extract) into="credible.e_pqd" freshness.window="1h"
query: e_pqd_extract is p__q

source: e_pqd is credible.table('e_pqd') extend { measure: n is count() }
`,
   },
   over_mat_dunder: {
      reader: "e_md",
      text: `${H}#(materialize)
source: m__x is pg.table('public.orders') extend { measure: total is amount.sum() }

#(extract) into="credible.e_md" freshness.window="1h"
query: e_md_extract is m__x -> { group_by: id; aggregate: total }

source: e_md is credible.table('e_md') extend { measure: n is count() }
`,
   },
   // Its stored upstream is refused from the text: an incremental refresh
   // cannot keep a window function's values. The extract copies no numeric:
   // Postgres gives one computed over that stage no scale, and the origin's
   // own finding on it would be reported in place of the upstream's.
   refused: {
      text: `${H}#(materialize) refresh="incremental" watermark="updated_at"
source: g is pg.table('public.orders') -> {
  group_by: id, updated_at, amount
  calculate: prev is lag(amount)
} extend { measure: total is amount.sum() }

#(extract) into="credible.e_gone" freshness.window="1h"
query: e_gone_extract is g -> { group_by: id }

source: e_gone is credible.table('e_gone') extend { measure: n is count() }
`,
   },
   // Its stored upstream's name= names a schema that does not exist yet: a
   // published version plans it, and only its build checks the schema.
   no_schema: {
      text: `${H}#(materialize) name="later_schema.placed"
source: g is pg.table('public.orders') extend { measure: total is amount.sum() }

#(extract) into="credible.e_later" freshness.window="1h"
query: e_later_extract is g -> { group_by: id; aggregate: total }

source: e_later is credible.table('e_later') extend { measure: n is count() }
`,
   },
   // Two views whose build sources share a name: both refused, and the
   // extract reading one is refused too, never built from the origin.
   collision: {
      text: `${H}source: a__b is pg.table('public.orders') extend {
  measure: total is amount.sum()
  #(materialize)
  view: c is { group_by: id; aggregate: total }
}

source: a is pg.table('public.orders') extend {
  measure: total is amount.sum()
  #(materialize)
  view: b__c is { group_by: id; aggregate: total }
}

#(extract) into="credible.e_coll" freshness.window="1h"
query: e_coll_extract is a -> b__c

source: e_coll is credible.table('e_coll') extend { measure: n is count() }
`,
   },
   // Two files whose persisted views' build sources share a name
   // (`a__b -> c` in f1, `a -> b__c` in f2): each extract reads its own
   // file's stored table.
   coll_files: {
      files: {
         "f1.malloy": `${H}source: a__b is pg.table('public.orders') extend {
  measure: total is amount.sum()
  #(materialize)
  view: c is { where: id = 1; group_by: id; aggregate: total }
}
`,
         "f2.malloy": `${H}source: a is pg.table('public.orders') extend {
  measure: total is amount.sum()
  #(materialize)
  view: b__c is { where: id = 2; group_by: id; aggregate: total }
}
`,
      },
      text: `${H}import "f1.malloy"
import "f2.malloy"

#(extract) into="credible.e_cf1" freshness.window="1h"
query: e_cf1_extract is a__b -> c

#(extract) into="credible.e_cf2" freshness.window="1h"
query: e_cf2_extract is a -> b__c

source: e_cf1 is credible.table('e_cf1') extend { measure: n is count() }
source: e_cf2 is credible.table('e_cf2') extend { measure: n is count() }
`,
   },
   // A stored view called through an extension: no stored table answers it.
   via_extend: {
      text: `${H}source: v is pg.table('public.orders') extend {
  measure: total is amount.sum()
  #(materialize)
  view: by_id is { group_by: id; aggregate: total }
}

source: ve is v extend {}

#(extract) into="credible.e_ve" freshness.window="1h"
query: e_ve_extract is ve -> by_id

source: e_ve is credible.table('e_ve') extend { measure: n is count() }
`,
   },
   // Reads of a stored view no stored table answers: each is refused at
   // plan time, never built from the origin.
   u_inline_ext: {
      text: `${H}source: v is pg.table('public.orders') extend {
  measure: total is amount.sum()
  #(materialize)
  view: by__id is { group_by: id; aggregate: total }
  view: w is by__id -> { group_by: id }
}


#(extract) into="credible.e_u_inline_ext" freshness.window="1h"
query: e_u_inline_ext_extract is v extend { measure: z is count() } -> by__id

source: e_u_inline_ext is credible.table('e_u_inline_ext') extend { measure: n is count() }
`,
   },
   u_src_ext: {
      text: `${H}source: v is pg.table('public.orders') extend {
  measure: total is amount.sum()
  #(materialize)
  view: by__id is { group_by: id; aggregate: total }
  view: w is by__id -> { group_by: id }
}
source: s is v extend { measure: z is count() } -> by__id

#(extract) into="credible.e_u_src_ext" freshness.window="1h"
query: e_u_src_ext_extract is s -> { group_by: id }

source: e_u_src_ext is credible.table('e_u_src_ext') extend { measure: n is count() }
`,
   },
   u_nest: {
      text: `${H}source: v is pg.table('public.orders') extend {
  measure: total is amount.sum()
  #(materialize)
  view: by__id is { group_by: id; aggregate: total }
  view: w is by__id -> { group_by: id }
}


#(extract) into="credible.e_u_nest" freshness.window="1h"
query: e_u_nest_extract is v -> { nest: by__id } -> { group_by: id is by__id.id }

source: e_u_nest is credible.table('e_u_nest') extend { measure: n is count() }
`,
   },
   u_join_inline: {
      text: `${H}source: v is pg.table('public.orders') extend {
  measure: total is amount.sum()
  #(materialize)
  view: by__id is { group_by: id; aggregate: total }
  view: w is by__id -> { group_by: id }
}


#(extract) into="credible.e_u_join_inline" freshness.window="1h"
query: e_u_join_inline_extract is v -> { extend: { join_one: j is v -> by__id on id = j.id } group_by: id, jid is j.id }

source: e_u_join_inline is credible.table('e_u_join_inline') extend { measure: n is count() }
`,
   },
   u_join_src: {
      text: `${H}source: v is pg.table('public.orders') extend {
  measure: total is amount.sum()
  #(materialize)
  view: by__id is { group_by: id; aggregate: total }
  view: w is by__id -> { group_by: id }
}
source: s2 is pg.table('public.orders') extend { join_one: j is v -> by__id on id = j.id }

#(extract) into="credible.e_u_join_src" freshness.window="1h"
query: e_u_join_src_extract is s2 -> { group_by: id, jid is j.id }

source: e_u_join_src is credible.table('e_u_join_src') extend { measure: n is count() }
`,
   },
   u_view_in_view: {
      text: `${H}source: v is pg.table('public.orders') extend {
  measure: total is amount.sum()
  #(materialize)
  view: by__id is { group_by: id; aggregate: total }
  view: w is by__id -> { group_by: id }
}


#(extract) into="credible.e_u_view_in_view" freshness.window="1h"
query: e_u_view_in_view_extract is v -> w

source: e_u_view_in_view is credible.table('e_u_view_in_view') extend { measure: n is count() }
`,
   },
   u_src_query: {
      text: `${H}source: v is pg.table('public.orders') extend {
  measure: total is amount.sum()
  #(materialize)
  view: by__id is { group_by: id; aggregate: total }
  view: w is by__id -> { group_by: id }
}
source: s is v -> by__id

#(extract) into="credible.e_u_src_query" freshness.window="1h"
query: e_u_src_query_extract is s -> { group_by: id }

source: e_u_src_query is credible.table('e_u_src_query') extend { measure: n is count() }
`,
   },
   u_star_nest: {
      text: `${H}source: st is pg.table('public.orders') extend {
  #(materialize)
  view: all_rows is { select: * }
}


#(extract) into="credible.e_u_star_nest" freshness.window="1h"
query: e_u_star_nest_extract is st -> { nest: all_rows } -> { group_by: id is all_rows.id }

source: e_u_star_nest is credible.table('e_u_star_nest') extend { measure: n is count() }
`,
   },
   u_star_join: {
      text: `${H}source: st is pg.table('public.orders') extend {
  #(materialize)
  view: all_rows is { select: * }
}
source: s3 is pg.table('public.orders') extend { join_one: j is st -> all_rows on id = j.id }

#(extract) into="credible.e_u_star_join" freshness.window="1h"
query: e_u_star_join_extract is s3 -> { group_by: id, jid is j.id }

source: e_u_star_join is credible.table('e_u_star_join') extend { measure: n is count() }
`,
   },
   // A same-named view of another base, beside a source that stores one:
   // not the stored view, so neither refused nor read from it.
   u_inherits: {
      text: `${H}source: v is pg.table('public.orders') extend {
  measure: total is amount.sum()
  #(materialize)
  view: by__id is { group_by: id; aggregate: total }
}
source: other_base is pg.table('public.orders') extend {
  view: by__id is { group_by: id }
}
source: inh is other_base extend { join_one: vv is v on id = vv.id }

#(extract) into="credible.e_u_inherits" freshness.window="1h"
query: e_u_inherits_extract is inh -> by__id

source: e_u_inherits is credible.table('e_u_inherits') extend { measure: n is count() }
`,
   },
   // A refined call of a stored query: its table answers only the query.
   u_pq_refine: {
      text: `${H}#(materialize)
query: pq is pg.table('public.orders') -> { group_by: id; aggregate: total is amount.sum() }

#(extract) into="credible.e_u_pq_refine" freshness.window="1h"
query: e_u_pq_refine_extract is pq + { limit: 10 }

source: e_u_pq_refine is credible.table('e_u_pq_refine') extend { measure: n is count() }
`,
   },
   // A stored day read on the source that stores it, in the zone it was cut
   // in (answered from the table), and by a source in a UTC query of its own
   // (which cuts it again, so no stored table answers).
   zoned_match: {
      reader: "e_zm",
      text: `${H}#(materialize)
source: d is pg.table('public.orders') -> { timezone: 'Europe/Paris'; group_by: id, order_day is updated_at.day }

#(extract) into="credible.e_zm" freshness.window="1h"
query: e_zm_extract is d -> { timezone: 'Europe/Paris'; group_by: id, order_day }

source: e_zm is credible.table('e_zm') extend { measure: n is count() }
`,
   },
   zoned_passed_utc: { text: zonedPassed("UTC") },
   zoned_passed_paris: { text: zonedPassed("Europe/Paris") },
   zoned_beside_nest: {
      text: zonedPassed("Europe/Paris", "; nest: n is { group_by: amount }"),
   },
   zoned_two_stages: {
      text: zonedPassed("Europe/Paris", " } -> { group_by: id, order_day"),
   },
   unzoned_choice: {
      text: `${H}source: d is pg.table('public.orders') -> { group_by: id, day_x is updated_at.day, day_y is updated_at.month } extend { primary_key: id }
#(materialize) inline=["d"]
source: chosen is pg.table('public.orders') extend {
  primary_key: id
  join_one: d on id = d.id
  dimension: order_day is pick d.day_x when id > 1 else d.day_y
}

#(extract) into="credible.e_uc" freshness.window="1h"
query: e_uc_extract is chosen -> { group_by: id, order_day }

source: e_uc is credible.table('e_uc') extend { measure: n is count() }
`,
   },
   ...Object.fromEntries(
      (["UTC", "Europe/Paris"] as const).map((zone, i) => [
         `one_zone_${i}`,
         {
            text: `${H}source: d is pg.table('public.orders') -> { timezone: '${zone}'; group_by: id, day_x is updated_at.day } extend { primary_key: id }
#(materialize)
source: chosen is d extend { timezone: '${zone}' dimension: order_day is pick day_x when lower('A') = 'a' else null }
#(materialize)
source: greater is d extend { dimension: order_day is greatest(day_x, day_x) }

#(extract) into="credible.e_oz${i}" freshness.window="1h"
query: e_oz${i}_extract is chosen -> { timezone: '${zone}'; group_by: id, order_day }
#(extract) into="credible.e_og${i}" freshness.window="1h"
query: e_og${i}_extract is greater -> { timezone: '${zone}'; group_by: id, order_day }

source: e_oz${i} is credible.table('e_oz${i}') extend { measure: n is count() }
source: e_og${i} is credible.table('e_og${i}') extend { measure: n is count() }
`,
         },
      ]),
   ),
   zoned_reader: {
      text: `${H}#(materialize)
source: d is pg.table('public.orders') -> { timezone: 'Europe/Paris'; group_by: id, order_day is updated_at.day }
source: by_day is d -> { group_by: id, order_day }

#(extract) into="credible.e_zr" freshness.window="1h"
query: e_zr_extract is by_day -> { group_by: id, order_day }

source: e_zr is credible.table('e_zr') extend { measure: n is count() }
`,
   },
   // A stored source read at its default, and with another argument.
   other_argument: {
      text: `##! experimental { persistence parameters }
#(materialize)
source: one(which::number is 1) is pg.table('public.orders') extend { where: id = which }

#(extract) into="credible.e_arg_default" freshness.window="1h"
query: e_arg_default_extract is one(which is 1) -> { group_by: id }
#(extract) into="credible.e_arg_other" freshness.window="1h"
query: e_arg_other_extract is one(which is 2) -> { group_by: id }

source: e_arg_default is credible.table('e_arg_default') extend { measure: n is count() }
source: e_arg_other is credible.table('e_arg_other') extend { measure: n is count() }
`,
   },
   joined_amounts: {
      text:
         joinedAmounts() +
         Object.entries(JOINED_AMOUNTS)
            .map(
               ([name, text]) => `
#(extract) into="credible.${name}" freshness.window="1h"
query: ${name}_extract is ${text}
source: ${name} is credible.table('${name}') extend { measure: rows_held is count() }
`,
            )
            .join("") +
         `
#(extract) into="credible.e_ja_chain" freshness.window="1h"
query: e_ja_chain_extract is e_ja_all -> { group_by: id, amount }
source: e_ja_chain is credible.table('e_ja_chain') extend { measure: n is count() }
`,
   },
   // The stored sources whose tables the plan refuses, each never answered live.
   joined_strict: {
      text:
         joinedAmounts(
            "",
            'freshness.window="1h" freshness.fallback="refuse"',
         ) +
         Object.entries(REFUSED_STRICT)
            .map(
               ([name, text]) => `
#(extract) into="credible.${name}" freshness.window="1h"
query: ${name}_extract is ${text}
source: ${name} is credible.table('${name}')
`,
            )
            .join(""),
   },
   joined_refuse: {
      text: `${joinedAmounts('freshness.window="1h" freshness.fallback="refuse"')}
#(extract) into="credible.e_jr" freshness.window="1h"
query: e_jr_extract is s -> { group_by: id, amount is d.amount }
source: e_jr is credible.table('e_jr') extend { measure: n is count() }
`,
   },
   // Stored sources with a bound, each built in the run that builds its extract: a
   // window alone is a bound of twice the window.
   bounded: {
      text: ["window", "max"]
         .map(
            (key) => `#(materialize) freshness.${key}="1h"
source: by_${key} is pg.table('public.orders') -> { group_by: id, by_${key} is amount }
#(extract) into="credible.e_by_${key}" freshness.max="7d"
source: copy_${key} is by_${key} -> { select: id }
`,
         )
         .join(""),
   },
   // The package's window is the source's, which writes none.
   bounded_by_package: {
      materialization: { freshness: { window: "1h" } },
      text: `#(materialize)
source: by_package is pg.table('public.orders') -> { group_by: id, by_package is amount }
#(extract) into="credible.e_by_package" freshness.max="7d"
source: copy_package is by_package -> { select: id }
`,
   },
   // A stored table that does not give a field back, beside one with a bound.
   joined_beside: {
      text: `${joinedAmounts()}
#(materialize) freshness.window="1h"
source: late is pg.table('public.orders') -> { group_by: id } extend { primary_key: id }
source: beside is s extend { join_one: late on id = late.id }
#(extract) into="credible.e_jb" freshness.window="1h"
query: e_jb_extract is beside -> { group_by: id, amount is d.amount, other is late.id }
source: e_jb is credible.table('e_jb') extend { measure: n is count() }
`,
   },
   joined_gone: {
      text: `${H}source: d is pg.table('public.rates') extend { primary_key: id }
#(materialize) inline=["d"]
source: s is pg.table('public.orders') extend {
  primary_key: id
  join_one: d on id = d.id
}
#(extract) into="credible.e_jg" freshness.window="1h"
query: e_jg_extract is s -> { group_by: id, rate is d.rate }
source: e_jg is credible.table('e_jg') extend { measure: n is count() }
`,
   },
   // No stored table answers: it groups finer than the rollup's grain.
   finer: {
      text: `${H}source: f is pg.table('public.orders') extend {
  #(rollup) grain=[id]
  measure: total is amount.sum()
}

#(extract) into="credible.e_finer" freshness.window="1h"
query: e_finer_extract is f -> { group_by: id, updated_at; aggregate: total }
`,
   },
};

type Entry = {
   sourceEntityId?: string;
   physicalTableName?: string;
   builtAt?: string;
   generation?: number;
   dataAsOf?: string;
   extract?: { upstreams?: Record<string, unknown>[] };
};

type Run = {
   status?: string;
   manifest?: {
      entries?: Record<string, Entry>;
      failures?: Record<string, { reason?: string }>;
   };
   createStatus?: number;
   created?: Record<string, unknown>;
};

describe.skipIf(!url)("an extract over a stored source", () => {
   const token = Math.random().toString(36).slice(2, 8);
   const catalogDb = `xos_catalog_${token}`;
   const originDb = `xos_origin_${token}`;
   let admin: PostgresConnection;
   let origin: PostgresConnection;
   const cleanups: (() => void)[] = [];
   const dirs: Record<string, string> = {};
   let server: SpawnedServer;

   const api = (pkg: string) =>
      `${server.baseUrl}/api/v0/environments/${ENV}/packages/${pkg}`;
   const getJson = async (u: string) => {
      const r = await fetch(u);
      return { status: r.status, body: (await r.json()) as never };
   };

   async function run(pkg: string, body: unknown = {}): Promise<Run> {
      const res = await fetch(`${api(pkg)}/materializations`, {
         method: "POST",
         headers: { "content-type": "application/json" },
         body: JSON.stringify(body),
      });
      const created = (await res.json()) as Record<string, unknown>;
      if (res.status !== 201) return { createStatus: res.status, created };
      let settled: Run = {};
      await pollUntil(async () => {
         settled = (await (
            await fetch(`${api(pkg)}/materializations/${created.id}`)
         ).json()) as Run;
         return [
            "MANIFEST_FILE_READY",
            "FAILED",
            "CANCELLED",
            "MANIFEST_FAILED",
         ].includes(String(settled.status));
      }, 240_000);
      return settled;
   }

   async function query(pkg: string, malloy: string) {
      const res = await fetch(`${api(pkg)}/models/${pkg}.malloy/query`, {
         method: "POST",
         headers: { "content-type": "application/json" },
         body: JSON.stringify({ query: malloy, compactJson: true }),
      });
      const body = (await res.json()) as Record<string, unknown>;
      return res.status === 200
         ? { status: 200, rows: JSON.parse(String(body.result)) as never[] }
         : { status: res.status, body };
   }

   type PlanSource = {
      sourceEntityId: string;
      origin?: string;
      extract?: unknown;
   };
   async function plan(pkg: string) {
      return (await getJson(`${api(pkg)}/build-plan`)).body as {
         sources: Record<string, PlanSource>;
         refusedSources?: Record<
            string,
            { reason?: string; extractFinding?: { code?: string } }
         >;
         graphs: {
            connectionName: string;
            nodes: { sourceID: string; dependsOn?: string[] }[][];
         }[];
      };
   }

   beforeAll(async () => {
      const parsed = new URL(url!);
      const pg = {
         host: parsed.hostname,
         port: Number(parsed.port || 5432),
         userName: decodeURIComponent(parsed.username),
         password: decodeURIComponent(parsed.password),
      };
      admin = new PostgresConnection({ name: "admin", connectionString: url! });
      await admin.runSQL(`CREATE DATABASE ${catalogDb}`);
      await admin.runSQL(`CREATE DATABASE ${originDb}`);
      origin = new PostgresConnection({
         name: "seed",
         connectionString: `postgres://${encodeURIComponent(pg.userName)}:${encodeURIComponent(pg.password)}@${pg.host}:${pg.port}/${originDb}`,
      });
      await origin.runSQL(
         "CREATE TABLE public.orders (id bigint primary key, updated_at timestamp, amount numeric(12,2))",
      );
      await origin.runSQL(
         "INSERT INTO public.orders VALUES (1, '2026-01-01', 1.10), (2, '2026-01-02', 2.20)",
      );
      await origin.runSQL(
         "CREATE TABLE public.rates AS SELECT id, amount AS rate FROM public.orders",
      );
      const data = tempDir("xos-data-");
      cleanups.push(data.cleanup);
      const dataPath = data.dir + "/";
      const instance = await DuckDBInstance.create(":memory:");
      const w = await instance.connect();
      await w.run(
         "INSTALL ducklake; LOAD ducklake; INSTALL postgres; LOAD postgres;",
      );
      await w.run(
         `ATTACH 'ducklake:postgres:host=${pg.host} port=${pg.port} dbname=${catalogDb} user=${pg.userName} password=${pg.password}' AS credible (DATA_PATH '${dataPath}')`,
      );
      await w.run("CREATE SCHEMA credible.extracts");
      w.closeSync();
      instance.closeSync();
      for (const [name, pkg] of Object.entries(PKGS)) {
         const { text, files, materialization } = pkg;
         const dir = tempDir(`xos-${name}-`);
         cleanups.push(dir.cleanup);
         fs.writeFileSync(path.join(dir.dir, `${name}.malloy`), text);
         for (const [file, body] of Object.entries(files ?? {})) {
            fs.writeFileSync(path.join(dir.dir, file), body);
         }
         fs.writeFileSync(
            path.join(dir.dir, "publisher.json"),
            JSON.stringify({ name, version: "0.0.1", materialization }),
         );
         dirs[name] = dir.dir;
      }
      const catalog = {
         postgresConnection: { ...pg, databaseName: catalogDb },
      };
      server = await spawnServer({
         config: {
            frozenConfig: false,
            environments: [
               {
                  name: ENV,
                  packages: Object.entries(dirs).map(([name, location]) => ({
                     name,
                     location,
                  })),
                  connections: [
                     {
                        name: "pg",
                        type: "postgres",
                        postgresConnection: { ...pg, databaseName: originDb },
                     },
                     {
                        name: "credible",
                        type: "ducklake",
                        managed: true,
                        ducklakeConnection: {
                           catalog,
                           storage: { bucketUrl: dataPath },
                        },
                     },
                  ],
                  storageDestinations: [
                     {
                        name: "credible",
                        type: "ducklake",
                        ducklakeConnection: {
                           catalog,
                           storage: { bucketUrl: dataPath },
                           destinationSchema: "extracts",
                        },
                     },
                  ],
               },
            ],
         },
      });
      await server.waitUntilServing(150_000);
   });

   afterAll(async () => {
      await server?.stop();
      await origin?.close();
      for (const db of [catalogDb, originDb]) {
         await admin
            ?.runSQL(`DROP DATABASE IF EXISTS ${db} WITH (FORCE)`)
            .catch(() => undefined);
      }
      await admin?.close();
      for (const cleanup of cleanups) cleanup();
   });

   const SHAPES = [
      "over_mat",
      "over_rollup",
      "over_view",
      "over_pq",
      "over_view_dunder",
      "over_pq_dunder",
      "over_mat_dunder",
      "imp_rollup",
      "imp_pq",
   ];
   const firstRuns: Record<string, Run> = {};

   it("plans each extract after the stored table it reads, depending on it", async () => {
      const status = await getJson(`${server.baseUrl}/api/v0/status`);
      expect(
         (status.body as { loadErrors?: unknown }).loadErrors,
      ).toBeUndefined();
      for (const pkg of SHAPES) {
         const p = await plan(pkg);
         const extract = Object.entries(p.sources).find(([, s]) => s.extract);
         expect(extract).toBeDefined();
         const stored = Object.entries(p.sources)
            .filter(([, s]) => !s.extract)
            .map(([id]) => id);
         expect(stored.length).toBeGreaterThan(0);
         const nodes = p.graphs.find((g) => g.connectionName === "pg")!.nodes;
         const levelOf = (id: string) =>
            nodes.findIndex((level) => level.some((n) => n.sourceID === id));
         const node = nodes.flat().find((n) => n.sourceID === extract![0])!;
         expect(node.dependsOn?.length).toBeGreaterThan(0);
         for (const dep of node.dependsOn ?? []) {
            expect(stored).toContain(dep);
            expect(levelOf(extract![0])).toBeGreaterThan(levelOf(dep));
         }
      }
   });

   it("builds each extract over its stored table, recording it and its age", async () => {
      for (const pkg of SHAPES) {
         const built = await run(pkg);
         firstRuns[pkg] = built;
         expect([pkg, built.status, built.manifest?.failures ?? {}]).toEqual([
            pkg,
            "MANIFEST_FILE_READY",
            {},
         ]);
         const entries = Object.values(built.manifest!.entries!);
         const extract = entries.find((e) => e.extract)!;
         const stored = entries.filter((e) => !e.extract);
         const upstreams = extract.extract!.upstreams!;
         expect(upstreams.length).toBeGreaterThan(0);
         for (const u of upstreams) {
            const table = stored.find(
               (e) => e.sourceEntityId === u.sourceEntityId,
            )!;
            // A build writes its generation: never absent on either side.
            expect(table.generation).toBeGreaterThanOrEqual(1);
            expect(u).toEqual({
               kind: "stored",
               sourceEntityId: table.sourceEntityId,
               physicalTableName: table.physicalTableName,
               generation: table.generation,
               builtAt: table.builtAt,
            });
            // As old as the run that built the table: never newer.
            expect(Date.parse(extract.dataAsOf!)).toBeLessThanOrEqual(
               Date.parse(table.dataAsOf!),
            );
            expect(Date.parse(table.dataAsOf!)).toBeLessThanOrEqual(
               Date.parse(table.builtAt!),
            );
         }
      }
   });

   it("reads the stored table's rows, never the origin's", async () => {
      // Change every stored table, then give the origin a row.
      for (const pkg of SHAPES) {
         for (const e of Object.values(firstRuns[pkg].manifest!.entries!)) {
            if (e.extract) continue;
            await origin.runSQL(
               `UPDATE ${e.physicalTableName} SET id = id + 100`,
            );
         }
      }
      await origin.runSQL(
         "INSERT INTO public.orders VALUES (9, '2026-01-09', 9.00)",
      );
      for (const pkg of SHAPES) {
         const built = await run(pkg);
         expect([pkg, built.status, built.manifest?.failures ?? {}]).toEqual([
            pkg,
            "MANIFEST_FILE_READY",
            {},
         ]);
      }
      for (const pkg of SHAPES) {
         const reader = PKGS[pkg].reader!;
         let ids: number[] = [];
         await pollUntil(async () => {
            const answer = await query(
               pkg,
               `run: ${reader} -> { group_by: id; order_by: id }`,
            );
            ids =
               answer.status === 200
                  ? (answer.rows as { id: number }[]).map((r) => Number(r.id))
                  : [];
            return ids.length > 0 && ids[0] > 100;
         }, 60_000).catch(() => undefined);
         expect([pkg, ids]).toEqual([pkg, [101, 102]]);
      }
   });

   it("answers a live query on an imported rollup base or persisted query from its table", async () => {
      // After the shift above, the stored tables hold ids 101 and 102 while
      // the origin holds 1, 2 and 9: only a stored answer gives [101, 102].
      for (const [pkg, malloy] of [
         [
            "imp_rollup",
            "run: r -> { group_by: id; aggregate: total; order_by: id }",
         ],
         ["imp_pq", "run: pq -> { select: id; order_by: id }"],
      ] as const) {
         const answer = await query(pkg, malloy);
         const ids =
            answer.status === 200
               ? (answer.rows as { id: number }[]).map((r) => Number(r.id))
               : [];
         expect([pkg, ids]).toEqual([pkg, [101, 102]]);
      }
   });

   it("builds each of two files' same-named view tables into its own extract", async () => {
      const p = await plan("coll_files");
      const nodes = p.graphs.flatMap((g) => g.nodes.flat());
      const extracts = Object.entries(p.sources).filter(([, s]) => s.extract);
      expect(extracts.length).toBe(2);
      const deps = extracts.map(
         ([id]) => nodes.find((n) => n.sourceID === id)?.dependsOn ?? [],
      );
      for (const d of deps) expect(d.length).toBe(1);
      expect(deps[0][0]).not.toBe(deps[1][0]);
      const built = await run("coll_files");
      expect([built.status, built.manifest?.failures ?? {}]).toEqual([
         "MANIFEST_FILE_READY",
         {},
      ]);
      const entries = Object.values(built.manifest!.entries!);
      const read = entries
         .filter((e) => e.extract)
         .map((e) => e.extract!.upstreams!.map((u) => u.sourceEntityId));
      expect(read.length).toBe(2);
      expect(read[0]).toHaveLength(1);
      expect(read[1]).toHaveLength(1);
      expect(read[0][0]).not.toBe(read[1][0]);
      for (const [reader, id] of [
         ["e_cf1", 1],
         ["e_cf2", 2],
      ] as const) {
         let ids: number[] = [];
         await pollUntil(async () => {
            const answer = await query(
               "coll_files",
               `run: ${reader} -> { group_by: id; order_by: id }`,
            );
            ids =
               answer.status === 200
                  ? (answer.rows as { id: number }[]).map((r) => Number(r.id))
                  : [];
            return ids.length > 0;
         }, 60_000).catch(() => undefined);
         expect([reader, ids]).toEqual([reader, [id]]);
      }
   });

   it.each([
      ["bounded", ["copy_window", "copy_max"]],
      ["bounded_by_package", ["copy_package"]],
   ])(
      "builds an extract over the table with a bound that the same run built, forced or not (%s)",
      async (pkg, copies) => {
         const asked = {
            "a first run": {},
            "a forced run": { forceRefresh: true },
            "a run that keeps the tables": {},
         };
         for (const [name, body] of Object.entries(asked)) {
            const from = Date.now();
            const built = await run(pkg, body);
            expect([
               name,
               built.status,
               built.manifest?.failures ?? {},
            ]).toEqual([name, "MANIFEST_FILE_READY", {}]);
            const entries = Object.values(built.manifest?.entries ?? {});
            const extracts = entries.filter((e) => e.extract);
            expect([name, extracts.length]).toEqual([name, copies.length]);
            for (const e of extracts) {
               // As old as the table it read, which this run built unless it kept it.
               const [read] = e.extract!.upstreams!;
               const table = entries.find(
                  (t) => t.sourceEntityId === read.sourceEntityId,
               )!;
               expect([name, e.dataAsOf]).toEqual([name, table.dataAsOf]);
               if (name !== "a run that keeps the tables") {
                  expect(Date.parse(e.dataAsOf!)).toBeGreaterThanOrEqual(
                     from - 1000,
                  );
               }
            }
            for (const copy of copies) {
               const answer = await query(
                  pkg,
                  `run: ${copy} -> { aggregate: n is count() }`,
               );
               expect([name, copy, answer.status]).toEqual([name, copy, 200]);
            }
         }
      },
   );

   it("refuses an extract whose stored upstream the plan refused, alone, naming it", async () => {
      const p = await plan("refused");
      const refusal = Object.values(p.refusedSources ?? {}).find(
         (r) => r.extractFinding,
      );
      expect(refusal?.extractFinding?.code).toBe("extract-upstream-refused");
      const answer = await query("refused", "run: e_gone -> { aggregate: n }");
      expect(answer.status).toBe(409);
      expect(
         extractReasonOf((answer as { body: Record<string, unknown> }).body),
      ).toBe("EXTRACT_REFUSED");
      expect(
         String((answer as { body: Record<string, unknown> }).body.message),
      ).toContain(
         "reads g, a stored source the build plan refused (incremental_unsupported)",
      );
      // The rest of the package serves.
      const live = await query("refused", "run: g -> { aggregate: total }");
      expect(live.status).toBe(200);
   });

   it("plans an extract whose stored upstream's schema does not exist, never reads the origin for it, and builds it once the schema does", async () => {
      const p = await plan("no_schema");
      expect(p.refusedSources ?? {}).toEqual({});
      // The extract is a named query's, so its entry's origin is `query`;
      // its `extract` block is what says it is an extract.
      expect(
         Object.values(p.sources)
            .map((s) => [s.origin, s.extract !== undefined])
            .sort(),
      ).toEqual([
         ["materialize", false],
         ["query", true],
      ]);
      const reader = "run: e_later -> { aggregate: n }";
      const awaiting = async () => {
         const answer = await query("no_schema", reader);
         expect(answer.status).toBe(409);
         const { body } = answer as { body: Record<string, unknown> };
         expect(extractReasonOf(body)).toBe("EXTRACT_AWAITING_BUILD");
         expect(body.retry).toBe("same_target");
      };
      await awaiting();
      const live = await query("no_schema", "run: g -> { aggregate: total }");
      expect(live.status).toBe(200);

      // The table's build stops on the schema, and the extract over it stops
      // for want of the table: neither falls back to the origin's rows.
      const failed = await run("no_schema");
      expect(failed.status).toBe("FAILED");
      expect(
         Object.values(failed.manifest?.failures ?? {})
            .map((f) => f.reason)
            .sort(),
      ).toEqual([
         expect.stringContaining('its table in schema "later_schema"'),
         expect.stringContaining(
            "its stored upstream g has no table built or carried in this run",
         ),
      ]);
      await awaiting();

      await origin.runSQL("CREATE SCHEMA later_schema");
      const built = await run("no_schema");
      expect([built.status, built.manifest?.failures ?? {}]).toEqual([
         "MANIFEST_FILE_READY",
         {},
      ]);
      const extract = Object.values(built.manifest!.entries!).find(
         (e) => e.extract,
      );
      expect(extract?.extract?.upstreams).toEqual([
         expect.objectContaining({ kind: "stored" }),
      ]);
      await pollUntil(
         async () => (await query("no_schema", reader)).status === 200,
         60_000,
      );
   });

   it("refuses, alone, an extract that reads a stored source with another argument than its default", async () => {
      const p = await plan("other_argument");
      const refused = Object.values(p.refusedSources ?? {}).filter(
         (r) => r.extractFinding,
      );
      expect(refused.map((r) => r.extractFinding?.code)).toEqual([
         "extract-upstream-refused",
      ]);
      await run("other_argument");
      const answer = await query(
         "other_argument",
         "run: e_arg_other -> { aggregate: n }",
      );
      expect(answer.status).toBe(409);
      expect(
         String((answer as { body: Record<string, unknown> }).body.message),
      ).toContain("with an argument other than its default (which)");
      expect(
         await query(
            "other_argument",
            "run: e_arg_default -> { group_by: id }",
         ),
      ).toEqual({ status: 200, rows: [{ id: 1 }] as never[] });
   });

   it("refuses an extract over a view whose build source collides with another's", async () => {
      const p = await plan("collision");
      const refusal = Object.values(p.refusedSources ?? {}).find(
         (r) => r.extractFinding,
      );
      expect(refusal?.extractFinding?.code).toBe("extract-upstream-refused");
      const answer = await query(
         "collision",
         "run: e_coll -> { aggregate: n }",
      );
      expect(answer.status).toBe(409);
   });

   it("refuses at plan time an extract that calls a stored view through an extension", async () => {
      const p = await plan("via_extend");
      const refusal = Object.values(p.refusedSources ?? {}).find(
         (r) => r.extractFinding,
      );
      expect(refusal?.extractFinding?.code).toBe("extract-upstream-refused");
      const answer = await query("via_extend", "run: e_ve -> { aggregate: n }");
      expect(answer.status).toBe(409);
      expect(
         String((answer as { body: Record<string, unknown> }).body.message),
      ).toContain("call the view on v");
   });

   it("refuses at plan time every read of a stored view or query no stored table answers, never reading the origin", async () => {
      for (const pkg of [
         "u_inline_ext",
         "u_src_ext",
         "u_nest",
         "u_join_inline",
         "u_join_src",
         "u_view_in_view",
         "u_src_query",
         "u_star_nest",
         "u_star_join",
         "u_pq_refine",
      ]) {
         const p = await plan(pkg);
         const refusal = Object.values(p.refusedSources ?? {}).find(
            (r) => r.extractFinding,
         );
         expect([pkg, refusal?.extractFinding?.code]).toEqual([
            pkg,
            "extract-upstream-refused",
         ]);
         const built = await run(pkg);
         const entries = Object.values(built.manifest?.entries ?? {});
         expect([pkg, entries.some((e) => e.extract)]).toEqual([pkg, false]);
         const answer = await query(pkg, `run: e_${pkg} -> { aggregate: n }`);
         expect([pkg, answer.status]).toEqual([pkg, 409]);
      }
   });

   it("leaves alone a call of a same-named view another base declares", async () => {
      const p = await plan("u_inherits");
      expect(
         Object.values(p.refusedSources ?? {}).filter((r) => r.extractFinding),
      ).toEqual([]);
      const built = await run("u_inherits");
      expect(
         Object.values(built.manifest?.entries ?? {}).some((e) => e.extract),
      ).toBe(true);
   });

   it("fails the build of an extract no stored table answers, never reading the origin", async () => {
      const built = await run("finer");
      const failures = Object.values(built.manifest?.failures ?? {});
      expect(
         failures.some((f) =>
            String(f.reason).includes("no stored table answers its query"),
         ),
      ).toBe(true);
      const entries = Object.values(built.manifest?.entries ?? {});
      expect(entries.some((e) => e.extract)).toBe(false);
   });

   it("copies a stored day only in the zone it was cut in", async () => {
      // Order 1 is at midnight on 2026-01-01 UTC, in the Paris day that
      // starts an hour before.
      const matched = await run("zoned_match");
      expect(matched.manifest?.failures ?? {}).toEqual({});
      const held = await query(
         "zoned_match",
         "run: e_zm -> { where: id = 1; group_by: order_day }",
      );
      expect(held.rows).toEqual([
         { order_day: "2025-12-31T23:00:00.000Z" },
      ] as never[]);

      for (const [pkg, day] of [
         ["zoned_passed_utc", "2026-01-01T00:00:00.000Z"],
         ["zoned_passed_paris", "2025-12-31T23:00:00.000Z"],
         ["zoned_beside_nest", "2025-12-31T23:00:00.000Z"],
         ["zoned_two_stages", "2025-12-31T23:00:00.000Z"],
      ]) {
         const passed = await run(pkg);
         expect([pkg, passed.manifest?.failures ?? {}]).toEqual([pkg, {}]);
         const copy = await query(
            pkg,
            "run: e_zp -> { where: id = 1; group_by: order_day }",
         );
         expect([pkg, copy.rows]).toEqual([pkg, [{ order_day: day }] as never]);
      }

      const chosen = await run("unzoned_choice");
      expect(chosen.manifest?.failures ?? {}).toEqual({});
      const days = (source: string) =>
         query(
            "unzoned_choice",
            `run: ${source} -> { group_by: id, order_day; order_by: id }`,
         );
      expect((await days("e_uc")).rows).toEqual((await days("chosen")).rows);

      for (const [i, zone] of ["UTC", "Europe/Paris"].entries()) {
         const pkg = `one_zone_${i}`;
         const ran = await run(pkg);
         expect(ran.manifest?.failures ?? {}).toEqual({});
         const read = (source: string, tz = "") =>
            query(
               pkg,
               `run: ${source} -> { ${tz} group_by: id, order_day; order_by: id }`,
            );
         const live = (await read("chosen", `timezone: '${zone}'`)).rows;
         expect(live?.length).toBeGreaterThan(0);
         expect((await read(`e_oz${i}`)).rows).toEqual(live);
         expect((await read(`e_og${i}`)).rows).toEqual(live);
      }

      const built = await run("zoned_reader");
      const copied = await query(
         "zoned_reader",
         "run: e_zr -> { where: id = 1; group_by: order_day }",
      );
      expect([copied.status, copied.rows]).toEqual([409, undefined]);
      expect(
         Object.values(built.manifest?.failures ?? {}).some((f) =>
            String(f.reason).includes("no stored table answers its query"),
         ),
      ).toBe(true);
   });

   it("fails a host's build of an extract whose stored upstream it names no table for", async () => {
      const p = await plan("over_mat");
      const extract = Object.values(p.sources).find((s) => s.extract)!;
      const address = extract.sourceEntityId;
      const built = await run("over_mat", {
         buildInstructions: {
            sources: [
               {
                  sourceEntityId: address,
                  materializedTableId: "g9",
                  physicalTableName: `${address}__g9`,
                  destination: "credible",
                  generation: 9,
                  extract: {},
               },
            ],
         },
      });
      expect(built.status).toBe("FAILED");
      expect(
         Object.values(built.manifest?.failures ?? {}).map((f) => f.reason),
      ).toEqual([
         expect.stringContaining(
            "has no table built in this run or named in its referenceManifest",
         ),
      ]);
   });

   it("builds a host's extract over a stored table an earlier run built, from the dataAsOf that run stamped", async () => {
      const p = await plan("over_mat");
      const stored = Object.values(p.sources).find(
         (s) => !s.extract && s.origin === "materialize",
      )!;
      const extract = Object.values(p.sources).find((s) => s.extract)!;
      // The earlier run builds the stored table alone, and no extract reads
      // it: its entry still carries the instant its rows are as of.
      const first = await run("over_mat", {
         buildInstructions: {
            sources: [
               {
                  sourceEntityId: stored.sourceEntityId,
                  materializedTableId: "mt-earlier",
                  generation: 1,
                  physicalTableName: "m_built_earlier",
               },
            ],
         },
      });
      expect(first.status).toBe("MANIFEST_FILE_READY");
      const built = Object.values(first.manifest?.entries ?? {}).find(
         (e) => e.sourceEntityId === stored.sourceEntityId,
      )!;
      expect(built.dataAsOf).toBeDefined();
      // A later run builds only the extract, the host echoing that entry.
      const address = extract.sourceEntityId;
      const later = await run("over_mat", {
         buildInstructions: {
            sources: [
               {
                  sourceEntityId: address,
                  materializedTableId: "g11",
                  physicalTableName: `${address}__g11`,
                  destination: "credible",
                  generation: 11,
                  extract: {},
               },
            ],
            referenceManifest: [
               {
                  sourceEntityId: stored.sourceEntityId,
                  physicalTableName: built.physicalTableName,
                  builtAt: built.builtAt,
                  dataAsOf: built.dataAsOf,
               },
            ],
         },
      });
      expect(later.status).toBe("MANIFEST_FILE_READY");
      const entry = Object.values(later.manifest?.entries ?? {}).find(
         (e) => e.extract,
      )!;
      expect(entry.dataAsOf).toBe(built.dataAsOf);
      expect(entry.extract?.upstreams).toEqual([
         expect.objectContaining({
            kind: "stored",
            sourceEntityId: stored.sourceEntityId,
            physicalTableName: built.physicalTableName,
         }),
      ]);
   });

   describe("where a stored table does not hold a field as live gives it", () => {
      const entriesOf = (built: Run) =>
         Object.values(built.manifest?.entries ?? {});
      const rowsOf = async (pkg: string, malloy: string) => {
         const answer = await query(pkg, malloy);
         const why = String(
            (answer as { body?: { message?: string } }).body?.message ?? "",
         );
         expect([malloy, answer.status, why]).toEqual([malloy, 200, ""]);
         return (answer as { rows: Record<string, unknown>[] }).rows
            .map((row) => JSON.stringify(Object.entries(row).sort()))
            .sort();
      };

      it("builds the whole extract from the origin, with each condition of its query", async () => {
         const first = await run("joined_amounts");
         expect([first.status, first.manifest?.failures ?? {}]).toEqual([
            "MANIFEST_FILE_READY",
            {},
         ]);
         // Only the stored tables change, and only the origin gains a row.
         const tables = entriesOf(first).filter((e) => !e.extract);
         expect(tables).toHaveLength(3);
         for (const e of tables) {
            await origin.runSQL(
               `UPDATE ${e.physicalTableName} SET id = id + 100`,
            );
         }
         await origin.runSQL(
            "INSERT INTO public.orders VALUES (10, '2026-01-10', 10.10)",
         );
         const from = Date.now();
         const built = await run("joined_amounts");
         expect([built.status, built.manifest?.failures ?? {}]).toEqual([
            "MANIFEST_FILE_READY",
            {},
         ]);
         for (const [name, text] of Object.entries(JOINED_AMOUNTS)) {
            const live = await rowsOf("joined_amounts", `run: ${text}`);
            expect(live.length).toBeGreaterThan(0);
            expect([
               name,
               await rowsOf("joined_amounts", `run: ${name} -> { select: * }`),
            ]).toEqual([name, live]);
         }
         expect(
            await rowsOf("joined_amounts", "run: e_ja_where -> { select: * }"),
         ).not.toContain('[["id",1]]');

         // None names a stored table, and each is as of its own build.
         const extracts = entriesOf(built).filter((e) => e.extract);
         expect(extracts).toHaveLength(12);
         const chained = extracts.filter((e) => e.extract?.upstreams);
         expect(chained).toHaveLength(1);
         for (const e of extracts) {
            expect(Date.parse(e.dataAsOf!)).toBeGreaterThanOrEqual(from);
         }
         // The chained one is as old as the one it reads.
         const [read] = chained[0].extract!.upstreams!;
         expect(read).toMatchObject({ kind: "extract", generation: 2 });
         expect(extracts.filter((e) => e !== chained[0])).toContainEqual(
            expect.objectContaining({ dataAsOf: chained[0].dataAsOf }),
         );
         expect(
            await rowsOf("joined_amounts", "run: e_ja_chain -> { select: * }"),
         ).toEqual(
            await rowsOf("joined_amounts", "run: e_ja_all -> { select: * }"),
         );
      });

      it("builds it where the stored source never answers live", async () => {
         const built = await run("joined_refuse");
         expect([built.status, built.manifest?.failures ?? {}]).toEqual([
            "MANIFEST_FILE_READY",
            {},
         ]);
         // The log has the code that the stored table was skipped by.
         expect(server.output()).toMatch(
            /Extract is built from its origin[^\n]*"skipped":\["[^\n]*served: served_copy_/,
         );
         expect(
            (await rowsOf("joined_refuse", "run: e_jr -> { select: * }"))[0],
         ).toBe('[["amount",1.1],["id",1]]');
      });

      it("builds it where the plan refused the stored source and that never answers live", async () => {
         const built = await run("joined_strict");
         expect([built.status, built.manifest?.failures ?? {}]).toEqual([
            "MANIFEST_FILE_READY",
            {},
         ]);
         const extracts = entriesOf(built).filter((e) => e.extract);
         expect(extracts).toHaveLength(3);
         for (const e of extracts) {
            expect(e.extract?.upstreams).toBeUndefined();
         }
         // The same queries over the sources that do answer live.
         for (const [name, text] of Object.entries(REFUSED_STRICT)) {
            const live = await rowsOf("joined_amounts", `run: ${text}`);
            expect(live.length).toBeGreaterThan(0);
            expect([
               name,
               await rowsOf("joined_strict", `run: ${name} -> { select: * }`),
            ]).toEqual([name, live]);
            const { status, body } = (await query(
               "joined_strict",
               `run: ${text}`,
            )) as { status: number; body?: { reason?: string } };
            expect([name, status, body?.reason]).toEqual([
               name,
               409,
               "SOURCE_REFUSED",
            ]);
         }
      });

      it("builds it in a host's run, beside the stored table that the host names", async () => {
         const p = await plan("joined_refuse");
         const sources = Object.values(p.sources);
         const extract = sources.find((s) => s.extract)!;
         const stored = entriesOf(await run("joined_refuse")).filter(
            (e) => !e.extract,
         );
         const from = Date.now();
         const address = extract.sourceEntityId;
         const built = await run("joined_refuse", {
            buildInstructions: {
               sources: [
                  {
                     sourceEntityId: address,
                     materializedTableId: "g21",
                     physicalTableName: `${address}__g21`,
                     destination: "credible",
                     generation: 21,
                     extract: {},
                  },
               ],
               referenceManifest: stored.map((e) => ({
                  sourceEntityId: e.sourceEntityId,
                  physicalTableName: e.physicalTableName,
                  builtAt: e.builtAt,
                  dataAsOf: e.dataAsOf,
               })),
            },
         });
         expect([built.status, built.manifest?.failures ?? {}]).toEqual([
            "MANIFEST_FILE_READY",
            {},
         ]);
         const entry = entriesOf(built).find((e) => e.extract)!;
         expect(entry.extract?.upstreams).toBeUndefined();
         expect(Date.parse(entry.dataAsOf!)).toBeGreaterThanOrEqual(from);
      });

      it("fails where another stored table that it reads is past its bound", async () => {
         const { sources } = await plan("joined_beside");
         const address = Object.values(sources).find(
            (e) => e.extract,
         )!.sourceEntityId;
         const stored = entriesOf(await run("joined_beside")).filter(
            (e) => !e.extract,
         );
         const late = stored.find((e) =>
            e.physicalTableName?.includes("__late__"),
         )!;
         const build = (generation: number, lateAsOf = late.dataAsOf) =>
            run("joined_beside", {
               buildInstructions: {
                  sources: [
                     {
                        sourceEntityId: address,
                        materializedTableId: `g${generation}`,
                        physicalTableName: `${address}__g${generation}`,
                        destination: "credible",
                        generation,
                        extract: {},
                     },
                  ],
                  referenceManifest: stored.map((e) => ({
                     sourceEntityId: e.sourceEntityId,
                     physicalTableName: e.physicalTableName,
                     builtAt: e.builtAt,
                     dataAsOf: e === late ? lateAsOf : e.dataAsOf,
                  })),
               },
            });
         const built = await build(21);
         expect([built.status, built.manifest?.failures ?? {}]).toEqual([
            "MANIFEST_FILE_READY",
            {},
         ]);
         const dayAgo = new Date(Date.now() - 24 * 3_600_000).toISOString();
         const failed = await build(22, dayAgo);
         expect(
            Object.values(failed.manifest?.failures ?? {}).map((f) => f.reason),
         ).toEqual([
            expect.stringContaining("never from the origin's raw rows"),
         ]);
      });

      it("says in the run that the origin has no such table, and keeps the copy it has", async () => {
         const reader = "run: e_jg -> { select: * }";
         await run("joined_gone");
         const held = await rowsOf("joined_gone", reader);
         expect(held.length).toBeGreaterThan(0);
         await origin.runSQL("ALTER TABLE public.rates RENAME TO rates_gone");
         const failed = await run("joined_gone");
         expect(
            Object.values(failed.manifest?.failures ?? {}).map((f) => f.reason),
         ).toEqual([expect.stringContaining("its input does not exist")]);
         // The copy of the run before goes on serving.
         expect(await rowsOf("joined_gone", reader)).toEqual(held);
      });
   });
});
