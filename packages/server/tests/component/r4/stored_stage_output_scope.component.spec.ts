// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A stored query-shaped source's stage output that is not a string (a
 * boolean `is_deleted`, `late is region > 'M'`) is a column of its stored
 * table: its build evaluated the stage in the warehouse, as live does, and no
 * collation compares a boolean. So a row scope, a caller's own filter or a
 * gate that reads one beside a string comparison is served, equal to live.
 * Before, any such read made the served copy decline ("an unreadable gate
 * path") and the query answered live: `deals is deals_including_deleted
 * extend { where: not is_deleted }`, then `pipeline_now is deals extend {
 * where: is_open }` with `is_open` a null test through a string-keyed join.
 *
 * What a stored table cannot answer as its source does still answers live,
 * equal to live: a stage output of a query-shaped source that is not stored
 * (one written differently, one written byte-identically, and one stored but
 * declared in a file the model does not import), a computed `region > 'M'`,
 * an equality on a column under a case-insensitive collation, a null test
 * through a join whose `on:` compares that column, and `coalesce(x, '')`.
 *
 * The data tells them apart: under `en_US` `'b' > 'M'` is false, byte for
 * byte it is true, and a case-insensitive `'d1' = 'D1'` is true.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import {
   type Answer,
   openPostgresLake,
   POSTGRES_URL,
   type PostgresLake,
} from "./postgres_lake";

const SEED = [
   `CREATE COLLATION ci (provider = icu, locale = 'und-u-ks-level2', deterministic = false)`,
   `CREATE TABLE deals (deal_id text, nid int, deleted boolean, region text, rci text COLLATE ci)`,
   `INSERT INTO deals VALUES
      ('d1', 1, false, 'Z', 'A'), ('d2', 2, false, 'z', 'a'),
      ('d3', 3, true, 'Y', 'B'), ('d4', 4, false, 'b', 'a'),
      ('d5', 5, false, 'N', 'x'), ('d6', 6, false, 'Q', 'q')`,
   `CREATE TABLE closes (deal_id text, nid int, close_type text)`,
   `INSERT INTO closes VALUES
      ('d1', 1, 'won'), ('d2', 2, NULL), ('d3', 3, 'lost'),
      ('d4', 4, 'won'), ('d5', 5, 'won')`,
   `CREATE TABLE closes_ci (deal_id text COLLATE ci, close_type text)`,
   `INSERT INTO closes_ci VALUES ('D1', 'won'), ('D2', 'lost')`,
];

const STAGE = `group_by: deal_id, nid, region, rci, is_deleted is deleted, late is region > 'M'`;

const BASE = `##! experimental { givens persistence access_modifiers }

#@ persist name="t_first_close" storage="lake"
source: deal_first_close is warehouse.table('public.closes') -> {
  group_by: deal_id, nid, close_type
}

#@ persist name="t_close_ci" storage="lake"
source: close_ci is warehouse.table('public.closes_ci') -> { select: * }

#@ persist name="t_deals" storage="lake"
source: deals_including_deleted is warehouse.table('public.deals') -> { ${STAGE} }

source: twin is warehouse.table('public.deals') -> { ${STAGE} }

source: unstored is warehouse.table('public.deals') -> {
  group_by: late is region > 'M', is_deleted is deleted, deal_id, nid, region, rci
}

// Over the stored deals: one stored, its twin and a variant not. What the
// twin and the variant compute is computed when they are read.
#@ persist name="t_relate" storage="lake"
source: relate is deals_including_deleted -> {
  group_by: deal_id, is_deleted, late_again is region > 'M'
}
source: relate_twin is deals_including_deleted -> {
  group_by: deal_id, is_deleted, late_again is region > 'M'
}
source: relate_variant is deals_including_deleted -> {
  group_by: late_again is region > 'M', deal_id, is_deleted
}
`;

const MODEL = `##! experimental { givens persistence access_modifiers }
import "base.malloy"

given: LATE :: boolean

source: deals is deals_including_deleted extend {
  join_one: deal_first_close on deal_id = deal_first_close.deal_id
  join_one: fci is close_ci on deal_id = fci.deal_id
  measure: deal_count is count()
  dimension: is_open is deal_first_close.close_type is null
  where: not is_deleted
}

source: pipeline_now is deals extend { where: is_open }
source: pipeline_direct is deals extend { where: deal_first_close.close_type is null }
source: won_late is deals extend { where: late and deal_first_close.close_type = 'won' }
source: open_or_won is deals extend {
  where: deal_first_close.close_type is null or deal_first_close.close_type = 'won'
}

#(access_filter) late = $LATE
source: gated_won is deals extend { where: deal_first_close.close_type = 'won' }

source: closes_to_deals is deal_first_close extend {
  join_one: r is deals_including_deleted on deal_id = r.deal_id
  measure: n is count()
  where: r.late and close_type = 'won'
}

source: computed_late is deals extend {
  dimension: late2 is region > 'M'
  where: late2 and deal_first_close.close_type = 'won'
}
source: ci_column is deals extend { where: rci = 'a' and late }
source: ci_join_null is deals extend { where: fci.close_type is null and late }
source: coalesced is deals extend {
  where: coalesce(deal_first_close.close_type, '') = 'won' and late
}
source: twin_won is twin extend {
  join_one: deal_first_close on deal_id = deal_first_close.deal_id
  measure: deal_count is count()
  where: late and deal_first_close.close_type = 'won'
}
source: relate_twin_won is relate_twin extend {
  join_one: deal_first_close on deal_id = deal_first_close.deal_id
  measure: deal_count is count()
  where: late_again and deal_first_close.close_type = 'won'
}
source: relate_variant_won is relate_variant extend {
  join_one: deal_first_close on deal_id = deal_first_close.deal_id
  measure: deal_count is count()
  where: late_again and deal_first_close.close_type = 'won'
}
source: unstored_won is unstored extend {
  join_one: deal_first_close on deal_id = deal_first_close.deal_id
  measure: deal_count is count()
  where: late and deal_first_close.close_type = 'won'
}
`;

// Malloy imports are not transitive: top.malloy reaches far_deals, declared
// in far_base.malloy, only through mid.malloy.
const FAR_BASE = `##! experimental.persistence
#@ persist name="t_far_deals" storage="lake"
source: far_deals is warehouse.table('public.deals') -> { ${STAGE} }
`;
const MID = `##! experimental.persistence
import "far_base.malloy"
#@ persist name="t_far_close" storage="lake"
source: far_close is warehouse.table('public.closes') -> { select: * }
source: far_won is far_deals extend {
  join_one: fc is far_close on deal_id = fc.deal_id
  measure: deal_count is count()
  where: late and fc.close_type = 'won'
}
`;
const TOP = `import "mid.malloy"
source: far_top is far_won extend { dimension: one is 1 }
`;

interface Case {
   name: string;
   model?: string;
   query: string;
   givens?: Record<string, unknown>;
   rows: Record<string, string>[];
   served: boolean;
}

const count = (n: number) => [{ deal_count: String(n) }];

const CASES: Case[] = [
   {
      name: "a null test through a string-keyed join, in a dimension, under a boolean stage output's scope",
      query: "run: pipeline_now -> { aggregate: deal_count }",
      rows: count(2),
      served: true,
   },
   {
      name: "the same null test written in the where:",
      query: "run: pipeline_direct -> { aggregate: deal_count }",
      rows: count(2),
      served: true,
   },
   {
      name: "a stored boolean stage output beside a string equality",
      query: "run: won_late -> { aggregate: deal_count }",
      rows: count(2),
      served: true,
   },
   {
      name: "a null test or a string equality through the join",
      query: "run: open_or_won -> { aggregate: deal_count }",
      rows: count(5),
      served: true,
   },
   {
      name: "a caller's own filter on the stage output beside a string equality",
      query: "run: deals -> { where: late and deal_first_close.close_type = 'won'; aggregate: deal_count }",
      rows: count(2),
      served: true,
   },
   {
      name: "a gate on the stage output beside a string-equality scope",
      query: "run: gated_won -> { aggregate: deal_count }",
      givens: { LATE: false },
      rows: count(1),
      served: true,
   },
   {
      name: "a join to a stored query-shaped source's stage output",
      query: "run: closes_to_deals -> { aggregate: n }",
      rows: [{ n: "2" }],
      served: true,
   },
   {
      name: "a computed region > 'M'",
      query: "run: computed_late -> { aggregate: deal_count }",
      rows: count(2),
      served: false,
   },
   {
      name: "an equality on a case-insensitive column",
      query: "run: ci_column -> { aggregate: deal_count }",
      rows: count(2),
      served: false,
   },
   {
      name: "a null test through a join on a case-insensitive key",
      query: "run: ci_join_null -> { aggregate: deal_count }",
      rows: count(2),
      served: false,
   },
   {
      name: "coalesce(x, '') compared to a literal",
      query: "run: coalesced -> { aggregate: deal_count }",
      rows: count(2),
      served: false,
   },
   {
      name: "an unstored query-shaped source with the same stage",
      query: "run: unstored_won -> { aggregate: deal_count }",
      rows: count(2),
      served: false,
   },
   {
      name: "an unstored twin whose query is byte-identical to the stored one",
      query: "run: twin_won -> { aggregate: deal_count }",
      rows: count(2),
      served: false,
   },
   {
      name: "an unstored query-shaped source over a stored one, with a stage of its own",
      query: "run: relate_variant_won -> { aggregate: deal_count }",
      rows: count(2),
      served: false,
   },
   {
      name: "an unstored twin, over a stored source, of a stored query-shaped source",
      query: "run: relate_twin_won -> { aggregate: deal_count }",
      rows: count(2),
      served: false,
   },
   {
      name: "a stored base declared in a file the model does not import",
      model: "top.malloy",
      query: "run: far_top -> { aggregate: deal_count }",
      rows: count(2),
      served: false,
   },
];

describe.skipIf(!POSTGRES_URL)(
   "a stored query-shaped source's non-string stage output in a scope that compares a string (Postgres into DuckLake)",
   () => {
      let lake: PostgresLake;
      const live: Record<string, Answer> = {};
      const served: Record<string, Answer> = {};
      const ask = (c: Case) =>
         lake.ask(c.model ?? "m.malloy", c.query, c.givens);

      beforeAll(async () => {
         lake = await openPostgresLake(
            "sso",
            {
               "base.malloy": BASE,
               "m.malloy": MODEL,
               "far_base.malloy": FAR_BASE,
               "mid.malloy": MID,
               "top.malloy": TOP,
            },
            SEED,
         );
         for (const c of CASES) live[c.name] = await ask(c);
         await lake.build();
         for (const c of CASES) served[c.name] = await ask(c);
      }, 300_000);

      afterAll(async () => {
         await lake?.close();
      });

      for (const c of CASES) {
         it(`${c.name}: answers as the data says, live`, () => {
            expect(live[c.name].kind).toBe("live");
            expect(live[c.name].rows).toEqual(c.rows);
         });

         it(`${c.name}: answers equal to live, ${c.served ? "from its stored table" : "live"}`, () => {
            expect(served[c.name].rows).toEqual(live[c.name].rows);
            expect(served[c.name].kind, served[c.name].detail).toBe(
               c.served ? "materialized" : "live",
            );
         });
      }
   },
);
