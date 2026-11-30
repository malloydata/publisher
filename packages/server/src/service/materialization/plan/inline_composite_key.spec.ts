// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { planPackages } from "../../../test_helpers/materialization_fixture";
import { contentsOf } from "../../../test_helpers/materialize_spec_models";
import { planModelMaterialize } from "./materialize_plan";

/**
 * `inline=` on a join_one keyed by several columns (`on: dt = j.dt and
 * campaign = j.campaign`): what it accepts, what it refuses and why, and
 * that a whole-`on:` single equality keeps the single key's rule
 * (`inline_key_guard.spec.ts`).
 */

const packages = planPackages({}, { keepIncrementalUnbuildable: true });

const MODEL = `##! experimental.parameters
source: spend is duckdb.sql("""
  select * from (values
    (date '2026-01-01', 'c1', 1.5::double, 7::bigint, 7::integer, 1.0::double, 'x')
  ) as t(dt, campaign, cost, n, i, d, label)
""")
source: spend_p(p::number is 5) is duckdb.sql("""
  select * from (values (date '2026-01-01', 'c1', 5)) as t(dt, campaign, cost)
""") extend { where: cost = p }
source: sessions is duckdb.sql("""
  select * from (values
    (1, date '2026-01-01', 'c1', timestamp '2026-01-01 10:00', 7::bigint, 7::integer, 7.0::double)
  ) as t(id, dt, campaign, ts, n, i, f)
""")
`;

/** `orders` inlining `j`, joined `on:` the condition given. */
const inlining = (on: string, joined = "spend") => `${MODEL}
#(materialize) storage="lake" inline=["j"]
source: orders is sessions extend {
  primary_key: id
  join_one: j is ${joined} on ${on}
}
`;

async function planOf(model: string) {
   const pkg = await packages.create(model);
   return planModelMaterialize(await contentsOf(pkg));
}

/** The source's one check's key columns, or its refusal. */
async function outcomeOf(on: string, joined?: string) {
   const { plans, refused } = await planOf(inlining(on, joined));
   if (refused.length > 0) {
      expect(plans).toEqual([]);
      expect(
         (refused[0].outcome as { refused?: { reason?: string } }).refused
            ?.reason,
      ).toBe("inline_unsupported");
      return { refused: refused[0].reason };
   }
   const [check] = plans[0].uniquenessChecks ?? [];
   return { keyColumns: check?.keyColumns, queryName: check?.queryName };
}

describe("inline= on a join_one keyed by several columns", () => {
   it("plans one check over every column, in condition order", async () => {
      expect(await outcomeOf("dt = j.dt and campaign = j.campaign")).toEqual({
         keyColumns: ["dt", "campaign"],
         queryName: "orders__mat__unique__j",
      });
   }, 120000);

   it("reads reversed sides, parentheses, `?`, three columns and a repeat", async () => {
      for (const [on, want] of [
         ["j.campaign = campaign and j.dt = dt", ["campaign", "dt"]],
         ["(dt = j.dt) and ((campaign = j.campaign))", ["dt", "campaign"]],
         ["(campaign ? j.campaign) and dt = j.dt", ["campaign", "dt"]],
         [
            "dt = j.dt and campaign = j.campaign and n = j.n",
            ["dt", "campaign", "n"],
         ],
         [
            "dt = j.dt and campaign = j.campaign and j.dt = dt",
            ["dt", "campaign"],
         ],
      ] as const) {
         expect([on, await outcomeOf(on)]).toEqual([
            on,
            { keyColumns: [...want], queryName: "orders__mat__unique__j" },
         ]);
      }
   }, 60000);

   it("accepts a cast to the key's type, and integer against bigint", async () => {
      expect(
         (await outcomeOf("j.dt = ts::date and campaign = j.campaign"))
            .keyColumns,
      ).toEqual(["dt", "campaign"]);
      expect(
         (await outcomeOf("i = j.n and campaign = j.campaign")).keyColumns,
      ).toEqual(["n", "campaign"]);
   }, 30000);

   const subject = "inline= names `j`, whose condition";
   for (const [what, on, text] of [
      [
         "an or",
         "dt = j.dt or campaign = j.campaign",
         `${subject} has an \`or\`, so a source row can match more than one row of it; the join answers live. Inline only a join keyed by equalities joined by \`and\``,
      ],
      [
         "a !=",
         "dt = j.dt and campaign != j.campaign",
         `${subject} has a \`not\` or \`!=\` (reading \`campaign\`, \`j.campaign\`), which is not a key: a source row can match every row of it the term lets through; the join answers live. Key it by equalities joined by \`and\`, and move a filter on the joined source into a \`where:\` of its own`,
      ],
      [
         "a not",
         "dt = j.dt and not (campaign != j.campaign)",
         /has a `not` or `!=` \(reading `campaign`, `j.campaign`\)/,
      ],
      [
         "a computed side on the joined source",
         "dt = j.dt and upper(j.campaign) = campaign",
         `${subject} compares an expression of \`j\` rather than one of its fields (reading \`j.campaign\`, \`campaign\`), which its uniqueness check cannot group; the join answers live. Compare a field of the joined source, or declare the expression as a dimension of it`,
      ],
      [
         "a filter on the joined source",
         "dt = j.dt and j.label = 'x'",
         `${subject} has a term that is not an equality between a field of \`j\` and a field of this source (reading \`j.label\`), so its uniqueness cannot be checked; the join answers live. Move a filter on the joined source into a \`where:\` of its own, or reference the join instead of inlining it`,
      ],
      [
         "a filter on this source",
         "dt = j.dt and campaign = 'c1'",
         /has a term that is not an equality .* \(reading `campaign`\)/,
      ],
      [
         "two fields of the joined source",
         "dt = j.dt and j.campaign = j.label",
         /has a term that is not an equality/,
      ],
      [
         "a comparison",
         "dt = j.dt and j.n > n",
         /has a term that is not an equality/,
      ],
      [
         "a non-field joining side",
         "dt = j.dt and j.campaign = concat(campaign, '')",
         "inline= names `j`, whose condition compares `j.campaign` to an expression; a key of several columns compares each column to a field of this source, or a cast to its type, so the two provably compare in one type; the join answers live. Declare the expression as a dimension of this source and compare to that",
      ],
      [
         "mismatched types (bigint against double)",
         "dt = j.dt and f = j.n",
         /compares `j.n` \(number, bigint.*\) to `f` \(number, float.*\), so the warehouse converts/,
      ],
   ] as const) {
      it(`refuses ${what}`, async () => {
         const { refused } = await outcomeOf(on);
         if (typeof text === "string") expect(refused).toBe(text);
         else expect(refused).toMatch(text);
      }, 30000);
   }

   it("refuses a joined source invoked with arguments", async () => {
      expect(
         (
            await outcomeOf(
               "dt = j.dt and campaign = j.campaign",
               "spend_p(p is 6)",
            )
         ).refused,
      ).toMatch(/joins `spend_p` with arguments \(`p`\)/);
   }, 30000);
});

describe("the scope rule: a whole-on: single equality keeps the single key's rule", () => {
   it("plans `j.dt = ts::date` as one column", async () => {
      expect(await outcomeOf("j.dt = ts::date")).toEqual({
         keyColumns: ["dt"],
         queryName: "orders__mat__unique__j",
      });
   }, 30000);

   it("refuses a composite whose joining side is an expression", async () => {
      expect(
         (
            await outcomeOf(
               "j.dt = ts::date and j.campaign = concat(campaign, '')",
            )
         ).refused,
      ).toMatch(
         /compares `j.campaign` to an expression; a key of several columns/,
      );
   }, 30000);

   it("refuses a parenthesised single equality, as before", async () => {
      expect((await outcomeOf("(j.dt = ts::date)")).refused).toBe(
         "inline= names `j`, whose condition is not one equality on a column of the joined source, so its uniqueness cannot be checked",
      );
   }, 30000);
});

/**
 * D5: a timestamptz key column on Snowflake is refused, single or one of
 * several, until the nightly (#1872, W2) proves GROUP BY groups it as `=`
 * compares it. The model compiles on DuckDB (whose TIMESTAMPTZ is Malloy's
 * `timestamptz`); the source's dialect is then read as Snowflake's.
 */
describe("D5: a timestamptz key on Snowflake", () => {
   const TZ = `source: tzspend is duckdb.sql("""
  select * from (values (timestamptz '2026-01-01 10:00+00', 'c1', 1.5)) as t(ts_at, campaign, cost)
""")
source: tzsessions is duckdb.sql("""
  select * from (values (1, timestamptz '2026-01-01 10:00+00', 'c1')) as t(id, ts_at, campaign)
""")
#(materialize) storage="lake" inline=["j"]
source: orders is tzsessions extend {
  primary_key: id
  join_one: j is tzspend on `;

   async function asDialect(on: string, dialect: string | undefined) {
      const pkg = await packages.create(`${TZ}${on}\n}\n`);
      const contents = await contentsOf(pkg);
      if (dialect) {
         (contents["orders"] as { dialect?: string }).dialect = dialect;
      }
      return planModelMaterialize(contents);
   }

   const text =
      "inline= names `j`, whose key `j.ts_at` is a timestamp with time zone on " +
      "Snowflake, which its uniqueness check may not group as the join " +
      "compares it; the join answers live. Key it on a UTC timestamp to inline it";

   it("refuses a single key and a key of several columns", async () => {
      for (const on of [
         "j.ts_at = ts_at",
         "ts_at = j.ts_at and campaign = j.campaign",
      ]) {
         const { plans, refused } = await asDialect(on, "snowflake");
         expect(plans).toEqual([]);
         expect(refused.map((r) => r.reason)).toEqual([text]);
      }
   }, 60000);

   it("builds the same keys on another dialect", async () => {
      for (const on of [
         "j.ts_at = ts_at",
         "ts_at = j.ts_at and campaign = j.campaign",
      ]) {
         const { plans, refused } = await asDialect(on, undefined);
         expect(refused).toEqual([]);
         expect(plans).toHaveLength(1);
      }
   }, 60000);
});
