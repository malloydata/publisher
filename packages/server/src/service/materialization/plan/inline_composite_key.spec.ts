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

// Tables rather than SQL sources, so a string key's two columns are
// columns of tables, whose collations a build reads.
const TABLES = [
   "CREATE OR REPLACE TABLE spend_t AS SELECT DATE '2026-01-01' AS dt, 'c1' AS campaign, 1.5::DOUBLE AS cost, 7::BIGINT AS n, 'x' AS label",
   "CREATE OR REPLACE TABLE sessions_t AS SELECT 1 AS id, DATE '2026-01-01' AS dt, 'c1' AS campaign, 7::BIGINT AS n, 7.5::DOUBLE AS f",
];

const MODEL = `##! experimental.parameters
source: spend is duckdb.table('spend_t')
source: spend_p(p::number is 5) is duckdb.sql("""
  select * from (values (date '2026-01-01', 'c1', 5)) as t(dt, campaign, cost)
""") extend { where: cost = p }
source: spend_sql is duckdb.sql("""select * from spend_t""")
source: spend_collated is duckdb.sql("""select dt, campaign COLLATE NOCASE AS campaign, n from spend_t""")
source: sessions is duckdb.table('sessions_t') extend {
  dimension: campaign_dim is concat(campaign, '')
  dimension: ts is dt::timestamp
  dimension: i is n::"INTEGER"
}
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
   const duckdb = await pkg.getMalloyConnection("duckdb");
   for (const sql of TABLES) await duckdb.runSQL(sql);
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

   it("plans a parenthesised or repeated single key as its one column (D2)", async () => {
      for (const [on, column] of [
         ["(j.dt = ts::date)", "dt"],
         ["((j.n = n))", "n"],
         ["j.n = n and j.n = i", "n"],
      ] as const) {
         const { keyColumns } = await outcomeOf(on);
         expect([on, keyColumns]).toEqual([on, [column]]);
      }
   }, 30000);

   it("checks a parenthesised single key with the single key's text and rule", async () => {
      const single = await planOf(inlining("j.n = n"));
      const paren = await planOf(inlining("(j.n = n)"));
      expect(paren.plans[0].uniquenessChecks?.[0].keyColumns).toEqual(
         single.plans[0].uniquenessChecks?.[0].keyColumns,
      );
      // Each term keeps the single key's type rule: an expression is refused.
      expect((await outcomeOf("(j.n = coalesce(n, 0))")).refused).toMatch(
         /compares `j.n` \(number, bigint\) to an expression whose type the model does not record/,
      );
      expect((await outcomeOf("j.n = n and j.n = f")).refused).toMatch(
         /compares `j.n` \(number, bigint\) to `f`/,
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
  select * from (values (timestamptz '2026-01-01 10:00+00', 'c1', 1.5, 1)) as t(ts_at, campaign, cost, n)
""")
source: tzsessions is duckdb.sql("""
  select * from (values (1, timestamptz '2026-01-01 10:00+00', 'c1', 1)) as t(id, ts_at, campaign, n)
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
      for (const on of ["j.ts_at = ts_at", "ts_at = j.ts_at and n = j.n"]) {
         const { plans, refused } = await asDialect(on, "snowflake");
         expect(plans).toEqual([]);
         expect(refused.map((r) => r.reason)).toEqual([text]);
      }
   }, 60000);

   it("refuses a single key whose joining side holds an `or`", async () => {
      const { plans, refused } = await asDialect(
         "j.ts_at = (pick ts_at when n = 1 or n = 2 else ts_at)::timestamptz",
         "snowflake",
      );
      expect(plans).toEqual([]);
      expect(refused.map((r) => r.reason)).toEqual([text]);
   }, 60000);

   it("builds the same keys on another dialect", async () => {
      for (const on of ["j.ts_at = ts_at", "ts_at = j.ts_at and n = j.n"]) {
         const { plans, refused } = await asDialect(on, undefined);
         expect(refused).toEqual([]);
         expect(plans).toHaveLength(1);
      }
   }, 60000);
});
/**
 * D6: a string key column, single or one of several, is inlined only when a
 * build can prove both sides compare under one collation: on DuckDB, by the
 * instance holding no collation (and neither source writing a `COLLATE`);
 * where collations are read per column, both sides plain columns of tables
 * whose collations it reads; never on a dialect whose collations Publisher
 * does not read. The model compiles on DuckDB; the source's dialect is then
 * read as another's where a case needs it.
 */
describe("D6: a string key column", () => {
   const refused = (why: string) =>
      "inline= names `j`, whose key `j.campaign` is a string the two sides " +
      "may compare under different collations, so two of its rows can match " +
      `one source row, and ${why}; the join answers live. Key it on a ` +
      "column that is not a string to inline it";

   async function planAs(on: string, dialect?: string, joined?: string) {
      const pkg = await packages.create(inlining(on, joined));
      const duckdb = await pkg.getMalloyConnection("duckdb");
      for (const sql of TABLES) await duckdb.runSQL(sql);
      const contents = await contentsOf(pkg);
      if (dialect) {
         (contents["orders"] as { dialect?: string }).dialect = dialect;
      }
      return planModelMaterialize(contents);
   }

   it("on DuckDB, plans an instance read for each string column, over tables or SQL", async () => {
      for (const [on, joined] of [
         ["j.campaign = campaign", undefined],
         ["dt = j.dt and campaign = j.campaign", undefined],
         ["dt = j.dt and campaign = j.campaign", "spend_sql"],
      ] as const) {
         const { plans, refused } = await planAs(on, undefined, joined);
         expect(refused).toEqual([]);
         expect(plans[0].uniquenessChecks?.[0].collationKeys).toEqual([
            { column: "campaign", scope: "instance" },
         ]);
      }
      // No string column: nothing to read.
      const { plans } = await planAs("dt = j.dt and n = j.n");
      expect(plans[0].uniquenessChecks?.[0].collationKeys).toBeUndefined();
   }, 30000);

   it("on DuckDB, refuses a string key whose source writes a COLLATE", async () => {
      const { refused: r } = await planAs(
         "dt = j.dt and campaign = j.campaign",
         undefined,
         "spend_collated",
      );
      expect(r.map((x) => x.reason)).toEqual([
         refused("a `COLLATE` is written in the sources it reads"),
      ]);
   }, 30000);

   it("where collations are read per column, plans the two table columns", async () => {
      const { plans, refused: r } = await planAs(
         "dt = j.dt and campaign = j.campaign",
         "postgres",
      );
      expect(r).toEqual([]);
      expect(plans[0].uniquenessChecks?.[0].collationKeys).toEqual([
         {
            column: "campaign",
            scope: "column",
            joinedTable: "spend_t",
            joinedColumn: "campaign",
            joiningTable: "sessions_t",
            joiningColumn: "campaign",
         },
      ]);
   }, 30000);

   it("where collations are read per column, refuses a side that is no table column", async () => {
      expect(
         (
            await planAs(
               "dt = j.dt and campaign = j.campaign",
               "postgres",
               "spend_sql",
            )
         ).refused.map((x) => x.reason),
      ).toEqual([
         refused(
            "`j.campaign` is not a column of a table, whose collation Publisher reads",
         ),
      ]);
      expect(
         (
            await planAs("dt = j.dt and campaign_dim = j.campaign", "postgres")
         ).refused.map((x) => x.reason),
      ).toEqual([
         refused(
            "`campaign_dim` is not a column of a table, whose collation Publisher reads",
         ),
      ]);
   }, 30000);

   it("refuses a string key on a dialect whose collations Publisher does not read", async () => {
      expect(
         (await planAs("j.campaign = campaign", "mysql")).refused.map(
            (x) => x.reason,
         ),
      ).toEqual([
         refused("Publisher does not read string collations on mysql"),
      ]);
   }, 30000);

   // An `or` inside the joining side's expression once read as a disjunction
   // of the condition, and the string guard, finding no component, let the
   // key through.
   const PICK = "(pick campaign when id = 1 or id = 2 else campaign)::string";

   it("refuses a single key whose joining side holds an `or`, on a dialect whose collations are not read", async () => {
      expect(
         (await planAs(`j.campaign = ${PICK}`, "mysql")).refused.map(
            (x) => x.reason,
         ),
      ).toEqual([
         refused("Publisher does not read string collations on mysql"),
      ]);
   }, 30000);

   it("refuses it where collations are read per column, as its side is no table column", async () => {
      expect(
         (await planAs(`j.campaign = ${PICK}`, "postgres")).refused.map(
            (x) => x.reason,
         ),
      ).toEqual([
         refused(
            "its other side is not a column of a table, whose collation Publisher reads",
         ),
      ]);
   }, 30000);

   it("gives a key of several columns whose joining side holds an `or` the expression message", async () => {
      expect(
         (
            await outcomeOf(
               "dt = j.dt and j.campaign = (pick campaign when id = 1 or id = 2 else campaign)",
            )
         ).refused,
      ).toBe(
         "inline= names `j`, whose condition compares `j.campaign` to an expression; a key of several columns compares each column to a field of this source, or a cast to its type, so the two provably compare in one type; the join answers live. Declare the expression as a dimension of this source and compare to that",
      );
   }, 30000);
});
