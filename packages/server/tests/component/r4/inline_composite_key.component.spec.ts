// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `inline=` on a join_one keyed by several columns, end to end on DuckDB:
 * sessions joined to daily ad spend `on: dt = spend.dt and campaign =
 * spend.campaign` builds after a tuple uniqueness check and serves equal to
 * live; a repeated (dt, campaign) fails the build, naming the combination;
 * repeats that hold a NULL meet no session, so they build; the wrong-answer
 * shapes (a key compared across types, a joined source invoked with
 * arguments) are refused and answer live; and a `storage=` extension of the
 * inlined parent, its join written over several lines, builds over the
 * parent's table and serves equal to live.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import {
   buildScenario,
   disposeScenarios,
   rowDifference,
   type R4Fixture,
} from "./harness";

const SESSIONS = `CREATE TABLE sessions AS SELECT * FROM (VALUES
   (1, DATE '2026-01-01', 'c1', 10, 9007199254740992::DOUBLE),
   (2, DATE '2026-01-01', 'c2', 20, 7::DOUBLE),
   (3, DATE '2026-01-02', 'c1', 30, 7::DOUBLE),
   (4, DATE '2026-01-03', 'c9', 5, 7::DOUBLE),
   (5, NULL, 'c1', 7, 7::DOUBLE)
 ) AS t(id, dt, campaign, visits, kf)`;

/** Spend with no repeated (dt, campaign) but for combinations holding a NULL. */
const SPEND = `CREATE TABLE spend AS SELECT * FROM (VALUES
   (DATE '2026-01-01', 'c1', 1.5, 9007199254740992::BIGINT),
   (DATE '2026-01-01', 'c2', 2.5, 9007199254740993::BIGINT),
   (DATE '2026-01-02', 'c1', 3.5, 1::BIGINT),
   (DATE '2026-01-02', 'c2', 4.5, 2::BIGINT),
   (NULL, 'c1', 9.0, 3::BIGINT),
   (DATE '2026-01-01', NULL, 8.0, 4::BIGINT),
   (DATE '2026-01-01', NULL, 8.0, 5::BIGINT)
 ) AS t(dt, campaign, cost, k)`;

/** Spend repeating ('2026-01-01', 'c1'). */
const SPEND_DUP = `CREATE TABLE spend_dup AS SELECT * FROM (VALUES
   (DATE '2026-01-01', 'c1', 1.5),
   (DATE '2026-01-01', 'c1', 1.0),
   (DATE '2026-01-02', 'c1', 3.5)
 ) AS t(dt, campaign, cost)`;

const JOINED = `##! experimental.parameters
source: spend is duckdb.table('spend')
source: spend_dup is duckdb.table('spend_dup')
source: spend_p(p::number is 0) is duckdb.table('spend') extend { where: cost > p }

// Built in every scenario, so the companion compiles when sessions is refused.
#(materialize) storage="lake"
source: spend_copy is spend
`;

function scenario(join: string, extra = "") {
   let fixture: R4Fixture;
   beforeAll(async () => {
      fixture = await buildScenario({
         files: {
            "m.malloy": `${JOINED}
#(materialize) storage="lake" inline=["j"]
source: s is duckdb.table('sessions') extend {
  primary_key: id
  ${join}
  measure: session_rows is count()
}
${extra}`,
         },
         seedSql: [SESSIONS, SPEND, SPEND_DUP],
         materialize: true,
         checkKeys: true,
      });
   });
   afterAll(async () => {
      await disposeScenarios();
   });
   return () => fixture;
}

describe("R4: inline= on a join_one keyed by (dt, campaign) builds, and serves equal to live", () => {
   const fixture = scenario(
      "join_one: j is spend on dt = j.dt and campaign = j.campaign",
   );

   it("plans and builds it: repeats that hold a NULL meet no session, so the check passes", () => {
      expect(fixture().materializeRefusals).toEqual([]);
      expect(fixture().checkFailures).toEqual({});
   });

   for (const [what, malloy, rows] of [
      [
         "a joined dimension, a parent with no match and a parent with a NULL key reading nulls",
         "run: s -> { group_by: id, j.cost; aggregate: session_rows; order_by: id }",
         [
            { id: 1, cost: 1.5, session_rows: 1 },
            { id: 2, cost: 2.5, session_rows: 1 },
            { id: 3, cost: 3.5, session_rows: 1 },
            { id: 4, cost: null, session_rows: 1 },
            { id: 5, cost: null, session_rows: 1 },
         ],
      ],
      [
         "a row-grain sum, and a distinct count, through the join",
         "run: s -> { aggregate: total_cost is sum(j.cost), matched is count(j.dt), session_rows }",
         [{ total_cost: 7.5, matched: 2, session_rows: 5 }],
      ],
   ] as const) {
      it(`serves ${what} from the table`, async () => {
         const run = await fixture().run({ name: malloy, malloy });
         expect(run.servedVia).toBe("served_copy");
         expect(rowDifference(run.live, run.served)).toBeUndefined();
         expect(run.live).toEqual(rows as unknown as Record<string, unknown>[]);
      });
   }

   it("answers a count at the join's own grain live", async () => {
      const malloy = "run: s -> { aggregate: spend_rows is j.count() }";
      const run = await fixture().run({
         name: malloy,
         malloy,
         expectLive: true,
      });
      expect(rowDifference(run.live, run.served)).toBeUndefined();
   });
});

describe("R4: inline= keyed by (dt, campaign) over a repeated combination fails the build", () => {
   const fixture = scenario(
      "join_one: j is spend_dup on dt = j.dt and campaign = j.campaign",
   );

   it("leaves it unbuilt, naming the combination", () => {
      expect(fixture().materializeRefusals).toEqual([]);
      expect(fixture().checkFailures).toEqual({
         s:
            "'s' is not built: it inlines the join_one 'j', but the joined " +
            "source holds a ('dt', 'campaign') combination more than once " +
            "(NULLs aside), so a row would be stored once per match. Make " +
            "('dt', 'campaign') unique in the joined source, or leave 'j' " +
            "out of inline=.",
      });
   });

   it("answers live, one row per session", async () => {
      const malloy = "run: s -> { aggregate: session_rows }";
      const run = await fixture().run({
         name: malloy,
         malloy,
         expectLive: true,
      });
      expect(rowDifference(run.live, run.served)).toBeUndefined();
      expect(run.live).toEqual([{ session_rows: 5 }]);
   });
});

describe("R4: inline= keyed by two columns, one compared across types (bigint against double), is refused and answers live", () => {
   const fixture = scenario("join_one: j is spend on dt = j.dt and kf = j.k");

   it("is refused, naming both types", () => {
      expect(
         fixture().materializeRefusals.map((r) => [r.sourceName, r.reason]),
      ).toEqual([["s", "inline_unsupported"]]);
      expect(fixture().materializeRefusals[0].message).toContain(
         "compares `j.k` (number, bigint) to `kf` (number, float or decimal)",
      );
   });

   it("answers live, one row per session (a table storing session 1 twice, once per bigint it matches as a double, counted it twice)", async () => {
      const malloy =
         "run: s -> { group_by: id; aggregate: session_rows; order_by: id }";
      const run = await fixture().run({
         name: malloy,
         malloy,
         expectLive: true,
      });
      expect(rowDifference(run.live, run.served)).toBeUndefined();
      expect(run.live).toHaveLength(5);
   });
});

describe("R4: inline= keyed by two columns over a source invoked with arguments is refused, and answers live", () => {
   const fixture = scenario(
      "join_one: j is spend_p(p is 2) on dt = j.dt and campaign = j.campaign",
   );

   it("is refused, naming the arguments", () => {
      expect(
         fixture().materializeRefusals.map((r) => [r.sourceName, r.reason]),
      ).toEqual([["s", "inline_unsupported"]]);
      expect(fixture().materializeRefusals[0].message).toMatch(
         /joins `spend_p` with arguments \(`p`\)/,
      );
   });

   it("answers live", async () => {
      const malloy = "run: s -> { aggregate: session_rows, c is sum(j.cost) }";
      const run = await fixture().run({
         name: malloy,
         malloy,
         expectLive: true,
      });
      expect(rowDifference(run.live, run.served)).toBeUndefined();
   });
});

describe("R4: a storage= extension of a parent inlining a join keyed over several lines builds over the parent's table", () => {
   const fixture = scenario(
      "join_one: j is spend on\n    dt = j.dt\n    and campaign = j.campaign",
      `
#(materialize) storage="lake"
source: s_ext is s extend {
  dimension: cost_x2 is j.cost * 2
}
`,
   );

   it("builds both, the extension over the parent's table", () => {
      expect(fixture().materializeRefusals).toEqual([]);
      expect(fixture().checkFailures).toEqual({});
      expect(fixture().storedBuildSQL["s_ext"]).toBeDefined();
   });

   it("answers the extension equal to live", async () => {
      const malloy =
         "run: s_ext -> { group_by: id, cost_x2; aggregate: session_rows; order_by: id }";
      const run = await fixture().run({ name: malloy, malloy });
      expect(rowDifference(run.live, run.served)).toBeUndefined();
      expect(run.live.map((r) => r.cost_x2)).toEqual([3, 5, 7, null, null]);
   });
});

describe("R4: inline= keyed on a string a COLLATE written in the instance may compare otherwise fails the build", () => {
   let fixture: R4Fixture;
   beforeAll(async () => {
      fixture = await buildScenario({
         files: {
            "m.malloy": `source: nocase is duckdb.table('spend_nocase')
#(materialize) storage="lake" inline=["j"]
source: s is duckdb.table('sessions') extend {
  primary_key: id
  join_one: j is nocase on dt = j.dt and campaign = j.campaign
}
`,
         },
         seedSql: [
            SESSIONS,
            `CREATE TABLE spend_nocase (dt DATE, campaign VARCHAR COLLATE NOCASE, cost DOUBLE)`,
            `INSERT INTO spend_nocase VALUES (DATE '2026-01-01', 'C1', 1.0), (DATE '2026-01-01', 'c1', 2.0)`,
         ],
         materialize: true,
         checkKeys: true,
      });
   });
   afterAll(async () => {
      await disposeScenarios();
   });

   it("leaves it unbuilt, saying the instance holds a collation", () => {
      expect(fixture.checkFailures["s"]).toContain(
         "whose key 'campaign' is a string, and the build could not prove " +
            "'s' and the joined source compare it under one collation (the " +
            "DuckDB instance sets a default_collation or holds a definition " +
            "naming a COLLATE, or could not be read)",
      );
   });

   it("answers live", async () => {
      const malloy = "run: s -> { aggregate: n is count(), c is sum(j.cost) }";
      const run = await fixture.run({ name: malloy, malloy, expectLive: true });
      expect(rowDifference(run.live, run.served)).toBeUndefined();
   });
});
