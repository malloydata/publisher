// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * R4 for joins through the served copy (materialization v2, phase 3 PR 4):
 * reference joins (the default), an inlined join_one, a reference join to
 * a source left unmaterialized on the same connection, and a served-copy
 * answer retried live. Every answer equals live, or, where live cannot answer, a
 * hand-computed truth.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import {
   buildScenario,
   disposeScenarios,
   rowDifference,
   type R4Fixture,
} from "./harness";

const seedSql = [
   `CREATE TABLE carriers AS SELECT * FROM (VALUES
      ('AA', 'American', 'east'),
      ('UA', 'United', 'west'),
      ('DL', 'Delta', 'east')
    ) AS t(code, nickname, region)`,
   `CREATE TABLE flights AS SELECT * FROM (VALUES
      (1, 'AA', 100.0), (2, 'AA', 250.0), (3, 'UA', 300.0),
      (4, 'DL', 50.0), (5, 'XX', 75.0), (6, 'UA', 120.0)
    ) AS t(id, carrier, distance)`,
   `CREATE TABLE segments AS SELECT * FROM (VALUES
      (1, 1, 40.0), (2, 1, 60.0), (3, 2, 250.0), (4, 3, 100.0), (5, 3, 200.0)
    ) AS t(seg_id, flight_id, miles)`,
];

const model = `#(materialize)
source: carriers is duckdb.table('carriers') extend {
  primary_key: code
  dimension: loud_name is upper(nickname)
}

source: segments is duckdb.table('segments') extend {
  primary_key: seg_id
  measure: seg_miles is miles.sum()
}

#(materialize)
source: flights is duckdb.table('flights') extend {
  primary_key: id
  join_one: carriers with carrier
  join_many: segments on segments.flight_id = id
  dimension:
    long_haul is distance > 200
    carrier_label is concat(carrier, ' / ', carriers.nickname)
  measure:
    flight_count is count()
    total_distance is distance.sum()
  view: by_carrier is {
    group_by: carriers.nickname
    aggregate: flight_count, total_distance
  }
}

#(materialize) inline=["carriers"]
source: flights_wide is duckdb.table('flights') extend {
  primary_key: id
  join_one: carriers with carrier
  dimension: carrier_region is carriers.region
  measure: flight_count is count()
}
`;

describe("R4: joins through the served copy answer equal to live", () => {
   let fixture: R4Fixture;
   beforeAll(async () => {
      fixture = await buildScenario({
         files: { "m.malloy": model },
         seedSql,
         materialize: true,
      });
   });
   afterAll(async () => {
      await disposeScenarios();
   });

   const served = [
      [
         "a reference join_one to a materialized source",
         "run: flights -> { group_by: carriers.nickname; aggregate: flight_count, total_distance }",
      ],
      ["a view through the reference join", "run: flights -> by_carrier"],
      [
         "a dimension through a reference join, computed at read",
         "run: flights -> { group_by: carrier_label; aggregate: flight_count }",
      ],
      [
         "a joined source's computed dimension",
         "run: flights -> { group_by: carriers.loud_name; aggregate: total_distance }",
      ],
      [
         "a dimension through an inlined join_one",
         "run: flights_wide -> { group_by: carrier_region; aggregate: flight_count }",
      ],
      [
         "the inlined join itself",
         "run: flights_wide -> { group_by: carriers.nickname; aggregate: flight_count }",
      ],
   ] as const;
   for (const [name, malloy] of served) {
      it(name, async () => {
         const run = await fixture.run({ name, malloy });
         expect(run.servedVia).toBe("served_copy");
         expect(rowDifference(run.live, run.served)).toBeUndefined();
      });
   }

   // `segments` is not materialized: it stays on the source's own
   // connection, beside `flights`'s table, so the re-root keeps the join.
   it("keeps a reference join to an unmaterialized source and serves its queries from the table", async () => {
      const malloy =
         "run: flights -> { group_by: long_haul; aggregate: flight_count, segments.seg_miles }";
      const run = await fixture.run({ name: "join_many", malloy });
      expect(run.servedVia).toBe("served_copy");
      expect(run.live.length).toBeGreaterThan(0);
      expect(rowDifference(run.live, run.served)).toBeUndefined();
   });

   it("leaves no problem on the served copy", async () => {
      expect(await fixture.servedCopyProblems()).toEqual([]);
   });
});

// A served-copy answer that fails at run time is retried live
// (freshnessFallback=live), and the retry is governed again with live's
// #(carries) ceiling. Live was already read before the served copy ran
// whenever it compiles, so the retry's read refuses nothing new; this pins
// that it refuses nothing clean either.
describe("R4: a served-copy answer retried live", () => {
   afterAll(async () => {
      await disposeScenarios();
   });

   const liveFallback = (fixture: R4Fixture) =>
      fixture.setBindings(
         fixture.bindings.map((b) => ({
            ...b,
            freshnessFallback: "live" as const,
         })),
      );

   it("answers a clean query live, and refuses one past the ceiling", async () => {
      const fixture = await buildScenario({
         files: {
            "m.malloy": `##! experimental.access_modifiers
#(materialize)
source: accounts is duckdb.table('accounts') include {
  #(classification) "none"
  public: id
  #(classification) "phi"
  public: account_name
} extend { primary_key: id }

#(carries) ["none"]
source: capped is accounts extend {
  #(classification) "none"
  measure: n is count()
}
`,
         },
         seedSql: [
            `CREATE TABLE accounts AS SELECT * FROM (VALUES (1, 'acme'), (2, 'globex'), (3, 'initech')) AS t(id, account_name)`,
         ],
         materialize: true,
      });
      liveFallback(fixture);
      const clean = "run: capped -> { group_by: id; aggregate: n }";
      expect((await fixture.runAsIs(clean)).servedFrom).toBe("database");
      // The stored table goes, so the served copy fails at run time.
      await fixture.storedSQL((table) => `DROP TABLE ${table("accounts")}`);
      const retried = await fixture.runAsIs(clean);
      expect(retried.servedFrom).toBe("live_fallback");
      expect(
         rowDifference(
            [
               { id: 1, n: 1 },
               { id: 2, n: 1 },
               { id: 3, n: 1 },
            ],
            retried.rows,
         ),
      ).toBeUndefined();
      await expect(
         fixture.runAsIs("run: capped -> { group_by: account_name }"),
      ).rejects.toThrow(/carries \[none\]; this query reads account_name/);
   });
});

// A curating index that exports stored sources, one with a reference join to
// an unmaterialized source: the exports compile over the re-rooted sources,
// and every query on them is served from their tables.
const exportedFiles = {
   "index.malloy": `##! experimental { persistence }
import "a.malloy"
export { fl, carriers_copy }
`,
   "a.malloy": `##! experimental { persistence }
source: segments is duckdb.table('segments') extend {
  primary_key: seg_id
  measure: seg_miles is miles.sum()
}

#@ persist name="fl"
source: fl is duckdb.table('flights') -> { select: * } extend {
  primary_key: id
  join_many: segments on segments.flight_id = id
  measure: flight_count is count()
}

#@ persist name="carriers_copy"
source: carriers_copy is duckdb.table('carriers') -> { select: * } extend {
  measure: carrier_count is count()
}
`,
};

describe("R4: an index that exports stored sources", () => {
   let fixture: R4Fixture;
   beforeAll(async () => {
      fixture = await buildScenario({ files: exportedFiles, seedSql });
   });
   afterAll(async () => {
      await disposeScenarios();
   });

   it("serves the other exported source from its table", async () => {
      const run = await fixture.run({
         name: "other",
         malloy:
            "run: carriers_copy -> { group_by: region; aggregate: carrier_count }",
      });
      expect(run.servedVia).toBe("served_copy");
      expect(rowDifference(run.live, run.served)).toBeUndefined();
   });

   it("serves the exported source from its table for a query off the join", async () => {
      const run = await fixture.run({
         name: "not through",
         malloy: "run: fl -> { group_by: carrier; aggregate: flight_count }",
      });
      expect(run.servedVia).toBe("served_copy");
      expect(rowDifference(run.live, run.served)).toBeUndefined();
   });

   it("serves a query through the exported source's join from its table", async () => {
      const run = await fixture.run({
         name: "through",
         malloy:
            "run: fl -> { group_by: carrier; aggregate: flight_count, segments.seg_miles }",
      });
      expect(run.servedVia).toBe("served_copy");
      expect(run.live.length).toBeGreaterThan(0);
      expect(rowDifference(run.live, run.served)).toBeUndefined();
   });

   it("leaves no problem on the served copy", async () => {
      expect(await fixture.servedCopyProblems()).toEqual([]);
   });
});
