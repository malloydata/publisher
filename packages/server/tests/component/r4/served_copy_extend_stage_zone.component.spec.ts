// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * R4 for a stored day cut by a stage with an `extend:` block and no
 * `timezone:`. Malloy runs it in UTC, whatever zone its source or the stage
 * before it sets, so the table answers a query that runs in UTC, and one in
 * that zone is live.
 */

import { afterAll, describe, expect, it } from "bun:test";
import { strictRowDifference } from "../../../src/test_helpers/conformance/answer_difference";
import { buildScenario, disposeScenarios } from "./harness";

afterAll(async () => {
   await disposeScenarios();
});

const seedSql = [
   `CREATE TABLE ev AS SELECT * FROM (VALUES
      (1, TIMESTAMP '2025-01-01 00:00:00'),
      (2, TIMESTAMP '2025-07-31 23:30:00')) AS t(id, ts)`,
];

const PARIS = "timezone: 'Europe/Paris'";
const CUT = "extend: { dimension: one is 1 } group_by: id, d is ts.day";
const KEY = "extend { primary_key: id }";
const STORED = '#(materialize) name="cut_t"\nsource: cut is';

/** [the model of `cut`, whether a query in UTC is answered from its table] */
const SHAPES: Record<string, [string, boolean]> = {
   "the source's zone": [`${STORED} zoned -> { ${CUT} } ${KEY}`, true],
   "the zone of the stage before": [
      `${STORED} raw -> { ${PARIS} group_by: id, ts } -> { ${CUT} } ${KEY}`,
      false,
   ],
   "the source's zone, passed on in it": [
      `source: v is zoned -> { ${CUT} } ${KEY}
${STORED} v -> { ${PARIS} group_by: id, d } ${KEY}`,
      false,
   ],
   "the source's zone, passed on through a join": [
      `source: v is zoned -> { ${CUT} } ${KEY}
${STORED} raw extend { join_one: v on id = v.id } -> { ${PARIS} group_by: id, d is v.d } ${KEY}`,
      false,
   ],
};

describe("R4: a stored day cut by a stage with an extend: block", () => {
   for (const [name, [cut, inUtc]] of Object.entries(SHAPES)) {
      it(`over ${name}: equal to live`, async () => {
         const fixture = await buildScenario({
            files: {
               "m.malloy": `source: raw is duckdb.sql("SELECT * FROM ev")
source: zoned is raw extend { ${PARIS} }
${cut}
#(materialize) name="joined_t"
source: joined is raw extend { join_one: cut on id = cut.id } -> { ${PARIS} group_by: id, d is cut.d }
`,
            },
            seedSql,
            materialize: true,
         });
         for (const [source, zone, fromTable] of [
            ["cut", "", inUtc],
            ["cut", PARIS, false],
            ["joined", "", false],
            ["joined", PARIS, false],
         ] as const) {
            const malloy = `run: ${source} -> { ${zone} group_by: id, x is d }`;
            const run = await fixture.run({ name: malloy, malloy });
            expect([
               malloy,
               strictRowDifference(run.live, run.served),
               run.servedVia,
            ]).toEqual([
               malloy,
               undefined,
               fromTable ? "served_copy" : undefined,
            ]);
         }
      });
   }
});
