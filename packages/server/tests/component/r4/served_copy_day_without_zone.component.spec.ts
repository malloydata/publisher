// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * R4 for stored days in a package that sets no `timezone:`. Every day in it
 * is cut in UTC, so a dimension that chooses between two stored days, by an
 * expression the time zone checks read or by one they do not, is answered
 * from the table. The same package with one zone everywhere is too, where
 * they read the expression.
 */

import { afterAll, describe, expect, it } from "bun:test";
import { strictRowDifference } from "../../../src/test_helpers/conformance/answer_difference";
import { buildScenario, disposeScenarios } from "./harness";

afterAll(async () => {
   await disposeScenarios();
});

const seedSql = [
   `CREATE TABLE ev AS SELECT * FROM (VALUES
      (1, TIMESTAMP '2025-01-01 00:00:00', TIMESTAMP '2025-02-01 12:00:00'),
      (2, TIMESTAMP '2025-07-31 23:30:00', TIMESTAMP '2025-07-01 01:00:00'),
      (3, TIMESTAMP '2025-08-01 05:00:00', NULL)) AS t(id, a, b)`,
];

const modelOf = (chosen: string, tz: string) =>
   `source: raw is duckdb.sql("SELECT * FROM ev") extend { ${tz} primary_key: id }
#(materialize) name="days_t"
source: days_cut is raw -> { ${tz} group_by: id, x is a.day, y is b.day } extend { primary_key: id }
#(materialize) name="chosen_t"
source: chosen is days_cut extend { dimension: z is ${chosen} }
#(materialize) name="inlined_t" inline=["days_cut"]
source: inlined is raw extend {
  join_one: days_cut on id = days_cut.id
  dimension: z is ${chosen.replace(/\b([xy])\b/g, "days_cut.$1")}
}
source: joined is raw extend { join_one: chosen on id = chosen.id }
`;

const CHOSEN = {
   "a pick by number": "pick x when id > 1 else y",
   "a pick by two conditions": "pick x when id > 1 and x is not null else y",
   "a coalesce": "y ?? x",
};
const UNREAD = { "a function": "greatest(x, y)" };

describe("R4: a choice between two stored days", () => {
   const run = async (chosen: string, tz: string, zones: string[]) => {
      const fixture = await buildScenario({
         files: { "m.malloy": modelOf(chosen, tz) },
         seedSql,
         materialize: true,
      });
      for (const zone of zones) {
         for (const read of ["chosen", "inlined", "joined"]) {
            const field = read === "joined" ? "chosen.z" : "z";
            const malloy = `run: ${read} -> { ${zone} group_by: id, v is ${field} }`;
            const { live, served, servedVia } = await fixture.run({
               name: malloy,
               malloy,
            });
            expect([
               malloy,
               strictRowDifference(live, served),
               servedVia,
            ]).toEqual([malloy, undefined, "served_copy"]);
         }
      }
   };

   for (const [name, chosen] of Object.entries({ ...CHOSEN, ...UNREAD })) {
      it(`${name}, no zone in the package: from the table`, () =>
         run(chosen, "", ["", "timezone: 'UTC'"]));
   }
   for (const zone of ["UTC", "Europe/Paris"]) {
      for (const [name, chosen] of Object.entries(CHOSEN)) {
         const tz = `timezone: '${zone}'`;
         it(`${name}, ${zone} everywhere: from the table`, () =>
            run(chosen, tz, [tz]));
      }
   }
});
