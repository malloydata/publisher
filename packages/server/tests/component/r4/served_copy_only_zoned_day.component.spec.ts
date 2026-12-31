// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A stored source whose only column is a day cut in a time zone that its
 * base sets: the served copy leaves that column out, so it has no column to
 * declare and the source answers live. Its problem says that the time zone is
 * why, and not that no cast reads the column.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import {
   buildScenario,
   disposeScenarios,
   rowDifference,
   type R4Fixture,
} from "./harness";

const seedSql = [
   `CREATE TABLE raw AS SELECT * FROM (VALUES
      (1, TIMESTAMP '2024-03-15 23:45:10'),
      (2, TIMESTAMP '2024-03-16 03:05:00')
    ) AS t(id, ts)`,
];
const model = `#(materialize) name="visits_t"
source: visits is duckdb.table('raw') -> {
  timezone: 'Europe/Paris'
  group_by: id, visit_day is ts.day
}
#(materialize) name="by_day_t"
source: by_day is visits -> { group_by: visit_day }
`;

describe("R4: a stored source whose only column is a day in an inherited zone", () => {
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

   it("says that the time zone is why it answers live", async () => {
      const problem = (await fixture.servedCopyProblems()).find(
         (p) => p.sourceName === "by_day",
      );
      expect(problem).toMatchObject({ reason: "column_types" });
      expect(problem?.detail).toBe(
         "column `visit_day` is a time truncation computed in the time zone of the source's query, and a read of its table would compute it again in another",
      );
      expect(problem?.detail).not.toContain("no cast reads");
   });

   it("answers equal to live", async () => {
      const run = await fixture.run({
         name: "by_day",
         malloy: "run: by_day -> { group_by: visit_day }",
      });
      expect(rowDifference(run.live, run.served)).toBeUndefined();
   });
});
