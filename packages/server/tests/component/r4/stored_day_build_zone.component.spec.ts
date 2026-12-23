// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * R4 for the rows of a stored table built beside another one, where a time
 * zone is set in what it reads. A stored table keeps the days its own build
 * cut, and a build copy re-roots a source without the `timezone:` it
 * inherits, so a build over another source's table could store a day cut in
 * another zone than the live query's. Such a build reads the original data
 * (`MaterializePlan.readsOriginals`); one with no zone, or only UTC, still
 * reads the table. The stored rows are compared, not only the answers.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { strictRowDifference } from "../../../src/test_helpers/conformance/answer_difference";
import { buildScenario, disposeScenarios, type R4Fixture } from "./harness";

const seedSql = [
   `CREATE TABLE ev AS SELECT * FROM (VALUES
      (1, TIMESTAMP '2025-12-31 23:30:00'),
      (2, TIMESTAMP '2025-12-31 12:00:00')
    ) AS t(id, ts)`,
];

const readers = (base: string) => `
#(materialize) name="${base}_ext_t"
source: ${base}_ext is ${base} extend { timezone: 'UTC' dimension: e is id + 1 }
#(materialize) name="${base}_ext_same_t"
source: ${base}_ext_same is ${base} extend { dimension: e is id + 1 }
#(materialize) name="${base}_query_t"
source: ${base}_query is ${base} -> { timezone: 'UTC' select: id, d }
#(materialize) name="${base}_query_same_t"
source: ${base}_query_same is ${base} -> { select: id, d }
#(materialize) name="${base}_join_t"
source: ${base}_join is raw extend { join_one: ${base} on id = ${base}.id } -> {
  select: id, d is ${base}.d
}
#(materialize) name="${base}_deep_t"
source: ${base}_deep is ${base}_query -> { select: id, d }
`;

const model = `source: raw is duckdb.table('ev')
source: cut is raw extend { timezone: 'Europe/Paris' dimension: d is ts.day }

#(materialize) name="paris_t"
source: paris is cut extend { primary_key: id }
${readers("paris")}
#(materialize) name="plain_t"
source: plain is raw extend { primary_key: id dimension: d is ts.day }
${readers("plain")}`;

const PARIS = "2025-12-31 23:00:00";
const UTC = "2025-12-31 00:00:00";
/** Each source over `paris`, and the day it holds for id 1. */
const OVER: [string, string][] = [
   ["ext", UTC],
   ["ext_same", PARIS],
   ["query", UTC],
   ["query_same", PARIS],
   ["join", UTC],
   ["deep", UTC],
];

describe("R4: a stored day in a table built beside another", () => {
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

   const storedDay = async (source: string) =>
      (
         await fixture.storedSQL(
            (table) =>
               `SELECT d::VARCHAR AS d FROM ${table(source)} WHERE id = 1`,
         )
      ).map((r) => r.d);

   for (const [suffix, day] of OVER) {
      it(`paris_${suffix} stores the live query's day, from the original data`, async () => {
         expect(fixture.buildReads[`paris_${suffix}`]).toEqual([]);
         expect(await storedDay(`paris_${suffix}`)).toEqual([day]);
         const { live, served } = await fixture.run({
            name: suffix,
            malloy: `run: paris_${suffix} -> { group_by: id, d; order_by: id }`,
         });
         expect(strictRowDifference(live, served)).toBeUndefined();
      });

      it(`plain_${suffix} still builds from the other table`, async () => {
         expect(fixture.buildReads[`plain_${suffix}`]).not.toEqual([]);
         expect(await storedDay(`plain_${suffix}`)).toEqual([UTC]);
      });
   }
});
