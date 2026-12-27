// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * R4 for a day that a stored reader (`passed`) passes on through stages whose
 * zones do not agree, so the reader's own table is declined. What the table
 * under it (`cut`) then answers depends on how that table stores the day:
 *
 * - in a nest, it is stored whole and read back as it is, so it needs no
 *   zone, and the table answers. A query that unnests it and truncates it
 *   again cuts the same value live cuts, in the same zone;
 * - at the top level, the served copy restates it as a truncation, which the
 *   reading stage cuts again, so the query is live unless the zones agree.
 */

import { afterAll, describe, expect, it } from "bun:test";
import { strictRowDifference } from "../../../src/test_helpers/conformance/answer_difference";
import { buildScenario, disposeScenarios, type R4Fixture } from "./harness";

afterAll(async () => {
   await disposeScenarios();
});

const seedSql = [
   `CREATE TABLE ev AS SELECT * FROM (VALUES
      (1, TIMESTAMP '2025-01-01 00:00:00'),
      (2, TIMESTAMP '2025-07-31 23:30:00'),
      (3, TIMESTAMP '2025-08-01 05:00:00')) AS t(id, ts)`,
];

/** `beside` is what keeps the declined table of `passed` out of the copy. */
const modelOf = (zone: string, cut: string, day: string) =>
   `source: raw is duckdb.sql("SELECT * FROM ev")
#(materialize) name="cut_t"
source: cut is raw -> { timezone: '${zone}'; group_by: id; ${cut} } extend { primary_key: id }
source: joined is raw extend {
  primary_key: id
  join_one: lifted is cut -> { group_by: id, d is ${day} } on id = lifted.id
  view: lifts is { group_by: d is lifted.d }
}
source: nested is joined -> { group_by: id; nest: lifts } extend { primary_key: id }
query: lifted_again is nested -> { group_by: id, d is lifts.d }
#(materialize) name="passed_t"
source: passed is lifted_again extend { primary_key: id }
source: by_id is passed -> { group_by: id, d } extend { primary_key: id }
#(materialize) name="beside_t"
source: beside is raw extend { join_one: by_id on id = by_id.id } -> { group_by: id, d is by_id.d }
source: reader is raw extend { join_one: passed on id = passed.id }
`;

const READ_ZONES = [
   undefined,
   "UTC",
   "America/Los_Angeles",
   "Europe/Paris",
   "Asia/Tokyo",
];

type R4Run = Awaited<ReturnType<R4Fixture["run"]>>;

/** The table that answered, undefined when live did. */
const tableOf = ({ servedBy }: R4Run) =>
   servedBy?.kind === "materialized" ? servedBy.tableId : undefined;

describe("R4: a stored day under a stored reader whose zones do not agree", () => {
   for (const zone of ["America/Los_Angeles", "Europe/Paris", "Asia/Tokyo"]) {
      for (const [where, cut, day, answers] of [
         ["in a nest", "nest: n is { group_by: d is ts.day }", "n.d", "cut"],
         ["at the top level", "group_by: d is ts.day", "d", "live"],
      ] as const) {
         it(`cut in ${zone} ${where}: ${answers === "cut" ? "from that table" : "live"}, equal to live`, async () => {
            const fixture = await buildScenario({
               files: { "m.malloy": modelOf(zone, cut, day) },
               seedSql,
               materialize: true,
            });
            const ids = "run: cut -> { group_by: id }";
            const table = tableOf(
               await fixture.run({ name: ids, malloy: ids }),
            );
            expect(table).toBeDefined();
            const reads = [
               ["passed", "d"],
               ["passed", "d.month"],
               ["reader", "passed.d"],
               // Unnested, and cut again by the caller's query.
               ...(answers === "cut"
                  ? [
                       ["cut", day],
                       ["cut", `${day}.day`],
                       ["cut", `${day}.week`],
                    ]
                  : []),
            ];
            for (const read of READ_ZONES) {
               for (const [source, field] of reads) {
                  const tz = read ? `timezone: '${read}'; ` : "";
                  const malloy = `run: ${source} -> { ${tz}group_by: x is ${field}; aggregate: n is count() }`;
                  const run = await fixture.run({ name: malloy, malloy });
                  expect([
                     malloy,
                     strictRowDifference(run.live, run.served),
                     tableOf(run),
                  ]).toEqual([
                     malloy,
                     undefined,
                     answers === "cut" ? table : undefined,
                  ]);
               }
            }
         });
      }
   }
});
