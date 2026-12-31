// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Q4: which givens a view reads. The public `PreparedQuery.givens` follows
 * joins and derived givens; a walk of the source's `filterList` and the
 * view's pipeline does not, so it misses a given a joined source filters on.
 *
 * Malloy issue: none needed; Malloy's public answer is the right one.
 * Publisher's static walk (`report_manifest.ts readReportModelFacts` through
 * `given.ts collectGivenRefs`) and the `_query.givenUsage` reads in
 * `compileTileGivens` can be deleted for `PreparedQuery.givens`. This pins the
 * answer that switch relies on, and the gap in the IR the walk reads.
 */

import { SingleConnectionRuntime } from "@malloydata/malloy";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, describe, expect, it } from "bun:test";

const conn = new DuckDBConnection("duckdb", ":memory:");
afterAll(() => conn.close());

const MODEL = `##! experimental.givens
given:
  B :: number is 3
  J :: number is 5
  C :: number is 3
  D :: number is $C + 1
source: k is duckdb.sql("select 1 as kx") extend { where: kx < $J }
source: s is duckdb.sql("select 1 as x") extend {
  where: x < $B
  join_one: k on k.kx = x
  view: v is { group_by: x }
  view: w is { group_by: k.kx }
  view: dv is { where: x < $D; group_by: x }
}`;

describe("Q4: the givens a view reads", () => {
   const materializer = new SingleConnectionRuntime({
      connection: conn,
   }).loadModel(MODEL);

   it("PreparedQuery.givens follows a join and names a derived given", async () => {
      const givens = async (query: string) => [
         ...(
            await materializer.loadQuery(query).getPreparedQuery()
         ).givens.keys(),
      ];
      expect(await givens("run: s -> v")).toEqual(["B"]);
      expect(await givens("run: s -> w")).toEqual(["B", "J"]);
      expect(await givens("run: s -> dv")).toEqual(["B", "D"]);
   });

   it("the source's own filterList names only its own given", async () => {
      const s = (await materializer.getModel())._modelDef.contents.s;
      const refs = JSON.stringify(
         (s as { filterList?: unknown }).filterList,
      ).match(/"refName":"\w+"/g);
      expect(refs).toEqual(['"refName":"B"']);
   });
});
