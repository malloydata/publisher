// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** Which queries, and which tables, sum a stored column once per row of a join. */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   InMemoryURLReader,
   type ModelDef,
   Runtime,
   type SourceDef,
} from "@malloydata/malloy";
import { afterAll, describe, expect, it } from "bun:test";
import { testFileURL } from "../../../test_helpers/test_file_url";
import { modelDefOf } from "../../model/ir/compiled_model";
import { readPreparedQuery } from "../../model/ir/prepared_query";
import { storedSumByJoin, sumsStoredByJoin } from "./join_grain";

const MODEL = `##! experimental { access_modifiers }
source: rate is duckdb.sql("SELECT 1 AS rk, 2 AS r") extend { primary_key: rk }
source: acc is duckdb.sql("SELECT 1 AS k, 1 AS rk, 10 AS v") extend {
  primary_key: k
  join_one: rate with rk
}
source: s is duckdb.sql("SELECT 1 AS id, 1 AS k, 0 AS o, 5 AS q") extend {
  primary_key: id
  join_one: acc with k
  dimension:
    own is acc.v
    deep is acc.rate.r
    twice is own * 2
    mine is q + 1
  measure:
    total is own.sum()
    n is count()
    doubled is total * 2
}
source: ext is s extend {
  measure: more is total + 1, other is own.avg()
  view: by_more is { group_by: o; aggregate: more }
}
source: above is duckdb.sql("SELECT 1 AS pid") extend { join_many: s on s.o = pid }
source: again is s include { *; except: own } extend { dimension: own is q + 2 }

source: w_sum is s -> { group_by: o; aggregate: z is own.sum() }
source: w_total is s -> { group_by: o; aggregate: total }
source: w_doubled is s -> { group_by: o; aggregate: doubled }
source: w_more is ext -> { group_by: o; aggregate: more }
source: w_other is ext -> { aggregate: other }
source: w_view is ext -> by_more
source: w_row is s -> { group_by: o; aggregate: z is sum(own), a is max(own), n }
source: w_join is s -> { group_by: o; aggregate: z is acc.v.sum() }
source: w_stage is s -> { group_by: o, own } -> { aggregate: z is own.sum() }
source: w_above is above -> { group_by: pid; aggregate: z is s.own.sum() }
source: w_sql is duckdb.sql("""SELECT z FROM (%{ s -> { aggregate: z is own.sum() } }) t""")
`;

describe("a sum of a stored column at the grain of a join", () => {
   const connection = new DuckDBConnection("duckdb", ":memory:");
   afterAll(() => connection.close());

   const load = () => {
      const url = new URL(testFileURL("m.malloy"));
      return new Runtime({
         urlReader: new InMemoryURLReader(new Map([[url.href, MODEL]])),
         connection,
      }).loadModel(url);
   };

   const STORED = new Set(["own", "deep", "twice", "mine"]);
   it.each([
      ["sum of a field of the join", "aggregate: z is own.sum()", true],
      ["average of it", "aggregate: z is own.avg()", true],
      ["a measure that sums it", "aggregate: total", true],
      ["a measure over such a measure", "aggregate: doubled", true],
      ["a field of the join's own join", "aggregate: z is deep.sum()", true],
      ["a field over such a field", "aggregate: z is twice.sum()", true],
      ["in a nest", "nest: x is { aggregate: z is own.sum() }", true],
      [
         "in a having",
         "group_by: id; aggregate: n; having: own.sum() > 1",
         true,
      ],
      ["sum at the source's grain", "aggregate: z is sum(own)", false],
      [
         "max, min and count",
         "aggregate: z is max(own), m is min(own), c is count(own)",
         false,
      ],
      ["a field of the source alone", "aggregate: z is mine.sum()", false],
      ["the join's own field", "aggregate: z is acc.v.sum()", false],
      ["an output", "group_by: own", false],
   ])("%s", async (_name, body, expected) => {
      const view = await readPreparedQuery(
         load().loadQuery(`run: s -> { ${body} }`),
      );
      expect(
         sumsStoredByJoin(
            view as never,
            {
               member: () => undefined,
               isColumn: (name: string) => STORED.has(name),
               isInlined: () => false,
            } as never,
         ),
      ).toBe(expected);
   });

   it.each([
      ["w_sum", "own"],
      ["w_total", "own"],
      ["w_doubled", "own"],
      ["w_more", "own"],
      ["w_other", "own"],
      ["w_view", "own"],
      ["w_above", "s.own"],
      ["w_sql", "own"],
      ["w_row", false],
      ["w_join", false],
      ["w_stage", false],
      ["again", false],
   ] as const)("the table of %s", async (name, expected) => {
      const modelDef = modelDefOf(await load().getModel()) as ModelDef;
      const source = (of: string) =>
         modelDef.contents[of] as unknown as SourceDef;
      expect(storedSumByJoin(source(name), modelDef, source("s"))).toBe(
         expected,
      );
   });

   it("counts a query it cannot read as one", () => {
      expect(
         sumsStoredByJoin(
            { query: undefined, modelDef: undefined } as never,
            {
               member: () => undefined,
               isColumn: () => false,
               isInlined: () => false,
            } as never,
         ),
      ).toBe(true);
   });
});
