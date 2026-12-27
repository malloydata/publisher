// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The scan's edges, on small models. What it frees in whole packages, and
 * that a freed column can go, is in
 * tests/component/unwatched_columns.component.spec.ts.
 */

import { modelColumns } from "../../test_helpers/model_columns";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   FixedConnectionMap,
   InMemoryURLReader,
   type ModelDef,
   Runtime,
} from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { inputKey } from "../model/ir/column_reads";
import { testFileURL } from "../../test_helpers/test_file_url";
import { watchedColumns } from "./watched_columns";

const T = { connectionName: "wh", path: "t", columns: ["a", "b", "c"] };
const U = { connectionName: "wh", path: "u", columns: ["a", "b"] };

let wh: DuckDBConnection;

beforeAll(async () => {
   wh = new DuckDBConnection("wh", ":memory:");
   await wh.runSQL(
      "CREATE OR REPLACE TABLE t AS SELECT 1 AS a, 2 AS b, 3 AS c",
   );
   await wh.runSQL("CREATE OR REPLACE TABLE u AS SELECT 1 AS a, 2 AS b");
});
afterAll(() => wh.close());

async function compile(text: string): Promise<ModelDef> {
   const url = testFileURL("m.malloy");
   const model = await new Runtime({
      urlReader: new InMemoryURLReader(new Map([[url, text]])),
      connections: new FixedConnectionMap(new Map([["wh", wh]]), "wh"),
   })
      .loadModel(new URL(url))
      .getModel();
   return model._modelDef;
}

/** The watched columns of `t` and `u` over `texts`, each a model of its own. */
async function watched(...texts: string[]) {
   const found = watchedColumns(
      [T, U],
      await modelColumns(await Promise.all(texts.map((text) => compile(text)))),
   );
   const of = (table: { path: string }) => [
      ...found.get(inputKey("wh", table.path))!,
   ];
   return { t: of(T), u: of(U) };
}

const SLIM = "source: s is wh.table('t') extend { except: c }";
const OTHER = "source: o is wh.table('u') extend { except: b }";

describe("the columns a change may not touch", () => {
   it("leaves out what no model holds, in any of them", async () => {
      expect(await watched(SLIM, OTHER)).toEqual({ t: ["a", "b"], u: ["a"] });
      expect(
         (await watched(SLIM, "source: s is wh.table('t')", OTHER)).t,
      ).toEqual(["a", "b", "c"]);
   });

   it("has a renamed column under the table's own name for it", async () => {
      const text =
         "source: s is wh.table('t') extend { except: b, c; rename: z is a }";
      expect((await watched(text, OTHER)).t).toEqual(["a"]);
   });

   it("has a column that only a query's own text, a join or a view brings in", async () => {
      expect(
         await watched(
            `source: s is wh.table('u') extend {
               except: b
               join_one: j is wh.table('t') extend { except: c } on j.a = a
            }
            query: q is wh.table('t') extend { accept: c } -> { group_by: c }`,
         ),
      ).toEqual({ t: ["a", "b", "c"], u: ["a"] });
   });

   it("has every column of the tables of a source with a raw SQL expression, and of no other source", async () => {
      const raw = `##! experimental.sql_functions
         ${OTHER}
         source: r is wh.table('t') extend {
            accept: a
            dimension: d is sql_number("1")
         }`;
      expect(await watched(raw)).toEqual({ t: ["a", "b", "c"], u: ["a"] });
   });

   it("has every column of the tables of a source or a query that holds the expression through a join or its base", async () => {
      const raw = `##! experimental.sql_functions
         source: r is wh.table('t') extend { dimension: d is sql_number("1") }
         ${OTHER}`;
      const all = ["a", "b"];
      expect((await watched(raw)).u).toEqual(["a"]);
      expect(
         (
            await watched(`${raw}
               source: j is o extend { join_one: r on r.a = a }`)
         ).u,
      ).toEqual(all);
      expect(
         (
            await watched(`${raw}
               query: q is r extend { join_one: o on o.a = a } -> { group_by: o.a }`)
         ).u,
      ).toEqual(all);
   });

   it("has every column of the tables of a source embedded in SQL text, and of no other source", async () => {
      const embeds = `${SLIM}
         ${OTHER}
         source: e is wh.sql("""SELECT a FROM (%{ s -> { select: a } })""")`;
      expect(await watched(embeds)).toEqual({ t: ["a", "b", "c"], u: ["a"] });
      const plain = `${SLIM}
         source: e is wh.sql("""SELECT 1 AS a""")`;
      expect((await watched(plain, OTHER)).t).toEqual(["a", "b"]);
   });

   it("does not see raw SQL that names a column only a caller's join brings in", async () => {
      // The documented limit: the database's own error, not our explanation.
      const db = new DuckDBConnection("wh", ":memory:");
      try {
         await db.runSQL("CREATE TABLE left_t AS SELECT 1 AS a, 5 AS b");
         await db.runSQL("CREATE TABLE right_t AS SELECT 1 AS k, 7 AS gone");
         const url = testFileURL("m.malloy");
         const model = new Runtime({
            urlReader: new InMemoryURLReader(
               new Map([
                  [
                     url,
                     `##! experimental.sql_functions
                     source: r is wh.table('left_t') extend { dimension: d is sql_number("gone") }
                     source: o is wh.table('right_t') extend { except: gone }`,
                  ],
               ]),
            ),
            connections: new FixedConnectionMap(new Map([["wh", db]]), "wh"),
         }).loadModel(new URL(url));
         const u = {
            connectionName: "wh",
            path: "right_t",
            columns: ["k", "gone"],
         };
         const found = watchedColumns(
            [u],
            await modelColumns([(await model.getModel())._modelDef]),
         );
         expect([...found.get(inputKey("wh", "right_t"))!]).toEqual(["k"]);

         const alone = "run: r -> { select: d }";
         const joined =
            "run: r extend { join_one: o on o.k = a } -> { select: d, o.k }";
         await expect(model.loadQuery(alone).run()).rejects.toThrow("gone");
         const { data } = await model.loadQuery(joined).run();
         expect(data.toObject()).toEqual([{ d: 7, k: 1 }]);
         await db.runSQL("ALTER TABLE right_t DROP gone");
         await expect(model.loadQuery(joined).run()).rejects.toThrow("gone");
      } finally {
         await db.close();
      }
   });

   it("has every column of a table that a query joins to a source it names, which has the expression", async () => {
      const raw = `##! experimental.sql_functions
         source: r is wh.table('t') extend { dimension: d is sql_number("1") }
         ${OTHER}
         query: q is r -> {
            extend: { join_one: o on o.a = a }
            group_by: o.a
         }`;
      expect((await compile(raw)).contents.q).toMatchObject({ structRef: "r" });
      expect((await watched(raw)).u).toEqual(["a", "b"]);
   });

   it("has every column where an expression is nested too deep to search for raw SQL", async () => {
      const sum = (terms: number) =>
         `source: s is wh.table('t') extend {
            except: c
            dimension: d is ${Array(terms).fill("a").join(" + ")}
         }`;
      expect((await watched(sum(10), OTHER)).t).toEqual(["a", "b"]);
      expect((await watched(sum(200), OTHER)).t).toEqual(["a", "b", "c"]);
   });

   it("reads a source as often for 400 queries over it as for one", async () => {
      const readsWith = async (queries: number) => {
         const text = `##! experimental.sql_functions
            source: r is wh.table('t') extend {
               accept: a
               dimension: d is sql_number("1")
            }
            ${Array.from({ length: queries }, (_, i) => `query: q${i} is r -> { group_by: d${i} is a + ${i} }`).join("\n")}`;
         const model = await compile(text);
         let reads = 0;
         model.contents.r = new Proxy(model.contents.r, {
            ownKeys(target) {
               reads++;
               return Reflect.ownKeys(target);
            },
         });
         const found = watchedColumns([T], await modelColumns([model]));
         expect([...found.get(inputKey("wh", "t"))!]).toEqual(T.columns);
         return reads;
      };
      expect(await readsWith(400)).toBe(await readsWith(1));
   });

   it("has every column of a table no model holds", async () => {
      expect((await watched(SLIM)).u).toEqual(["a", "b"]);
   });
});
