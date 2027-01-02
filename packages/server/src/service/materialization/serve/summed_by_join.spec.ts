// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A query that sums a stored field of a join once per row of that join
 * (`reads/join_grain.ts`): it gives what it gives live. One that counts each row of the
 * source is answered from the table.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import {
   makeVersion,
   type ServedVersion,
   servedVersion,
} from "../../../test_helpers/saved_version";
import { unrecordedAudit } from "../../governance/access_record";

const MODEL = `##! experimental { givens access_modifiers }
source: d is duckdb.table("d") extend { primary_key: k }
#(materialize) inline=["d"] freshness.window=1h
source: s is duckdb.table("f") extend {
  primary_key: id
  join_one: d with k
  dimension: own is d.v, twice is own * 2, mine is q + 1
  measure: total is own.sum(), doubled is total * 2, n is count()
}
source: more is s extend {
  measure: and_one is total + 1
  view: by_o is { group_by: o; aggregate: and_one; order_by: o }
}
source: top is duckdb.table("p") extend {
  primary_key: pid
  join_many: s on s.o = pid
}
`;
// Two rows of `f` have the same row of `d`.
const TABLES = {
   s: "SELECT f.*, v AS own, v * 2 AS twice, q + 1 AS mine, d.k AS d__k, d.v AS d__v FROM f LEFT JOIN d USING (k)",
};

describe("a stored field summed once per row of a join", () => {
   let root: string;
   let database: DuckDBConnection;
   let live: ServedVersion;
   let stored: ServedVersion;

   beforeAll(async () => {
      root = fs.mkdtempSync(path.join(os.tmpdir(), "summed-by-join-"));
      database = new DuckDBConnection("duckdb", path.join(root, "d.duckdb"));
      for (const [name, columns, rows] of [
         ["f", "id, k, o, q", "(1, 1, 0, 5), (2, 1, 0, 6), (3, 2, 1, 7)"],
         ["d", "k, v", "(1, 10), (2, 11)"],
         ["p", "pid", "(0), (1)"],
      ]) {
         await database.runSQL(
            `CREATE TABLE ${name} AS SELECT * FROM (VALUES ${rows}) t(${columns})`,
         );
      }
      const made = await makeVersion(
         {
            folder: path.join(root, "files"),
            directory: path.join(root, "saves"),
         },
         { "m.malloy": MODEL },
         database,
      );
      live = await servedVersion(made, {}, { build: "none" });
      stored = await servedVersion(made, TABLES, {
         build: "all",
         entries: { s: { dataAsOf: new Date().toISOString() } },
      });
   }, 60_000);

   afterAll(async () => {
      await database?.close();
      fs.rmSync(root, { recursive: true, force: true });
   });

   async function ask(served: ServedVersion, query: string) {
      const model = await served.model("m.malloy");
      const { compactResult, servedFrom } = await model.runQuery(
         unrecordedAudit(),
         { query } as Parameters<typeof model.runQuery>[1],
      );
      const rows = JSON.parse(
         JSON.stringify(compactResult, (_, value) =>
            typeof value === "bigint" ? Number(value) : value,
         ),
      );
      return { rows, from: servedFrom };
   }

   it.each([
      ["a sum", "s -> { aggregate: z is own.sum() }", [{ z: 21 }]],
      ["an average", "s -> { aggregate: z is own.avg() }", [{ z: 10.5 }]],
      ["a measure", "s -> { aggregate: total }", [{ total: 21 }]],
      ["a measure over it", "s -> { aggregate: doubled }", [{ doubled: 42 }]],
      [
         "a field over the field",
         "s -> { aggregate: z is twice.sum() }",
         [{ z: 42 }],
      ],
      [
         "a view with a measure of an extension",
         "more -> by_o",
         [
            { o: 0, and_one: 11 },
            { o: 1, and_one: 12 },
         ],
      ],
      ["through a join", "top -> { aggregate: z is s.own.sum() }", [{ z: 21 }]],
   ])("%s is answered live", async (_name, query, rows) => {
      expect(await ask(live, `run: ${query}`)).toMatchObject({ rows });
      expect(await ask(stored, `run: ${query}`)).toEqual({ rows, from: null });
   });

   it.each([
      ["each row's", "s -> { aggregate: z is sum(own) }", [{ z: 31 }]],
      [
         "the largest, and a count",
         "s -> { aggregate: z is max(own), n }",
         [{ z: 11, n: 3 }],
      ],
      [
         "a field of the source alone",
         "s -> { aggregate: z is mine.sum() }",
         [{ z: 21 }],
      ],
      [
         "the field itself",
         "s -> { select: id, own; order_by: id; limit: 1 }",
         [{ id: 1, own: 10 }],
      ],
   ])("%s is answered from the table", async (_name, query, rows) => {
      expect(await ask(live, `run: ${query}`)).toMatchObject({ rows });
      expect(await ask(stored, `run: ${query}`)).toEqual({
         rows,
         from: "database",
      });
   });
});
