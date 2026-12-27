// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Malloy writes a Postgres query with a final stage that a source of the same
 * query does not have. `postgresSQLAsSource` takes it off, to the character.
 */
import { describe, expect, it } from "bun:test";
import { PersistSource, SingleConnectionRuntime } from "@malloydata/malloy";
import { postgresSQLAsSource } from "./collation";

const table = (path: string) => ({
   type: "table",
   name: path,
   dialect: "postgres",
   tablePath: path,
   connection: "pg",
   fields: [
      { type: "number", numberType: "integer", name: "id" },
      { type: "string", name: "name" },
      { type: "timestamp", name: "ts" },
   ],
});
const connection = {
   name: "pg",
   dialectName: "postgres",
   isPool: () => false,
   canPersist: () => true,
   canStream: () => false,
   getDigest: () => "pg",
   fetchSchemaForTables: async (tables: Record<string, string>) => ({
      schemas: Object.fromEntries(
         Object.entries(tables).map(([key, path]) => [key, table(path)]),
      ),
      errors: {},
   }),
   fetchSchemaForSQLStruct: async (sql: { selectStr: string }) => ({
      structDef: {
         ...table("sql"),
         type: "sql_select",
         selectStr: sql.selectStr,
      },
   }),
};

/** The query's own SQL, and the SQL of a source of it. */
async function bothOf(query: string) {
   const runtime = new SingleConnectionRuntime({
      connection: connection as never,
   });
   const loaded = runtime.loadModel(
      `source: o is pg.table('public.orders')\nquery: t is ${query}\n`,
   );
   const asked = await loaded.loadQueryByName("t").getPreparedResult();
   const model = await loaded.extendModel("source: w is t\n").getModel();
   const source = new PersistSource(model.getExploreByName("w"), model);
   return { asked: asked.sql, source: await source.getSQL() };
}

describe("a Postgres query's SQL, as a source of it", () => {
   for (const [what, query] of Object.entries({
      "a select": "o -> { select: id, name }",
      "an order and a limit":
         "o -> { group_by: name; aggregate: n is count(); order_by: n; limit: 5 }",
      "a nest":
         "o -> { group_by: name; nest: x is { group_by: id; limit: 3 } }",
      "a nest of a nest":
         "o -> { nest: x is { group_by: name; nest: y is { group_by: id } } }",
      "two stages":
         "o -> { group_by: name, id; aggregate: n is count() } -> { group_by: name; aggregate: m is n.sum() }",
      "a join":
         "o extend { join_many: p is o on id = p.id } -> { group_by: name; aggregate: s is p.id.sum() }",
      "a window":
         "o -> { group_by: name; aggregate: n is count(); calculate: r is rank() }",
      "a time zone":
         "o -> { timezone: 'America/New_York'; group_by: d is ts.day }",
      "a text of several lines, two spaces in":
         'pg.sql("""SELECT \'a\n  b\n\n    c\' AS id\n  FROM t""") -> { select: id }',
   })) {
      it(`is that source's, for ${what}`, async () => {
         const { asked, source } = await bothOf(query);
         expect(asked).not.toBe(source);
         expect(postgresSQLAsSource(asked)).toBe(source);
      });
   }

   it("is the SQL itself where it has no final stage", () => {
      const sql = "WITH __stage0 AS (\n  SELECT 1)\nSELECT * FROM __stage0";
      expect(postgresSQLAsSource(sql)).toBe(sql);
   });
});
