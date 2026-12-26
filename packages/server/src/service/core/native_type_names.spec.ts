// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   type Connection,
   FixedConnectionMap,
   getDialect,
   Runtime,
} from "@malloydata/malloy";
import * as fs from "fs";
import * as path from "path";
import { authorSqlRefusals } from "../duckdb/duckdb_lockdown";
import { authorSqlInventory } from "../model/author_sql_inventory";
import { acceptBundledExperimentalDialects } from "../model/experimental_dialects";
import {
   REAL,
   REFUSED_BY_MALLOY,
   REFUSED_HERE,
} from "../../test_helpers/native_type_examples";
import { isOneNativeType, NATIVE_TYPE_DIALECTS } from "./native_type_names";

acceptBundledExperimentalDialects();

const NOT_ONE = [
   "",
   "()",
   "int)",
   "int(",
   "int),(int",
   "int, int",
   "int as g",
   "int)as g, (int",
   "int from other",
   "string format (select 1)",
   "int) is null or (true",
   "int) from other where (true",
   "decimal(select 1)",
   "decimal(int)",
   "decimal(,)",
   "decimal(38,,9)",
   "geometry(Point Z, 4326)",
   "geometry(Point,int)",
   "geometry(select)",
   "geometry(Point,4326,1)",
   "geometry(Point,4326",
   "geography()",
   "varchar collate",
   "int collate nocase",
   "string collate a b",
   "string collate a from b",
   "char ascii unicode",
   "xml(a b)",
   "xml(content a b)",
   "xml(select a from b)",
   "qdigest(select)x",
   "period(date) from a",
   "tuple(int, (int))",
   "national text text",
   "array(select a from b)",
   "array(int",
   "array(int) as (int)",
   "struct(a int) from (b int)",
   "struct(a b int)",
   "map(varchar, (select max(v)))",
   "timestamp with time zone as g",
   "interval day to",
   "int[3",
   "int[a]",
   "int[] int",
   "3int",
   "3",
];

describe("a native type name", () => {
   it.each(NATIVE_TYPE_DIALECTS)("%s: its real types are allowed", (name) => {
      const dialect = getDialect(name);
      expect(
         REAL[name].filter((type) => !dialect.validateTypeName(type)),
      ).toEqual([]);
   });

   it.each(NATIVE_TYPE_DIALECTS)("%s: more than one type is not", (name) => {
      const dialect = getDialect(name);
      expect(NOT_ONE.filter((text) => dialect.validateTypeName(text))).toEqual(
         [],
      );
   });

   it("the documented names a cast cannot hold are the listed ones", () => {
      for (const [name, types] of Object.entries(REFUSED_HERE)) {
         const dialect = getDialect(name);
         const own = Object.getPrototypeOf(dialect).validateTypeName;
         for (const type of types) {
            expect([type, own.call(dialect, type)]).toEqual([type, true]);
            expect([type, dialect.validateTypeName(type)]).toEqual([
               type,
               false,
            ]);
         }
      }
      for (const [name, types] of Object.entries(REFUSED_BY_MALLOY)) {
         const own = Object.getPrototypeOf(getDialect(name)).validateTypeName;
         expect(types.filter((type) => own(type))).toEqual([]);
      }
   });

   it("nested without end is refused, not overflowed", () => {
      expect(isOneNativeType("array(".repeat(50_000))).toBe(false);
      expect(
         isOneNativeType(`${"array(".repeat(20)}int${")".repeat(20)}`),
      ).toBe(true);
   });

   it("is exactly one cast to DuckDB's parser whenever it is allowed", async () => {
      // Every type above, and texts put together from the same pieces.
      const pieces =
         "int decimal varchar array struct map row union vector interval day to second timestamp with time zone double precision character set national signed not null max collate binary ascii nchar varying geometry point any xml content qdigest tuple as from select insert into a b 1 38 ( ( ( ) ) ) , , [ ] < >".split(
            " ",
         );
      // mulberry32, so every run tries the same texts.
      let seed = 7;
      const next = (below: number) => {
         seed = (seed + 0x6d2b79f5) | 0;
         let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
         t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
         return ((t ^ (t >>> 14)) >>> 0) % below;
      };
      const allowed = new Set(Object.values(REAL).flat());
      for (let i = 0; i < 1_000_000; i++) {
         const text = Array.from(
            { length: 1 + next(9) },
            () => pieces[next(pieces.length)],
         ).join(" ");
         if (isOneNativeType(text)) allowed.add(text);
      }
      expect(allowed.size).toBeGreaterThan(300);
      const texts = [...allowed];
      const connection = new DuckDBConnection("duckdb", ":memory:");
      try {
         const { rows } = await connection.runSQL(
            `SELECT t, json_serialize_sql('SELECT CAST(NULL AS ' || t || ') AS g')::VARCHAR AS parsed FROM (SELECT unnest([${texts
               .map((text) => `'${text}'`)
               .join(", ")}]) AS t)`,
            { rowLimit: texts.length },
         );
         expect(rows.length).toBe(texts.length);
         let read = 0;
         for (const { t, parsed } of rows as { t: string; parsed: string }[]) {
            const { error, statements } = JSON.parse(parsed);
            // A type of another database, which DuckDB refuses to run.
            if (error) continue;
            read++;
            const [{ node }] = statements;
            expect([
               t,
               statements.length,
               node.type,
               node.select_list.map((c: { class: string; alias: string }) => [
                  c.class,
                  c.alias,
               ]),
               node.from_table.type,
            ]).toEqual([t, 1, "SELECT_NODE", [["CAST", "g"]], "EMPTY"]);
         }
         expect(read).toBeGreaterThan(100);
      } finally {
         await connection.close();
      }
   }, 120_000);
});

describe("the check is in force", () => {
   /** A connection that answers a schema and runs nothing. */
   const stub = (dialectName: string): Connection =>
      ({
         name: "c",
         dialectName,
         getDigest: () => dialectName,
         fetchSchemaForTables: async (tables: Record<string, string>) => ({
            schemas: Object.fromEntries(
               Object.entries(tables).map(([key, tablePath]) => [
                  key,
                  {
                     type: "table",
                     name: key,
                     dialect: dialectName,
                     tablePath,
                     connection: "c",
                     fields: [
                        { type: "number", numberType: "integer", name: "n" },
                        {
                           type: "record",
                           name: "r",
                           join: "one",
                           fields: [{ type: "string", name: "x" }],
                        },
                     ],
                  },
               ]),
            ),
            errors: {},
         }),
      }) as unknown as Connection;

   const sqlOf = (dialect: string, type: string) =>
      sqlOfCast(dialect, `n::'${type}'`);
   const runtimeOf = (dialect: string) =>
      new Runtime({
         urlReader: { readURL: async () => "" },
         connections: new FixedConnectionMap(
            new Map([["c", stub(dialect)]]),
            "c",
         ),
      });
   const sqlOfCast = (dialect: string, cast: string) =>
      runtimeOf(dialect)
         .loadModel(
            `source: s is c.table('t')\nquery: q is s -> { group_by: g is ${cast} }`,
         )
         .loadQueryByName("q")
         .getSQL();

   it.each(NATIVE_TYPE_DIALECTS)(
      "when Malloy compiles a cast on %s",
      async (name) => {
         expect(await sqlOf(name, REAL[name][1])).toContain(REAL[name][1]);
         await expect(sqlOf(name, "int), (int")).rejects.toThrow(
            "Cast type `int), (int` is invalid",
         );
      },
   );

   it.each(NATIVE_TYPE_DIALECTS)("when %s writes a cast", (name) => {
      const dialect = getDialect(name);
      const write = (dstSQLType: string) =>
         dialect.sqlCast(
            {} as never,
            {
               node: "cast",
               safe: false,
               srcType: { type: "number" },
               e: { node: "numberLiteral", literal: "1", sql: "1" },
               dstSQLType,
            } as never,
         );
      expect(write(REAL[name][1])).toContain(REAL[name][1]);
      expect(() => write("int), (int")).toThrow("is invalid");
   });

   /** Field names that close a type, a bracket or a quoted name. */
   const HOSTILE = [
      "y string> any text",
      "y int) any text",
      'y" int) any text',
      "y' any text",
      "y] any text",
      "y -- any text",
   ];
   const recordTypes = (name: string) => [
      `{ \`${name}\` :: string }`,
      `{ \`${name}\` :: string }[]`,
      `{ a :: { \`${name}\` :: string } }`,
   ];

   it("when BigQuery writes the field names of a record type", async () => {
      expect(await sqlOfCast("standardsql", "r::{ y :: string }")).toContain(
         "STRUCT<y string>",
      );
      for (const type of HOSTILE.flatMap(recordTypes)) {
         for (const cast of ["::", ":::"]) {
            await expect(
               sqlOfCast("standardsql", `r${cast}${type}`),
            ).rejects.toThrow("is invalid in a cast to a record");
         }
      }
   });

   it("when a BigQuery model that holds such a name loads", async () => {
      const refused = async (dialect: string) => {
         const model = await runtimeOf(dialect)
            .loadModel(
               `source: s is c.table('t') extend { dimension: g is r::${recordTypes(HOSTILE[0])[2]} }`,
            )
            .getModel();
         return authorSqlRefusals(
            "m.malloy",
            authorSqlInventory(model._modelDef),
         );
      };
      expect((await refused("standardsql")).join()).toContain(
         "m.malloy: Field name `y string> any text` is invalid",
      );
      expect(await refused("trino")).toEqual([]);
   });

   it.each(NATIVE_TYPE_DIALECTS.filter((name) => name !== "standardsql"))(
      "%s: the field names of a record type are quoted, or none is written",
      async (name) => {
         const dialect = getDialect(name);
         for (const field of HOSTILE) {
            for (const type of recordTypes(field)) {
               const sql = await sqlOfCast(name, `r::${type}`).catch(() => "");
               const unquoted = sql
                  .replaceAll(dialect.sqlQuoteIdentifier(field), "")
                  .replaceAll(dialect.sqlLiteralString(field), "");
               expect([type, unquoted]).toEqual([
                  type,
                  expect.not.stringContaining("any text"),
               ]);
            }
         }
      },
   );

   it("on every dialect Malloy registers", async () => {
      const registry = path.join(
         path.dirname(require.resolve("@malloydata/malloy")),
         "dialect/dialect_map.js",
      );
      const { getDialects } = (await import(registry)) as {
         getDialects: () => { name: string }[];
      };
      const registered = getDialects();
      // The registry Malloy's public getDialect reads, not a second copy.
      expect(registered).toContain(getDialect("duckdb") as never);
      expect(registered.map(({ name }) => name).sort()).toEqual(
         [...NATIVE_TYPE_DIALECTS].sort(),
      );
   });

   it("in every file that compiles Malloy, so in every thread that does", () => {
      const src = path.resolve(__dirname, "../..");
      const compiles =
         /new (Malloy\.)?(Single\w*)?Runtime\(|\bMalloy\.compile\(/;
      const files = fs
         .readdirSync(src, { recursive: true, encoding: "utf8" })
         .map((file) => file.replaceAll("\\", "/"))
         .filter(
            (file) =>
               file.endsWith(".ts") &&
               !file.endsWith(".spec.ts") &&
               !file.startsWith("test_helpers/") &&
               compiles.test(fs.readFileSync(path.join(src, file), "utf8")),
         );
      expect(files).toContain("service/package/load/package_load_worker.ts");
      expect(files).toContain("service/package/load/run_binding_check.ts");
      expect(
         files.filter(
            (file) =>
               !/^import "[./\w]+\/native_type_names";$/m.test(
                  fs.readFileSync(path.join(src, file), "utf8"),
               ),
         ),
      ).toEqual([]);
   });
});
