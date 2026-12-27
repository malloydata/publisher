// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { modelColumns } from "../../test_helpers/model_columns";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { type Connection, Runtime } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { recordConnectionType } from "../connections/connection_type";
import {
   describeOutputTypes,
   describesOutput,
} from "../extracts/describe_extract";
import { upstreamTableKey } from "../materialization/domain/upstream_schemas";
import { Capture, type NativeTypeReader } from "./capture";
import { judge as judgeBy } from "./judge";
import {
   type InputName,
   nativeTypes,
   type Reading,
   readInputs,
   typesBefore031,
} from "./read_inputs";
import { foundBy } from "./observations";

/** Over a contract that this release captured. */
const judge = (
   ...args: [
      Parameters<typeof judgeBy>[0],
      Parameters<typeof judgeBy>[1],
      Parameters<typeof judgeBy>[2],
   ]
) => judgeBy(...args, { publisher: "0.31.0" });

const ORDERS: InputName = {
   connectionName: "db",
   kind: "table",
   asked: "orders",
};
const TEXT: InputName = { ...ORDERS, kind: "sql", asked: "SELECT 1 AS one" };
const COLUMNS = [{ name: "id", nativeType: "INTEGER" }];
const ABSENT = "Catalog Error: Table with name orders does not exist!";

type Tables = Awaited<ReturnType<NativeTypeReader["tables"]>>[string];
type Output = Awaited<ReturnType<NativeTypeReader["output"]>>;
type Reader = Parameters<typeof readInputs>[0];

/** Answers each read of `orders`, or of the text, with the next of `answers`. */
function answering(answers: {
   tables?: Tables[];
   output?: Output[];
   schema?: Reading;
}) {
   const asked: number[] = [];
   const types: Reader = {
      tables: async (tables) => {
         if (tables.length > 0) asked.push(tables.length);
         return Object.fromEntries(
            tables.map((t) => [upstreamTableKey(t), answers.tables!.shift()!]),
         );
      },
      output: async () => answers.output!.shift()!,
      schema: async () => answers.schema ?? { notFinished: "no answer" },
   };
   return { types, asked };
}
const failed = (detail: string): Tables => ({
   unread: "catalog_query_failed",
   detail,
});

describe("typesBefore031", () => {
   const none = async (): Promise<never> => {
      throw new Error("described a text");
   };
   const tables = (names: string[]) =>
      names.map((table) => ({ connectionName: "db", table }));

   it("reads DuckDB's tables, files and gone tables as 0.30.x did", async () => {
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "before-031-"));
      const db = new DuckDBConnection("db", path.join(dir, "db.duckdb"));
      try {
         const file = `'${path.join(dir, "f.parquet").replace(/'/g, "''")}'`;
         await db.runSQL("CREATE TABLE t (id INT, amount DECIMAL(12,2))");
         await db.runSQL(`COPY t TO ${file} (FORMAT PARQUET)`);
         const asked = tables(["t", file, "gone"]);
         const read = await typesBefore031(async () => db, none).tables(asked);
         const columns = [
            { name: "id", nativeType: "INTEGER" },
            { name: "amount", nativeType: "DECIMAL(12,2)" },
         ];
         expect(asked.map((t) => read[upstreamTableKey(t)])).toMatchObject([
            { columns },
            { columns },
            // Not a failed read, so a capture ends.
            { unread: "not_found" },
         ]);
      } finally {
         await db.close();
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });

   it("gives a BigQuery wildcard no columns: it asks the catalog, which lists none", async () => {
      const bigquery = {
         name: "db",
         dialectName: "standardsql",
         getDigest: () => "d",
         runSQL: async () => ({ rows: [], totalRows: 0 }),
      } as unknown as Connection;
      const [table] = tables(["p.d.events_*"]);
      const read = await typesBefore031(async () => bigquery, none).tables([
         table,
      ]);
      expect(read[upstreamTableKey(table)]).toEqual({ unread: "not_found" });
   });
});

describe("readInputs", () => {
   it("answers in the order asked, with one read of all the tables", async () => {
      const { types, asked } = answering({
         tables: [{ columns: COLUMNS }, { columns: [] }],
         output: [{ columns: COLUMNS }, { unsupported: true }],
      });
      expect(
         await readInputs(types, [
            TEXT,
            ORDERS,
            { ...ORDERS, asked: "b" },
            TEXT,
         ]),
      ).toEqual([
         { columns: COLUMNS },
         { columns: COLUMNS },
         { columns: [] },
         { notFinished: "no answer" },
      ]);
      expect(asked).toEqual([2]);
   });

   it("knows nothing of a table whose read failed for another reason", async () => {
      for (const reading of [
         failed("something new"),
         failed("remaining connection slots are reserved"),
         { unread: "connection_failed", detail: ABSENT },
      ] satisfies Tables[]) {
         const { types } = answering({ tables: [reading] });
         const [read] = await readInputs(types, [ORDERS]);
         expect(read).toHaveProperty("notFinished");
      }
   });

   it("reads the schema of a table that no catalog lists, and of no other", async () => {
      const read = async (reading: Tables, schema: Reading) => {
         const { types } = answering({ tables: [reading, reading], schema });
         return (await readInputs(types, [ORDERS]))[0];
      };
      const columns = { columns: [{ name: "id", type: "number" }] };
      const late = { notFinished: "late" };
      for (const unread of ["ambiguous", "unparseable"] as const) {
         for (const schema of [columns, late, { gone: true } as const]) {
            expect(await read({ unread }, schema)).toEqual(schema);
         }
      }
      expect(await read({ unread: "not_found" }, columns)).toEqual({
         ...columns,
         notInCatalog: true,
      });
      expect(await read({ unread: "not_found" }, { gone: true })).toEqual({
         gone: true,
      });
      // The catalog did answer.
      expect(await read({ unread: "not_found" }, late)).toEqual({
         ...late,
         listed: null,
      });
      const refused = { ...failed("no"), refused: true } as Tables;
      expect(await read(refused, columns)).toEqual({
         ...columns,
         refused: "no",
      });
      expect(await read(refused, late)).toEqual(late);
      expect(await read(failed("no"), columns)).toEqual({ notFinished: "no" });
   });

   it("reads the schema too where the catalog does not tell how a column stands", async () => {
      const read = async (columns: InputName["columns"], schema: Reading) => {
         const reading = { columns: COLUMNS, dialect: "standardsql" };
         const { types } = answering({ tables: [reading], schema });
         return (await readInputs(types, [{ ...ORDERS, columns }]))[0];
      };
      const id = { name: "id", type: "number" };
      const hidden = { name: "hidden", type: "string" };
      const schema = { columns: [id, hidden] };
      const both = { columns: [{ ...id, ...COLUMNS[0] }, hidden] };
      const { nativeType } = COLUMNS[0];
      for (const needed of [
         [{ name: "id", nativeType }, { name: "hidden" }],
         [{ name: "id" }],
         [{ name: "id", nativeType }, { name: "id" }],
      ]) {
         expect(await read(needed, schema)).toEqual(both);
      }
      // Of one that Malloy lacks too, its types say that it did read.
      expect(await read([{ name: "hidden" }], { columns: [id] })).toEqual({
         columns: [{ ...id, ...COLUMNS[0] }],
      });
      expect(await read([{ name: "id" }], { notFinished: "late" })).toEqual({
         notFinished: "late",
         listed: COLUMNS,
      });
      for (const needed of [undefined, [{ name: "ID", nativeType }]]) {
         expect(await read(needed, schema)).toEqual({ columns: COLUMNS });
      }
   });

   it("finds a text gone when its describe says that it no longer holds", async () => {
      const wrong = {
         failed:
            'Binder Error: Referenced column "a" not found in FROM clause!',
      };
      const { types } = answering({ output: [wrong] });
      expect(await readInputs(types, [TEXT])).toEqual([
         { gone: true, detail: wrong.failed },
      ]);
   });
});

describe("nativeTypes", () => {
   let duckdb: DuckDBConnection;
   let dir: string;
   beforeAll(async () => {
      // A file, for all connections to `:memory:` in one process share a database.
      dir = fs.mkdtempSync(path.join(os.tmpdir(), "native-types-"));
      duckdb = new DuckDBConnection("db", path.join(dir, "db.duckdb"));
      await duckdb.runSQL(
         "CREATE TABLE orders (id INTEGER, paid DECIMAL(9,2))",
      );
   });
   afterAll(async () => {
      await duckdb.close();
      fs.rmSync(dir, { recursive: true, force: true });
   });

   it("reads a table and a text that DuckDB describes, and finds one gone", async () => {
      const types = nativeTypes(async () => duckdb, describeOutputTypes);
      expect(
         await readInputs(types, [
            ORDERS,
            { ...TEXT, asked: "SELECT sum(id) AS n FROM orders" },
            { ...ORDERS, asked: "nothing" },
         ]),
      ).toEqual([
         {
            columns: [
               { name: "id", nativeType: "INTEGER" },
               { name: "paid", nativeType: "DECIMAL(9,2)" },
            ],
         },
         { columns: [{ name: "n", nativeType: "HUGEINT" }] },
         { gone: true, detail: expect.stringContaining("nothing") },
      ]);
   });

   it("reads what a capture read, so the judge binds it", async () => {
      await duckdb.runSQL(
         `CREATE TABLE moods (id INTEGER, mood ENUM('it''s', 'b'), tags VARCHAR[])`,
      );
      const types = nativeTypes(async () => duckdb, describeOutputTypes);
      const capture = new Capture(async () => duckdb);
      const model = await new Runtime({
         urlReader: { readURL: async () => "" },
         connections: capture.source.connections,
      })
         .loadModel("source: moods is db.table('moods')")
         .getModel();
      const { inputs, missing } = await capture.finish(
         await modelColumns([model._modelDef]),
         types,
      );
      expect(missing).toEqual([]);
      const [input] = inputs;
      expect(input.columns.map((c) => c.nativeType ?? c.nativeText)).toEqual([
         "INTEGER",
         "ENUM('it''s', 'b')",
         "VARCHAR[]",
      ]);
      const state = async () => {
         const [read] = await readInputs(types, [
            { ...ORDERS, asked: input.handle },
         ]);
         const seen = {
            connectionIdentity: "a",
            readerVersion: 1,
            checkedAt: new Date(0),
            ...("columns" in read ? foundBy(read) : {}),
         };
         const now = { identity: "a", dialect: "duckdb", readerVersion: 1 };
         return judge(input, seen, now).state;
      };
      expect(await state()).toBe("bound");
      await duckdb.runSQL(
         "ALTER TABLE moods ALTER tags TYPE INTEGER[] USING NULL",
      );
      expect(await state()).toBe("broken");
   });

   it("binds a file that nothing describes by Malloy's types", async () => {
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "read-inputs-"));
      // Forward slashes: a backslash in a Malloy string is an escape.
      const asked = path.join(dir, "rows.csv").replaceAll("\\", "/");
      try {
         fs.writeFileSync(asked, "id,day\n1,2026-01-01\n");
         const types = nativeTypes(
            async () => duckdb,
            async () => ({ unsupported: true }),
         );
         const capture = new Capture(async () => duckdb);
         const model = await new Runtime({
            urlReader: { readURL: async () => "" },
            connections: capture.source.connections,
         })
            .loadModel(`source: f is db.table('${asked}')`)
            .getModel();
         const { inputs, missing } = await capture.finish(
            await modelColumns([model._modelDef]),
            types,
         );
         expect(missing).toEqual([]);
         const read = () =>
            readInputs(types, [{ ...ORDERS, asked: inputs[0].handle }]);
         const state = async () => {
            const [reading] = await read();
            const seen = {
               connectionIdentity: "a",
               readerVersion: 1,
               checkedAt: new Date(0),
               ...("columns" in reading ? foundBy(reading) : {}),
            };
            const now = { identity: "a", dialect: "duckdb", readerVersion: 1 };
            return judge(inputs[0], seen, now).state;
         };
         expect(await read()).toEqual([
            {
               columns: [
                  { name: "id", type: "number", numberKind: "bigint" },
                  { name: "day", type: "date" },
               ],
            },
         ]);
         expect(await state()).toBe("bound");
         fs.writeFileSync(asked, "id,day\n1,no day\n");
         expect(await state()).toBe("broken");
      } finally {
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });

   it("reads a schema on Snowflake only for an input that may start a warehouse", async () => {
      const read: string[] = [];
      const snowflake = {
         dialectName: "snowflake",
         uncachedSqlRead: () => {},
         uncachedSchemaRead: async ({ table }: { table: string }) => {
            read.push(table);
            const fields = [{ name: "ID", type: "string" }];
            return { schemas: { table: { fields } }, errors: {} };
         },
      } as unknown as Connection;
      const types = {
         ...nativeTypes(async () => snowflake, describeOutputTypes),
         tables: async (tables: Parameters<Reader["tables"]>[0]) =>
            Object.fromEntries(
               tables.map((t) => [
                  upstreamTableKey(t),
                  { unread: t.table === "gone" ? "not_found" : "ambiguous" },
               ]),
            ) as Awaited<ReturnType<Reader["tables"]>>,
      };
      const input = { ...ORDERS, connectionName: "sf" };
      expect(
         await readInputs(types, [
            { ...input, asked: "waited", mayWakeCompute: true },
            { ...input, asked: "aged" },
            { ...input, asked: "gone" },
         ]),
      ).toEqual([
         { columns: [{ name: "ID", type: "string" }] },
         { notFinished: expect.stringContaining("can start a warehouse") },
         {
            notFinished: expect.stringContaining("can start a warehouse"),
            listed: null,
         },
      ]);
      expect(read).toEqual(["waited"]);
   });

   it("says without a connection whether its texts can be described", () => {
      expect(describesOutput("postgres", "postgres")).toBe(true);
      expect(describesOutput("publisher", "postgres")).toBe(false);
      expect(describesOutput("other", "constructor")).toBe(false);
   });

   it("asks the catalog for a table where nothing can be described, and not for a file", async () => {
      const types = nativeTypes(
         async () => duckdb,
         async () => ({ unsupported: true }),
      );
      const read = await readInputs(
         types,
         ["orders", "nothing", "orders.csv"].map((asked) => ({
            ...ORDERS,
            asked,
         })),
      );
      expect(read.map((r) => Object.keys(r)[0])).toEqual([
         "columns",
         "gone",
         "gone",
      ]);
   });

   it("lists BigQuery's tables in one statement, and describes a wildcard", async () => {
      const sent: string[] = [];
      const bigquery = {
         name: "bq",
         dialectName: "standardsql",
         runSQL: async (sql: string) => {
            sent.push(sql);
            const rows = ["a", "b"].map((table_name) => ({
               table_name,
               column_name: "id",
               data_type: "INT64",
            }));
            return { rows, totalRows: rows.length };
         },
      } as unknown as Connection;
      const described: string[] = [];
      const types = nativeTypes(
         async () => bigquery,
         async (_, sql) => {
            described.push(sql);
            return { columns: [{ name: "id", nativeType: "INT64" }] };
         },
      );
      const read = await readInputs(
         types,
         ["p.d.a", "p.d.b", "`p.d.events_*`"].map((asked) => ({
            connectionName: "bq",
            kind: "table",
            asked,
         })),
      );
      const id = { name: "id", nativeType: "INT64" };
      expect(read).toEqual([
         { columns: [id] },
         { columns: [id] },
         { columns: [id] },
      ]);
      expect(sent).toHaveLength(1);
      expect(described).toEqual(["SELECT * FROM `p.d.events_*`"]);
   });

   it("does not take a catalog closed to the login for a table that is gone", async () => {
      const denied = Object.assign(
         new Error("Access Denied: Table p:d.INFORMATION_SCHEMA.COLUMNS"),
         { code: 403, errors: [{ reason: "accessDenied" }] },
      );
      let table = "Access Denied: Table p:d.t: no bigquery.tables.get";
      const bigquery = {
         name: "bq",
         dialectName: "standardsql",
         runSQL: () => Promise.reject(denied),
         uncachedSqlRead: () => {},
         uncachedSchemaRead: async () => ({ schemas: {}, errors: { table } }),
      } as unknown as Connection;
      const types = nativeTypes(async () => bigquery, describeOutputTypes);
      const input = { ...ORDERS, connectionName: "bq", asked: "p.d.t" };
      expect(await readInputs(types, [input])).toEqual([
         { notFinished: table },
      ]);
      table = "Not found: Table p:d.t";
      expect(await readInputs(types, [input])).toEqual([
         { gone: true, detail: table },
      ]);
   });

   it("says why a connection that does not open read nothing, with no secret", async () => {
      const types = nativeTypes(async () => {
         // Words that would say "gone" of a file that a statement reads.
         throw new Error(
            'no answer from postgres://u:hunter2@h/d: Cannot open file "w.duckdb": No such file or directory',
         );
      }, describeOutputTypes);
      const read = await readInputs(types, [ORDERS, TEXT]);
      expect(read.map((r) => Object.keys(r))).toEqual([
         ["notFinished"],
         ["notFinished"],
      ]);
      expect(JSON.stringify(read)).toContain("no answer");
      expect(JSON.stringify(read)).not.toContain("hunter2");
   });
});

describe("a managed connection's types", () => {
   it("are described of its own schemas alone, by the names that it has", async () => {
      const lake = recordConnectionType(
         { name: "lake", dialectName: "duckdb" } as Connection,
         "ducklake",
         { managed: true, schemas: new Set(["main"]) },
      );
      const sent: string[] = [];
      const { output } = nativeTypes(
         async () => lake,
         async (_, sql) => {
            sent.push(sql);
            return { columns: COLUMNS };
         },
         true,
      );
      const read = await output("lake", "SELECT id FROM store.main.t");
      expect(read).toMatchObject({ columns: COLUMNS });
      for (const refused of ["store.crm.t", "crm.t", "duckdb_tables()"]) {
         expect(
            await output("lake", `SELECT * FROM ${refused}`),
         ).toHaveProperty("failed");
      }
      expect(sent).toEqual([`SELECT id FROM "lake"."main"."t"`]);
   });
});
