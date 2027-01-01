// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { modelColumns } from "../../test_helpers/model_columns";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   type Connection,
   type InfoConnection,
   Runtime,
   type TableSourceDef,
} from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { canonicalJson } from "../address/digest";
import { recordConnectionType } from "../connections/connection_type";
import { backgroundWorkInFlight } from "../core/background_work";
import { describeOutputTypes } from "../extracts/describe_extract";
import {
   type UpstreamSchemaReadings,
   type UpstreamTable,
   upstreamTableKey,
} from "../materialization/domain/upstream_schemas";
import { readUpstreamSchemas } from "../materialization/run/upstream_schema_read";
import {
   Capture,
   contractFrom,
   contractText,
   type NativeTypeReader,
} from "./capture";
import {
   CONTRACT_FORMAT_VERSION,
   decodeContract,
   type VersionContract,
} from "./contract";
import { heldByContract } from "./contract_config";
import { inputTypeChanges } from "./input_type_changes";
import { ContractSchemas } from "./contract_schemas";
import { SchemaSource } from "./schema_source";

// A database of this file's own: connections to `:memory:` in one process share one
// unless their working directories differ.
const directory = fs.mkdtempSync(path.join(os.tmpdir(), "capture-spec-"));
const inMemory = () => new DuckDBConnection("duckdb", ":memory:", directory);

let connection: DuckDBConnection;
beforeAll(async () => {
   connection = inMemory();
   await connection.runSQL(
      "CREATE OR REPLACE TABLE t (id INT, amount DECIMAL(12,2), tags VARCHAR[], secret VARCHAR)",
   );
});
afterAll(async () => {
   await connection.close();
   fs.rmSync(directory, { recursive: true, force: true });
});

const typesOf = (on: Connection): NativeTypeReader => ({
   tables: (tables) =>
      readUpstreamSchemas({
         tables,
         connection: async () => on,
         refresh: true,
         keepLastOnFailure: false,
      }),
   output: (_name, sql) => describeOutputTypes(on, sql),
});

const modelOver = (source: SchemaSource, malloy: string) =>
   new Runtime({
      urlReader: { readURL: async () => "" },
      connections: source.connections,
   }).loadModel(malloy);

/** One capture of `malloy`, a compile that fails included. */
async function capture(
   malloy: string,
   on: Connection = connection,
   file?: VersionContract,
) {
   const captured = new Capture(async () => on, file);
   let failed: unknown;
   const model = await modelOver(captured.source, malloy)
      .getModel()
      .catch((error) => void (failed = error));
   const finish = async (
      types: Partial<NativeTypeReader> = {},
      planTables?: UpstreamTable[],
      needsTypes = true,
   ) =>
      captured.finish(
         await modelColumns(model ? [model._modelDef] : []),
         { ...typesOf(on), ...types },
         planTables,
         needsTypes,
      );
   return { captured, model, failed, finish };
}

/** The test's connection, with `changed` in place of its own schema reads. */
const withSchemas = (changed: Partial<InfoConnection>): Connection =>
   new Proxy(connection as Connection, {
      get: (target, key) => {
         const own = (changed as Record<PropertyKey, unknown>)[key];
         if (own !== undefined) return own;
         const value = Reflect.get(target, key);
         return typeof value === "function" ? value.bind(target) : value;
      },
   });

/** The test's connection, each table's schema changed by `change`, given how many reads came before. */
const withTables = (change: (schema: TableSourceDef, nth: number) => void) => {
   let reads = 0;
   const on = withSchemas({
      fetchSchemaForTables: async (tables, options) => {
         const nth = reads++;
         const read = structuredClone(
            await connection.fetchSchemaForTables(tables, options),
         );
         for (const s of Object.values(read.schemas)) change(s, nth);
         return read;
      },
   });
   return { on, reads: () => reads };
};

const contractOf = (inputs: VersionContract["inputs"]): VersionContract =>
   decodeContract({
      formatVersion: CONTRACT_FORMAT_VERSION,
      capturedAt: "",
      inputs,
   });

const SOURCE = "source: s is duckdb.table('t') extend { except: secret }\n";

describe("Capture", () => {
   it("answers every compile, the first too, from the stored schema", async () => {
      // What a contract does not hold reaches no compile.
      const { on, reads } = withTables((s) =>
         Object.assign(s, { notStored: true }),
      );
      const captured = new Capture(async () => on);
      const seen = async () => {
         const model = await modelOver(captured.source, SOURCE).getModel();
         // The compile's own name for the text is new each time.
         return JSON.stringify(model._modelDef.contents.s).replace(
            /loadModel\/[0-9a-f-]+/g,
            "",
         );
      };
      const first = await seen();
      expect(first).not.toContain("notStored");
      expect(await seen()).toBe(first);
      expect(reads()).toBe(1);
   });

   it("gives compiles that ask at once the same answer", async () => {
      const { on, reads } = withTables((s, nth) => {
         s.fields = [{ type: "string", name: `read_${nth}` }];
      });
      const { source } = new Capture(async () => on);
      const handed = await source.connections.lookupConnection("duckdb");
      const [a, b] = await Promise.all(
         [1, 2].map(() => handed.fetchSchemaForTables({ k: "t" }, {})),
      );
      expect(reads()).toBe(2);
      expect(a.schemas.k.fields).toEqual(b.schemas.k.fields);
   });

   it("captures tables and SQL outputs with the database's types", async () => {
      const { finish } = await capture(
         `${SOURCE}source: q is duckdb.sql("SELECT 1::DECIMAL(9,3) AS price")`,
      );
      const { inputs, missing } = await finish();
      expect(missing).toEqual([]);
      expect(
         inputs.map((i) => [
            i.kind,
            i.columns.map((c) => [c.name, c.nativeType]),
         ]),
      ).toEqual([
         ["sql", [["price", "DECIMAL(9,3)"]]],
         [
            "table",
            [
               ["id", "INTEGER"],
               ["amount", "DECIMAL(12,2)"],
               ["tags", "VARCHAR[]"],
            ],
         ],
      ]);
   });

   it("gives a contract from which the same compile makes the same SQL", async () => {
      const malloy = `${SOURCE}
         source: q is duckdb.sql("SELECT 1 AS one")
         query: a is s -> { group_by: tags.each; aggregate: x is amount.sum() }
         query: b is q -> { select: one }`;
      const { captured, finish } = await capture(malloy);
      const { inputs } = await finish();
      const fromContract = new SchemaSource(
         async () => connection,
         heldByContract(contractOf(inputs)),
         "error",
      );
      for (const query of ["a", "b"]) {
         const sql = (source: SchemaSource) =>
            modelOver(source, malloy).loadQueryByName(query).getSQL();
         expect(await sql(fromContract)).toBe(await sql(captured.source));
      }
   });

   it("gives equal bytes for equal tables, in whatever order they are asked for", async () => {
      const parts = [
         SOURCE,
         'source: q is duckdb.sql("SELECT 1 AS one")\n',
         'source: p is duckdb.sql("SELECT 2 AS two")\n',
      ];
      const bytes = async (malloy: string) =>
         JSON.stringify((await (await capture(malloy)).finish()).inputs);
      expect(await bytes(parts.join(""))).toBe(
         await bytes([...parts].reverse().join("")),
      );
   });

   it("answers nothing new once it is finished", async () => {
      const { captured, finish } = await capture(SOURCE);
      await finish();
      await modelOver(captured.source, SOURCE).getModel();
      const more = 'source: q is duckdb.sql("SELECT 1 AS one")';
      await expect(modelOver(captured.source, more).getModel()).rejects.toThrow(
         "capture is finished",
      );
   });
});

describe("a type that Publisher cannot name", () => {
   const TEXT = "3 weird types";

   it("is compared as text only", async () => {
      const { on } = withTables((s) => {
         s.fields[0] = { type: "sql native", name: "id", rawType: TEXT };
      });
      const malloy = `${SOURCE}
         query: q is s -> { group_by: id; aggregate: n is count()
            nest: inside is { select: id, amount } }
         query: raw is s -> { select: * }`;
      const { captured, model, failed, finish } = await capture(malloy, on);
      expect(failed).toBeUndefined();
      expect(JSON.stringify(model?._modelDef)).not.toContain("weird");
      for (const query of ["q", "raw"]) {
         const sql = await modelOver(captured.source, malloy)
            .loadQueryByName(query)
            .getSQL();
         expect(sql).toContain("id");
      }
      const { inputs, missing } = await finish({
         tables: async (tables) => {
            const read = await typesOf(connection).tables(tables);
            for (const reading of Object.values(read)) {
               if ("columns" in reading) reading.columns[0].nativeType = TEXT;
            }
            return read;
         },
      });
      expect(missing).toEqual([]);
      expect(inputs[0].columns[0]).toEqual({
         name: "id",
         type: "sql native",
         nativeText: TEXT,
      });
      // It is no hole: the contract holds the table.
      expect(contractOf(inputs).inputs).toHaveLength(1);
   });

   it("is taken out of a list and a record too", async () => {
      const on = withSchemas({
         fetchSchemaForSQLStruct: async (sentence, options) => {
            const read = await connection.fetchSchemaForSQLStruct(
               sentence,
               options,
            );
            return JSON.parse(
               JSON.stringify(read).replaceAll(
                  '"type":"string"',
                  `"type":"sql native","rawType":${JSON.stringify(TEXT)}`,
               ),
            );
         },
      });
      const { model, failed, finish } = await capture(
         `source: q is duckdb.sql("SELECT ['a'] AS l, {'m': 'a'} AS r")`,
         on,
      );
      expect(failed).toBeUndefined();
      expect(JSON.stringify(model?._modelDef)).not.toContain("weird");
      // With no describe, Malloy's types are what is watched.
      const { inputs } = await finish({
         output: async () => ({ unsupported: true }),
      });
      expect(inputs[0].columns).toEqual([
         { name: "l", type: "array" },
         { name: "r", type: "record" },
      ]);
   });
});

describe("a capture that is not whole", () => {
   it("names a table and a SQL text that the database refuses", async () => {
      const gone = await capture("source: g is duckdb.table('gone')");
      const { inputs, missing } = await gone.finish();
      expect(inputs).toEqual([]);
      expect(missing).toMatchObject([
         {
            kind: "table",
            asked: "gone",
            lacks: "schema",
            reason: "table_unreadable",
         },
      ]);
      const bad = await capture('source: g is duckdb.sql("SELECT nope")');
      expect((await bad.finish()).missing).toMatchObject([
         { kind: "sql", asked: "SELECT nope", reason: "sql_refused" },
      ]);
   });

   it("names a table whose read threw", async () => {
      const on = withSchemas({
         fetchSchemaForTables: async () => {
            throw new Error("no session free");
         },
      });
      const { finish } = await capture(SOURCE, on);
      expect((await finish()).missing).toMatchObject([
         { reason: "table_unreadable", detail: "no session free" },
      ]);
   });

   it("says of one whose database was not reached that its read did not finish", async () => {
      const refused = "connect ECONNREFUSED 127.0.0.1:1";
      const answer = (keys: string[]) =>
         Object.fromEntries(keys.map((key) => [key, refused]));
      const on = withSchemas({
         fetchSchemaForTables: async (tables) => ({
            schemas: {},
            errors: answer(Object.keys(tables)),
         }),
         fetchSchemaForSQLStruct: async () => ({ error: refused }),
      } as Partial<InfoConnection>);
      for (const source of [
         SOURCE,
         'source: q is duckdb.sql("SELECT 1 AS a")',
      ]) {
         const { finish } = await capture(source, on);
         expect((await finish()).missing).toMatchObject([
            { reason: "not_finished", detail: refused },
         ]);
      }
   });

   it("names a table whose column types were not read now", async () => {
      const { finish } = await capture(SOURCE);
      const key = upstreamTableKey({ connectionName: "duckdb", table: "t" });
      const reasons = async (
         readings: Awaited<ReturnType<NativeTypeReader["tables"]>>,
      ) =>
         (await finish({ tables: async () => readings })).missing.map(
            (m) => m.reason,
         );
      expect(await reasons({ [key]: { unread: "timed_out" } })).toEqual([
         "not_finished",
      ]);
      const failed = { unread: "catalog_query_failed" as const };
      expect(await reasons({ [key]: failed })).toEqual(["not_finished"]);
      expect(await reasons({})).toEqual(["not_finished"]);
   });

   it("needs no type of a column that nothing watches", async () => {
      const { finish } = await capture(SOURCE);
      const { inputs, missing } = await finish({
         tables: async (tables) => {
            const read = await typesOf(connection).tables(tables);
            for (const reading of Object.values(read)) {
               if (!("columns" in reading)) continue;
               reading.columns = reading.columns.filter(
                  (c) => c.name !== "secret",
               );
            }
            return read;
         },
      });
      expect(missing).toEqual([]);
      expect(inputs[0].columns.map((c) => c.name)).not.toContain("secret");
   });

   it("keeps Malloy's type of a column that Malloy adds to a BigQuery table", async () => {
      const added = [
         { type: "string", name: "_TABLE_SUFFIX" },
         { type: "timestamp", name: "_PARTITIONTIME" },
         { type: "date", name: "_PARTITIONDATE" },
      ] as const;
      const on = (dialect: string) =>
         withTables((s) => {
            s.dialect = dialect;
            s.fields.push(...added);
         }).on;
      const all = "source: s is duckdb.table('t')";
      const { inputs, missing } = await (
         await capture(all, on("standardsql"))
      ).finish(typesOf(connection));
      expect(missing).toEqual([]);
      expect(inputs[0].columns.slice(-3)).toEqual(
         added.map(({ name, type }) => ({ name, type })),
      );
   });

   it("keeps Malloy's type of a column that the catalog hides, and refuses a text whose describe lacks one", async () => {
      const id = [{ name: "id", nativeType: "INTEGER" }];
      const table = await capture("source: s is duckdb.table('t')");
      const key = upstreamTableKey({ connectionName: "duckdb", table: "t" });
      const { inputs, missing } = await table.finish({
         tables: async () => ({ [key]: { columns: id } }),
      });
      expect(missing).toEqual([]);
      const [listed, ...hidden] = inputs[0].columns;
      expect(listed).toMatchObject(id[0]);
      expect(hidden.length).toBeGreaterThan(0);
      for (const column of hidden) {
         expect(column).not.toHaveProperty("nativeType");
      }
      const text = await capture(
         'source: q is duckdb.sql("SELECT 1 AS id, 2 AS two")',
      );
      const lacking = await text.finish({
         output: async () => ({ columns: id }),
      });
      expect(lacking.missing).toMatchObject([
         { reason: "sql_refused", unnamed: [{ position: 2, readAs: "two" }] },
      ]);
      // Its source answers, and no check is to miss the other column.
      expect(lacking.inputs[0].columns).toMatchObject(id);
      expect(lacking.inputs[0].columns).toHaveLength(1);
   });

   it("tells two columns of one name apart as the model does", async () => {
      const sql = "SELECT a.*, b.* FROM t a JOIN t b USING (id)";
      const { finish } = await capture(`source: q is duckdb.sql("${sql}")`);
      const { inputs, missing } = await finish();
      expect(missing).toEqual([]);
      const names = inputs[0].columns.map((c) => c.name);
      expect(names).toContain("id_1");
      expect(inputs[0].columns.every((c) => c.nativeType)).toBe(true);
      const read = await describeOutputTypes(connection, sql);
      expect("columns" in read && read.columns.map((c) => c.name)).toEqual(
         names,
      );
   });

   it("needs a name for each output column of a new version, and of no older one", async () => {
      const q = 'source: q is duckdb.sql("SELECT 1 AS id")';
      const output = async () => ({
         columns: [{ name: "id", nativeType: "INTEGER" }],
         unnamed: [2, 3],
      });
      const types = { tables: async () => ({}), output };
      const older = await (await capture(q)).finish(types, [], false);
      expect(older.missing).toEqual([]);
      expect(older.inputs[0].columns.map((c) => c.name)).toEqual(["id"]);
      const newer = await (await capture(q)).finish(types);
      expect(newer.missing).toMatchObject([
         {
            reason: "sql_refused",
            unnamed: [{ position: 2 }, { position: 3 }],
         },
      ]);
   });

   it("writes no weaker contract when a describe fails for now", async () => {
      const { finish } = await capture(
         'source: q is duckdb.sql("SELECT 1 AS one")',
      );
      const failed = await finish({
         output: async () => ({ failed: "timed out" }),
      });
      expect(failed.missing).toMatchObject([
         { reason: "not_finished", detail: "timed out" },
      ]);
      const none = await finish({
         output: async () => ({ unsupported: true }),
      });
      expect(none.missing).toEqual([]);
      expect(none.inputs[0].columns).toEqual([
         { name: "one", type: "number", numberKind: "integer" },
      ]);
   });

   it("names the grant to give for a table that the database may hide", async () => {
      const detailOf = async (dialectName: string, refused: string) => {
         const on = withSchemas({
            dialectName,
            fetchSchemaForTables: async (tables) => ({
               schemas: {},
               errors: Object.fromEntries(
                  Object.keys(tables).map((key) => [key, refused]),
               ),
            }),
         } as Partial<InfoConnection>);
         const { finish } = await capture(SOURCE, on);
         const [{ asked, reason, detail }] = (await finish()).missing;
         expect([asked, reason]).toEqual(["t", "table_unreadable"]);
         return detail;
      };
      expect(
         await detailOf("standardsql", "Access Denied: Table p:d.t: no"),
      ).toEndWith(
         "grant the connection's login bigquery.tables.get (as roles/bigquery.dataViewer has) on t.",
      );
      expect(await detailOf("postgres", "permission denied for t")).toEndWith(
         "grant the connection's login SELECT on t.",
      );
      // A file has no such right, and its link no place here.
      const file = "permission denied: https://h/f?X-Amz-Signature=SEAL";
      const detail = await detailOf("duckdb", file);
      expect(detail).toStartWith("permission denied");
      expect(detail).not.toMatch(/grant|SEAL/);
      expect(await detailOf("duckdb", "timed out")).toBe("timed out");
   });

   it("keeps Malloy's types of a table that no catalog lists, or none that the login may read", async () => {
      const { finish } = await capture(SOURCE);
      const key = upstreamTableKey({ connectionName: "duckdb", table: "t" });
      for (const reading of [
         { unread: "unparseable" },
         { unread: "ambiguous" },
         { unread: "not_found" },
         { unread: "catalog_query_failed", refused: true },
      ] as const) {
         const { inputs, missing } = await finish({
            tables: async () => ({ [key]: reading }),
         });
         expect(missing).toEqual([]);
         expect(inputs[0].columns).toContainEqual({
            name: "id",
            type: "number",
            numberKind: "integer",
         });
      }
   });

   it("counts a table that is still being read", async () => {
      const on = withSchemas({
         fetchSchemaForTables: () => new Promise(() => {}),
      });
      const captured = new Capture(async () => on);
      const handed =
         await captured.source.connections.lookupConnection("duckdb");
      void handed.fetchSchemaForTables({ k: "t" }, {});
      const { missing } = await captured.finish([], typesOf(connection));
      expect(missing).toMatchObject([{ asked: "t", reason: "not_finished" }]);
   });
});

/**
 * The proof of the watched columns: dropping a column that is not watched
 * changes the answer of no query. Run again at each Malloy update.
 */
describe("a contract's text", () => {
   const release = { publisher: "0.31.0" };

   it("reads back as what was captured, and is the same for equal tables", async () => {
      const text = async () => {
         const result = await (await capture(SOURCE)).finish();
         return { result, text: contractText(result, release) };
      };
      const first = await text();
      expect(decodeContract(JSON.parse(first.text))).toEqual({
         formatVersion: CONTRACT_FORMAT_VERSION,
         capturedAt: "",
         capturedBy: release,
         inputs: first.result.inputs,
         connections: [{ name: "duckdb", dialect: "duckdb" }],
         upstreamSchemas: first.result.nativeTypes,
      });
      expect((await text()).text).toBe(first.text);
   });
});

describe("a credential in a SQL text", () => {
   for (const [what, sql] of [
      [
         "a signed link",
         "SELECT 'https://h.example/a?X-Amz-Signature=0123' AS a",
      ],
      ["a password", "SELECT 'postgres://u:hunter2@h.example/d' AS a"],
   ]) {
      it(`names ${what}, for which a new publish is refused`, async () => {
         const { model, finish } = await capture(
            `source: q is duckdb.sql("${sql}")`,
         );
         expect(model).toBeDefined();
         const { inputs, missing, withCredential } = await finish();
         expect([inputs.length, missing]).toEqual([1, []]);
         expect(withCredential).toMatchObject([
            { kind: "sql", reason: "sql_refused" },
         ]);
         expect(withCredential[0].detail).toContain(
            "copy the file into the package or into storage of your own",
         );
         expect(withCredential[0].detail).not.toMatch(/example|hunter2|0123/);
         // Also where the publish brings a contract that holds the text.
         const brought = await capture(
            `source: q is duckdb.sql("${sql}")`,
            connection,
            contractOf(inputs),
         );
         expect((await brought.finish()).withCredential).toEqual(
            withCredential,
         );
      });
   }
});

describe("a capture over the contract file of a 0.30.x server", () => {
   const BOTH = `${SOURCE}source: q is duckdb.sql("SELECT 1 AS one")`;
   const planTable = { connectionName: "duckdb", table: "t" };
   const fileOf = async (malloy: string) => {
      const { inputs, nativeTypes } = await (await capture(malloy)).finish();
      return { ...contractOf(inputs), upstreamSchemas: nativeTypes };
   };
   const noReads = () =>
      withSchemas({
         fetchSchemaForTables: async () => {
            throw new Error("read a table");
         },
         fetchSchemaForSQLStruct: async () => {
            throw new Error("read a SQL output");
         },
      });
   const noTypes: NativeTypeReader = {
      tables: async () => {
         throw new Error("read types");
      },
      output: async () => {
         throw new Error("read types");
      },
   };

   it("reads nothing when the file holds all of it", async () => {
      const file = await fileOf(BOTH);
      const { model, finish } = await capture(BOTH, noReads(), file);
      expect(model).toBeDefined();
      const result = await finish(noTypes, [planTable]);
      expect(result).toEqual({
         inputs: file.inputs,
         nativeTypes: file.upstreamSchemas,
         readings: file.upstreamSchemas,
         missing: [],
         withCredential: [],
         readNow: [],
         fileHeldAll: true,
      });
   });

   it("reads nothing where the connection leads the name to another table than the file holds", async () => {
      const [input] = (await fileOf(SOURCE)).inputs;
      // As another environment captured it, whose catalog has another name.
      const file = contractOf([
         {
            ...input!,
            connectionName: "lake",
            handle: "old.main.t",
            schema: {
               ...(input!.schema as object),
               connection: "lake",
               name: "lake:t",
               tablePath: "old.main.t",
            },
         },
      ]);
      const on = recordConnectionType(
         new Proxy(noReads(), {
            get: (target, key) =>
               key === "name" ? "lake" : Reflect.get(target, key),
         }),
         "ducklake",
      );
      const { model, finish } = await capture(
         "source: s is lake.table('t') extend { except: secret }",
         on,
         file,
      );
      expect(model).toBeDefined();
      expect(await finish(noTypes)).toMatchObject({
         inputs: file.inputs,
         missing: [],
         readNow: [],
         fileHeldAll: true,
      });
   });

   it("reads only what the file lacks, and leaves its inputs as they are", async () => {
      const file = await fileOf(SOURCE);
      const { on, reads } = withTables(() => {});
      const { finish } = await capture(BOTH, on, file);
      const { inputs, missing, fileHeldAll } = await finish();
      expect(reads()).toBe(0);
      expect(missing).toEqual([]);
      expect(fileHeldAll).toBe(false);
      expect(inputs.map((i) => i.kind)).toEqual(["sql", "table"]);
      expect(inputs[1]).toEqual(file.inputs[0]);
   });

   it("reads the types that only a stored table's address covers", async () => {
      const { upstreamSchemas, ...file } = await fileOf(SOURCE);
      const over = async (types: Partial<NativeTypeReader> = {}) =>
         (await capture(SOURCE, noReads(), file)).finish(types, [planTable]);
      const { inputs, nativeTypes, missing, fileHeldAll } = await over();
      expect(inputs).toEqual(file.inputs);
      expect(nativeTypes).toEqual(upstreamSchemas);
      expect(missing).toEqual([]);
      expect(fileHeldAll).toBe(false);
      expect((await over({ tables: async () => ({}) })).missing).toEqual([
         {
            connectionName: "duckdb",
            kind: "table",
            asked: "t",
            lacks: "types",
            reason: "not_finished",
         },
      ]);
   });
});

describe("a capture of a version published before 0.31.0", () => {
   const planTable = { connectionName: "duckdb", table: "t" };
   const key = upstreamTableKey(planTable);
   const over = async (
      planTables: UpstreamTable[],
      types?: Partial<NativeTypeReader>,
   ) => (await capture(SOURCE)).finish(types, planTables, false);
   const failing = {
      tables: async () => ({
         [key]: {
            unread: "catalog_query_failed" as const,
            detail: "permission denied",
         },
      }),
   };

   it("is whole when only types that nothing stored asks for cannot be read", async () => {
      const { missing, inputs, nativeTypes, readings } = await over(
         [],
         failing,
      );
      expect(missing).toEqual([]);
      expect(inputs[0].columns.length).toBeGreaterThan(0);
      for (const column of inputs[0].columns) {
         expect(column).not.toHaveProperty("nativeType");
      }
      expect(nativeTypes).toEqual({});
      // A check may still say it.
      expect(readings[key]).toMatchObject({ detail: "permission denied" });
   });

   it("lacks the types, and no schema, when something stored asks for them", async () => {
      const { missing, inputs } = await over([planTable], failing);
      expect(missing).toMatchObject([
         { asked: "t", lacks: "types", detail: "permission denied" },
      ]);
      expect(inputs.map(({ handle }) => handle)).toEqual(["t"]);
      for (const column of inputs[0].columns) {
         expect(column).not.toHaveProperty("nativeType");
      }
   });

   it("keeps the readings that its plan asks for, and no other", async () => {
      const without = await over([]);
      expect(without.nativeTypes).toEqual({});
      expect(without.inputs[0].columns[0]).toHaveProperty("nativeType");
      expect(Object.keys((await over([planTable])).nativeTypes)).toEqual([key]);
   });
});

describe("the kind of database of a connection", () => {
   it("stays as the contract that is captured over lists it, with no input on it", () => {
      const over: VersionContract = {
         ...contractOf([]),
         connections: [{ name: "wh", dialect: "duckdb" }],
      };
      const { connections } = contractFrom(
         { inputs: [], nativeTypes: {} },
         { publisher: "0.33.0" },
         {
            over,
            dialects: new Map([
               ["db", "duckdb"],
               ["wh", "snowflake"],
            ]),
         },
      );
      expect(connections).toEqual([
         { name: "db", dialect: "duckdb" },
         { name: "wh", dialect: "duckdb" },
      ]);
   });

   it("is the first that a capture read, where the connection becomes another meanwhile", async () => {
      let on: Connection = connection;
      const captured = new Capture(async () => on);
      const compile = (malloy: string) =>
         modelOver(captured.source, malloy)
            .getModel()
            .catch((error: Error) => error.message);
      expect(await compile(SOURCE)).not.toBeString();
      on = withSchemas({ dialectName: "snowflake" });
      const why =
         "Its connection became another kind of database while the version's inputs were read.";
      expect(
         await compile(`source: q is duckdb.sql("SELECT 1 AS one")`),
      ).toContain(why);
      const result = await captured.finish([], typesOf(connection), [], true);
      expect(result.missing).toMatchObject([
         { asked: "SELECT 1 AS one", reason: "not_finished", detail: why },
      ]);
      const text = contractText(result, { publisher: "0.33.0" });
      expect(decodeContract(JSON.parse(text)).connections).toEqual([
         { name: "duckdb", dialect: "duckdb" },
      ]);
   });
});

describe("a capture over a contract that 0.30.0 wrote", () => {
   const file = decodeContract(
      JSON.parse(
         fs.readFileSync(
            path.join(
               __dirname,
               "testdata/release_skew/listed/contract.v0.30.0.json",
            ),
            "utf8",
         ),
      ),
   );
   const [LISTED, WILDCARD, GONE] = ["lk.main.plain", "p.d.events_*", "seen"];
   const table = (name: string) => ({
      connectionName: name === WILDCARD ? "bq" : "db",
      table: name,
   });
   const inOrder = (inputs: VersionContract["inputs"]) =>
      inputs.map((i) => canonicalJson(i)).sort();
   const READ = {
      [upstreamTableKey(table(LISTED))]: {
         columns: [{ name: "id", nativeType: "INTEGER" }],
         dialect: "duckdb",
      },
      [upstreamTableKey(table(WILDCARD))]: { unread: "unparseable" as const },
      [upstreamTableKey(table(GONE))]: { unread: "not_found" as const },
   };
   const none = async (): Promise<never> => {
      throw new Error("asked a database");
   };
   const finish = (readings: UpstreamSchemaReadings) =>
      new Capture(none, file).finish(
         [],
         { tables: async () => readings, output: none },
         [LISTED, WILDCARD, GONE].map(table),
      );
   const release = { publisher: "0.31.0" };

   it("adds the readings that its plan asks for, and ends when a table is gone", async () => {
      expect(file.upstreamSchemas).toBeUndefined();
      const result = await finish(READ);
      expect(result.missing).toEqual([]);
      const text = JSON.parse(contractText(result, release, { over: file }));
      // The table that no plan asks for ("plain") is not in it, and what
      // reads the inputs still knows which release captured them.
      expect({ ...text, inputs: inOrder(text.inputs) }).toEqual({
         ...file,
         inputs: inOrder(file.inputs),
         connections: [
            { name: "bq", dialect: "standardsql" },
            { name: "db", dialect: "duckdb" },
         ],
         upstreamSchemas: READ,
      });
      expect(text.capturedBy.publisher).toBe("0.30.0");
   });

   it("is not whole while a table's types cannot be read, and names only that one", async () => {
      for (const refused of [{}, { refused: true as const }]) {
         const result = await finish({
            ...READ,
            [upstreamTableKey(table(GONE))]: {
               unread: "catalog_query_failed",
               ...refused,
            },
         });
         expect(result.missing.map((m) => m.asked)).toEqual([GONE]);
         expect(inOrder(result.inputs)).toEqual(inOrder(file.inputs));
      }
   });
});

describe("a table that a version asks for by several paths", () => {
   // A connection with a storage destination reads each of these there.
   const PATHS = ["t", "main.t", "memory.main.t"];
   const READ_AT = "lake.main.t";
   const moved = () =>
      withTables((s) => {
         s.tablePath = READ_AT;
      });
   const sources = (paths: string[]) =>
      paths.map((p, i) => `source: s${i} is duckdb.table('${p}')`).join("\n");
   const types: Partial<NativeTypeReader> = {
      tables: async () => ({
         [upstreamTableKey({ connectionName: "duckdb", table: READ_AT })]: {
            columns: [
               { name: "id", nativeType: "INTEGER" },
               { name: "amount", nativeType: "DECIMAL(12,2)" },
               { name: "tags", nativeType: "VARCHAR[]" },
               { name: "secret", nativeType: "VARCHAR" },
            ],
         },
      }),
   };
   beforeAll(() => connection.runSQL("ATTACH ':memory:' AS lake"));

   const answers = (inputs: VersionContract["inputs"]) => {
      const schemas = new ContractSchemas(contractOf(inputs));
      return [...PATHS, READ_AT].map((path) => {
         const answer = schemas.answerTable("duckdb", "duckdb", path, READ_AT);
         return answer && "schema" in answer ? answer.schema.name : answer;
      });
   };

   it("is one input, whose schema answers each of the paths", async () => {
      const of = async (paths: string[]) => {
         const { model, finish } = await capture(sources(paths), moved().on);
         expect(model).toBeDefined();
         return finish(types);
      };
      const first = await of(PATHS);
      expect(first.missing).toEqual([]);
      expect(first.inputs.map((i) => i.handle)).toEqual([READ_AT]);
      expect(answers(first.inputs)).toEqual([
         ...PATHS.map((path) => `duckdb:${path}`),
         `duckdb:${READ_AT}`,
      ]);
      // The same bytes, in whatever order the paths are asked for.
      expect(await of([...PATHS].reverse())).toEqual(first);
   });

   it("answers no path that the version did not ask for", async () => {
      const { finish } = await capture(sources(["t", "main.t"]), moved().on);
      const { inputs } = await finish(types);
      expect(answers(inputs)[2]).toMatchObject({ refused: expect.any(String) });
   });

   it("adds a path to the input that a 0.30.x file holds, and nothing else", async () => {
      const file = contractOf(
         (await (await capture(sources(["t"]), moved().on)).finish(types))
            .inputs,
      );
      const later = withTables((s) => {
         s.tablePath = READ_AT;
         s.fields = [{ type: "string", name: "id" }];
      });
      const { finish } = await capture(sources(["main.t"]), later.on, file);
      const { inputs, missing } = await finish({ tables: async () => ({}) });
      expect(missing).toEqual([]);
      expect(inputs).toHaveLength(1);
      expect(inputs[0].columns).toEqual(file.inputs[0].columns);
      expect((inputs[0].schema as TableSourceDef).fields).toEqual(
         (file.inputs[0].schema as TableSourceDef).fields,
      );
      expect(answers(inputs).slice(0, 2)).toEqual([
         "duckdb:t",
         "duckdb:main.t",
      ]);
   });
});

describe("a column that only a new path's source reads", () => {
   it("is watched too, beside those of the 0.30.x file", async () => {
      const at = withTables((s) => {
         s.tablePath = "lake.main.t";
      }).on;
      const types = (
         names: string[],
         nativeType = "INTEGER",
      ): Partial<NativeTypeReader> => ({
         tables: async () => ({
            [upstreamTableKey({
               connectionName: "duckdb",
               table: "lake.main.t",
            })]: {
               columns: names.map((name) => ({ name, nativeType })),
            },
         }),
      });
      const first = "source: a is duckdb.table('t') extend { accept: id }\n";
      const second =
         "source: b is duckdb.table('main.t') extend { accept: amount }";
      const { inputs: held } = await (
         await capture(first, at)
      ).finish(types(["id"], "INT4"));
      const over = async (names: string[]) =>
         (await capture(first + second, at, contractOf(held))).finish(
            types(names),
         );
      const { inputs, missing } = await over(["id", "amount"]);
      expect(missing).toEqual([]);
      expect(inputs).toHaveLength(1);
      expect(inputs[0].columns[0]).toEqual(held[0].columns[0]);
      expect(inputs[0].columns.map((c) => [c.name, c.nativeType])).toEqual([
         ["id", "INT4"],
         ["amount", "INTEGER"],
      ]);
      // The next version's types are all this release's: another spelling is no change.
      const next = await (
         await capture(first + second, at)
      ).finish(types(["id", "amount"]));
      expect(next.inputs[0].columns[0].nativeType).toBe("INTEGER");
      expect(
         inputTypeChanges(contractOf(next.inputs), contractOf(inputs), "1.0.0"),
      ).toEqual([]);
   });
});

describe("dropping an unwatched column", () => {
   const MODEL = `##! experimental { sql_functions composite_sources }
      source: slim is duckdb.table('w') extend {
         except: free_a, free_b
         rename: total is amount
         dimension: twice is total * 2
         measure: n is count()
         measure: s is total.sum()
         view: v is { group_by: twice; aggregate: n, s; nest: rows_of is { select: * } } }
      source: joined is duckdb.table('v') extend {
         accept: id, label
         join_many: slim on slim.id = id
         measure: across is slim.total.sum() }
      source: staged is slim -> { group_by: id; aggregate: s } extend { measure: m is s.max() }
      source: both is compose(slim, duckdb.table('v') extend { accept: id, label })
      source: raw is duckdb.table('x') extend { except: hidden; dimension: h is sql_number("hidden") }
      query: q1 is slim -> v
      query: q2 is joined -> { group_by: label; aggregate: across }
      query: q3 is staged -> { aggregate: m }
      query: q4 is both -> { group_by: label }
      query: q5 is slim -> { select: * }
      query: q6 is raw -> { select: h }
      query: q7 is slim -> { index: * }`;
   const QUERIES = ["q1", "q2", "q3", "q4", "q5", "q6", "q7"];
   const TABLES: Record<string, string> = {
      w: "SELECT 1 AS id, 2.5 AS amount, 'a' AS free_a, [1] AS free_b",
      v: "SELECT 1 AS id, 'x' AS label, 7 AS unused",
      x: "SELECT 1 AS id, 9 AS hidden, 3 AS seen",
   };

   it("changes nothing that a query answers", async () => {
      const db = inMemory();
      try {
         const make = (table: string) =>
            db.runSQL(`CREATE OR REPLACE TABLE ${table} AS ${TABLES[table]}`);
         for (const table of Object.keys(TABLES)) await make(table);
         const { finish } = await capture(MODEL, db);
         const { inputs, missing } = await finish();
         expect(missing).toEqual([]);
         const saved = modelOver(
            new SchemaSource(
               async () => db,
               heldByContract(contractOf(inputs)),
               "error",
            ),
            MODEL,
         );
         const answers = async () => {
            const out: unknown[] = [];
            for (const query of QUERIES) {
               const sql = await saved.loadQueryByName(query).getSQL();
               const { rows } = await db.runSQL(sql);
               // An index query orders its rows by weight alone.
               out.push([
                  query,
                  sql,
                  rows.map((r) => JSON.stringify(r)).sort(),
               ]);
            }
            return out;
         };
         const before = await answers();
         const dropped: string[] = [];
         for (const input of inputs) {
            const watched = new Set(input.columns.map((c) => c.name));
            const { fields } = input.schema as { fields: { name: string }[] };
            for (const { name } of fields) {
               if (watched.has(name)) continue;
               await db.runSQL(`ALTER TABLE ${input.handle} DROP ${name}`);
               expect(await answers()).toEqual(before);
               await make(input.handle);
               dropped.push(`${input.handle}.${name}`);
            }
         }
         // `x.hidden` is watched: a raw SQL expression names it.
         expect(dropped.sort()).toEqual(["v.unused", "w.free_a", "w.free_b"]);
      } finally {
         await db.close();
      }
   });
});

it("reads a table and a text again that its connection remembers", async () => {
   await connection.runSQL("CREATE TABLE changing (id INT)");
   const over = `source: s is duckdb.table('changing')
source: q is duckdb.sql("SELECT * FROM changing")`;
   const columns = async () => {
      const { inputs } = await (await capture(over)).finish();
      return inputs.map((input) => input.columns.map(({ name }) => name));
   };
   expect(await columns()).toEqual([["id"], ["id"]]);
   await connection.runSQL("ALTER TABLE changing RENAME id TO other");
   const clock = spyOn(Date, "now").mockReturnValue(Date.now() - 60_000);
   try {
      expect(await columns()).toEqual([["other"], ["other"]]);
      await connection.runSQL("DROP TABLE changing");
      const { missing } = await (await capture(over)).finish();
      expect(missing.map(({ reason }) => reason).sort()).toEqual([
         "sql_refused",
         "table_unreadable",
      ]);
   } finally {
      clock.mockRestore();
   }
});

it("counts a read that is given up as work of the server, until the database answers", async () => {
   const answers = Promise.withResolvers<void>();
   const slow = withSchemas({
      fetchSchemaForTables: async (...of) => {
         await answers.promise;
         return connection.fetchSchemaForTables(...of);
      },
   });
   const before = backgroundWorkInFlight();
   const { inputs } = await new Capture(async () => slow).read(
      [{ kind: "table", connection: "duckdb", dialect: "duckdb", name: "t" }],
      20,
   );
   expect(inputs).toMatchObject([{ name: "t", schema: null }]);
   expect(backgroundWorkInFlight()).toBe(before + 1);
   answers.resolve();
   while (backgroundWorkInFlight() > before) await Bun.sleep(5);
});
