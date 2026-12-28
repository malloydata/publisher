// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import type { Connection } from "@malloydata/malloy";
import {
   afterAll,
   afterEach,
   beforeAll,
   beforeEach,
   describe,
   expect,
   it,
} from "bun:test";
import { AsyncLocalStorage } from "async_hooks";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import {
   runSavesJob,
   type SavesJob,
   savesAnswerOf,
   type WholeSaves,
   writeVersionFile,
} from "./whole_saves";
import { VersionFiles } from "./version_file";
import { describeOutputTypes } from "../../extracts/describe_extract";
import { installSettings } from "../../../test_helpers/settings_env";
import { upstreamTableKey } from "../../materialization/domain/upstream_schemas";
import { Capture, type NativeTypeReader } from "../../inputs/capture";
import {
   decodeContract,
   keepsUntyped,
   type VersionContract,
} from "../../inputs/contract";
import { judge, neededColumns } from "../../inputs/judge";
import { InputObservations } from "../../inputs/observations";
import {
   nativeTypes,
   type Reading,
   readInputs,
} from "../../inputs/read_inputs";
import { withSchemaReads } from "../../inputs/schema_reader";
import {
   asPublished,
   completedFileHash,
   REQUESTS_OF_NEW_PUBLISH,
} from "../../inputs/capture_requests";
import {
   captureVersion,
   savesOver,
   type VersionCapture,
} from "./version_capture";

const SIGNED = "https://b.example/t.parquet?X-Amz-Signature=abc";

let db: DuckDBConnection;
let dbFolder: string;
let folder: string;
let directory: string;

beforeAll(async () => {
   // A file: every ":memory:" of a process may be one database.
   dbFolder = fs.mkdtempSync(path.join(os.tmpdir(), "version-capture-db-"));
   db = new DuckDBConnection("wh", path.join(dbFolder, "wh.duckdb"));
   await db.runSQL("CREATE TABLE t (id INT, amount DECIMAL(12,2), hidden INT)");
   await db.runSQL("CREATE TABLE u (id INT)");
});
afterAll(async () => {
   await db.close();
   fs.rmSync(dbFolder, { recursive: true, force: true });
});
beforeEach(() => {
   folder = fs.mkdtempSync(path.join(os.tmpdir(), "version-capture-"));
   directory = path.join(folder, ".saves");
});
afterEach(() => fs.rmSync(folder, { recursive: true, force: true }));

const pool = {
   makeSaves: async ({
      job,
      read,
   }: {
      job: unknown;
      read(missing: unknown): Promise<unknown>;
   }) => savesAnswerOf(await runSavesJob(structuredClone(job), read)),
};

/** `db`, its table reads made by `read`. */
const reading = (
   read: (
      path: string,
      real: () => ReturnType<Connection["fetchSchemaForTables"]>,
   ) => ReturnType<Connection["fetchSchemaForTables"]>,
): Connection =>
   withSchemaReads<Connection>(db, {
      tables: (tables, options) =>
         read(Object.values(tables)[0], () =>
            db.fetchSchemaForTables(tables, options),
         ),
      sql: (sentence, options) => db.fetchSchemaForSQLStruct(sentence, options),
   });

interface Options {
   on?: Connection;
   file?: VersionContract;
   published?: "now" | "since" | "before";
   types?: NativeTypeReader;
   namedFile?: string;
}

async function capture(
   files: Record<string, string>,
   { on = db, file, published = "before", types, namedFile }: Options = {},
) {
   for (const [name, text] of Object.entries(files)) {
      fs.writeFileSync(path.join(folder, name), text);
   }
   return captureVersion({
      capture: new Capture(async () => on, file),
      pool,
      job: {
         folder,
         directory,
         paths: Object.keys(files),
         connections: [{ name: "wh", dialect: "duckdb" }],
         queriesLimited: false,
      },
      types: types ?? nativeTypes(async () => on, describeOutputTypes),
      published,
      namedFile,
   });
}

/** A capture that refuses nothing. */
async function captured(...args: Parameters<typeof capture>) {
   const result = await capture(...args);
   if ("refused" in result) throw new Error(JSON.stringify(result.refused));
   return result;
}

const statesOf = ({ saves }: VersionCapture) =>
   Object.fromEntries(saves.made.map(({ path, state }) => [path, state]));
const fileOf = ({ contract }: VersionCapture) =>
   decodeContract(JSON.parse(contract!));

/** How the contract's one input stands once `reading` of it is recorded. */
async function verdictOf(
   result: VersionCapture,
   reading: Reading,
   dialect: string,
) {
   const { inputs, capturedBy } = fileOf(result);
   const [{ input }] = result.readings;
   const observations = InputObservations.ofOneVersion();
   await observations.record(
      "env",
      input.connectionName,
      {
         startedAt: new Date(),
         identity: { value: "a", lasting: false },
         readerVersion: 1,
      },
      [{ input, reading }],
   );
   return judge(
      inputs[0],
      observations.seen("env", input.connectionName, input),
      { identity: "a", dialect, readerVersion: 1 },
      capturedBy,
   );
}

const BOTH = {
   "t.malloy": "source: s is wh.table('t') extend { except: hidden }\n",
   "sql.malloy": `import "t.malloy"\nsource: q is wh.sql("SELECT id FROM u")\nsource: r is s extend {}\n`,
};

describe("captureVersion", () => {
   it("gives the contract, from which the same saves are made with no database", async () => {
      const first = await captured(BOTH);
      expect(first.missing).toEqual([]);
      expect(statesOf(first)).toEqual({
         "t.malloy": "saved",
         "sql.malloy": "saved",
      });
      const file = fileOf(first);
      expect(
         file.inputs.map((i) => [i.kind, i.columns.map((c) => c.name)]),
      ).toEqual([
         ["sql", ["id"]],
         ["table", ["id", "amount"]],
      ]);
      const write = ({ saves }: VersionCapture) =>
         writeVersionFile(new VersionFiles(directory), {
            ...saves,
            contentHash: "c",
         });
      const written = await write(first);
      expect(written).toBeDefined();

      const none = withSchemaReads<Connection>(db, {
         tables: () => Promise.reject(new Error("read a table")),
         sql: () => Promise.reject(new Error("read a text")),
      });
      const again = await captured(BOTH, { on: none, file });
      expect(again.fileHeldAll).toBe(true);
      expect(again.contract).toBeUndefined();
      expect(again.readings).toEqual([]);
      expect(await write(again)).toEqual(written);
   });

   it("hands out every column that it read, for the checks", async () => {
      const before = new Date();
      const { readings } = await captured(BOTH);
      const table = readings.find(({ input }) => input.kind === "table")!;
      expect(table.input).toEqual({
         connectionName: "wh",
         kind: "table",
         asked: "t",
      });
      expect(table.reading).toMatchObject({
         columns: [
            { name: "id", type: "number", nativeType: "INTEGER" },
            { name: "amount", type: "number", nativeType: "DECIMAL(12,2)" },
            { name: "hidden", type: "number", nativeType: "INTEGER" },
         ],
      });
      // A text has both words too: Malloy's and those of the describe.
      expect(
         readings.find(({ input }) => input.kind === "sql")!.reading,
      ).toMatchObject({
         columns: [{ name: "id", type: "number", nativeType: "INTEGER" }],
      });
      expect(table.startedAt >= before).toBe(true);
      expect(readings.map(({ input }) => input.asked).sort()).toEqual([
         "SELECT id FROM u",
         "t",
      ]);
   });

   it("hands out a table's reading as a check has it, however the catalog answers", async () => {
      await db.runSQL(
         "CREATE OR REPLACE TABLE m (id INT, tags INT[], r STRUCT(a INT, b VARCHAR), e ENUM ('x'))",
      );
      const own = nativeTypes(async () => db, describeOutputTypes);
      const table = { connectionName: "wh", table: "m" };
      const answers: Awaited<ReturnType<NativeTypeReader["tables"]>>[string][] =
         [
            Object.values(await own.tables([table]))[0],
            { unread: "not_found" },
            { unread: "catalog_query_failed", refused: true, detail: "denied" },
         ];
      for (const answer of answers) {
         const types = {
            ...own,
            tables: async () => ({ [upstreamTableKey(table)]: answer }),
         };
         const result = await captured(
            { "m.malloy": "source: m is wh.table('m')\n" },
            { published: "now", types },
         );
         const [{ input, reading }] = result.readings;
         const { inputs, capturedBy } = fileOf(result);
         const columns = neededColumns(inputs[0], capturedBy);
         const [checked] = await readInputs(types, [{ ...input, columns }]);
         if (!("columns" in answer)) expect(reading).toEqual(checked);
         for (const found of [reading, checked]) {
            expect(await verdictOf(result, found, "duckdb")).toEqual({
               state: "bound",
               widened: [],
               ...("refused" in answer && { unread: true }),
            });
         }
      }
   });

   it("ends when a database does not answer, and takes no later answer", async () => {
      let answer = () => {};
      const answered = new Promise<void>((resolve) => (answer = resolve));
      const on = reading(async (path, real) => {
         if (path === "u") await answered;
         return real();
      });
      const files = {
         "t.malloy": BOTH["t.malloy"],
         "u.malloy": "source: o is wh.table('u')\n",
      };
      const { restore } = installSettings({
         env: { PUBLISHER_PACKAGE_LOAD_JOB_TIMEOUT_MS: "1000" },
      });
      // `u` is answered only below, so the capture ended without it.
      const slow = await captured(files, { on }).finally(restore);
      expect(statesOf(slow)).toEqual({
         "t.malloy": "saved",
         "u.malloy": "refused",
      });
      expect(slow.contract).toBeUndefined();
      expect(slow.missing).toMatchObject([
         { asked: "u", lacks: "schema", reason: "not_finished" },
      ]);
      answer();
      expect((await captured(files)).missing).toEqual([]);
   });

   it("is not whole when a file did not compile, or its compile was cut short", async () => {
      const failed = await captured({
         ...BOTH,
         "bad.malloy": "source: x is nothing\n",
      });
      expect(statesOf(failed)["bad.malloy"]).toBe("failed");
      expect(failed.missing).toEqual([]);
      expect(failed.contract).toBeUndefined();

      const real = pool.makeSaves;
      pool.makeSaves = async (request) => {
         const answer = await real(request);
         const [first, ...rest] = answer.made;
         const { path, key } = first;
         const cut = { path, key, state: "unsaved" as const, reason: "cut" };
         return { ...answer, made: [cut, ...rest] };
      };
      try {
         const cut = await captured(BOTH);
         expect(cut.missing).toEqual([]);
         expect(cut.contract).toBeUndefined();
         expect(await capture(BOTH, { published: "now" })).toMatchObject({
            refused: [{ code: "load-check-incomplete" }],
         });
      } finally {
         pool.makeSaves = real;
      }
   });
});

describe("the plan of the stored tables", () => {
   const STORED = `source: s is wh.table('t')
source: other is wh.table('u')
#(materialize) name="kept"
source: kept is s -> { group_by: id }
`;
   const storedTables = {
      materialization: null,
      versionScoped: false,
      extractReaderStored: [],
      version: { id: "1.0.0" },
   };
   const own = () => nativeTypes(async () => db, describeOutputTypes);
   /** Answers at once, so in any wait. */
   const readBefore = async (): Promise<NativeTypeReader["tables"]> => {
      const held = await own().tables(
         ["t", "u"].map((table) => ({ connectionName: "wh", table })),
      );
      return async (asked) =>
         Object.fromEntries(
            asked.map(upstreamTableKey).map((key) => [key, held[key]!]),
         );
   };
   /** Of one file, with the jobs it ran and the tables whose types were read. */
   const planned = async (
      text: string,
      options: Pick<Options, "on" | "published"> & {
         tables?: NativeTypeReader["tables"];
      } = {},
   ) => {
      fs.writeFileSync(path.join(folder, "m.malloy"), text);
      const {
         on = db,
         published = "now",
         tables = await readBefore(),
      } = options;
      const jobs: SavesJob[] = [];
      const typeReads: string[][] = [];
      const result = await captureVersion({
         capture: new Capture(async () => on),
         pool: {
            makeSaves: (request) => {
               jobs.push(request.job as SavesJob);
               return pool.makeSaves(request);
            },
         },
         job: {
            folder,
            directory,
            paths: ["m.malloy"],
            connections: [{ name: "wh", dialect: "duckdb" }],
            queriesLimited: false,
            storedTables,
         },
         types: {
            ...own(),
            tables: (asked) => {
               typeReads.push(asked.map(({ table }) => table).sort());
               return tables(asked);
            },
         },
         published,
      });
      return { result, jobs, typeReads };
   };
   const savesOf = ({ result }: Awaited<ReturnType<typeof planned>>) => {
      if ("refused" in result) throw new Error(JSON.stringify(result.refused));
      return result.saves;
   };
   /** The saves of a job over the contract's inputs, which has nobody to ask. */
   const fromContract = async ({ inputs, connections }: WholeSaves) =>
      pool.makeSaves({
         job: {
            folder,
            directory,
            paths: ["m.malloy"],
            inputs,
            connections,
            queriesLimited: false,
            storedTables,
         } satisfies SavesJob,
         read: async (wanted) => {
            throw new Error(`asked for ${JSON.stringify(wanted)}`);
         },
      });
   const written = (saves: WholeSaves) =>
      writeVersionFile(new VersionFiles(directory), {
         ...saves,
         contentHash: "content",
      });

   it("is made once, over one read of every table's types, as a start makes it", async () => {
      const made = await planned(STORED);
      const saves = savesOf(made);
      expect(made.jobs).toHaveLength(1);
      expect(made.typeReads).toEqual([["t", "u"]]);
      expect(saves.askedTables).toEqual([{ connectionName: "wh", table: "t" }]);
      expect(saves.inputs).toMatchObject([
         { name: "t", types: { dialect: "duckdb" } },
         { name: "u", types: { dialect: "duckdb" } },
      ]);
      const later = await fromContract(saves);
      expect(later.storedTables).toEqual(saves.storedTables);
      expect(await written(later)).toEqual((await written(saves))!);
   });

   it("is made once where it asks for no types", async () => {
      const made = await planned("source: s is wh.table('t')\n");
      const saves = savesOf(made);
      expect(made.jobs).toHaveLength(1);
      expect(made.typeReads).toEqual([["t"]]);
      expect(saves.inputs).toMatchObject([{ name: "t", types: {} }]);
      const later = await fromContract(saves);
      expect(later.storedTables).toEqual(saves.storedTables);
      expect(await written(later)).toEqual((await written(saves))!);
   });

   it("is made again over types that come after a short wait, from the same read", async () => {
      const inTime = savesOf(await planned(STORED));
      const late = await planned(STORED, {
         tables: async (asked) => {
            await new Promise((resolve) => setTimeout(resolve, 500));
            return own().tables(asked);
         },
      });
      expect(late.jobs).toHaveLength(2);
      expect(late.typeReads).toEqual([["t", "u"]]);
      const saves = savesOf(late);
      expect(saves.storedTables).toEqual(inTime.storedTables);
      expect(saves.askedTables).toEqual(inTime.askedTables);
      expect(await written(saves)).toEqual((await written(inTime))!);
   });

   it("is the same, and of one read, however long the types take", async () => {
      const inTime = savesOf(await planned(STORED));
      for (const ms of [0, 2, 5, 10, 20, 50]) {
         const made = await planned(STORED, {
            tables: async (asked) => {
               const read = await own().tables(asked);
               await new Promise((resolve) => setTimeout(resolve, ms));
               return read;
            },
         });
         const saves = savesOf(made);
         expect(made.typeReads).toEqual([["t", "u"]]);
         expect(saves.storedTables).toEqual(inTime.storedTables);
         expect(await written(saves)).toEqual((await written(inTime))!);
      }
   });

   it("ends with the error of a read of types that fails, in the wait or after it", async () => {
      const failed = new Error("the read broke");
      for (const ms of [0, 500]) {
         const tables = async () => {
            await new Promise((resolve) => setTimeout(resolve, ms));
            throw failed;
         };
         await expect(planned(STORED, { tables })).rejects.toBe(failed);
      }
   });

   it("reads the types within the load that the capture is made in", async () => {
      const load = new AsyncLocalStorage<string>();
      const seen: (string | undefined)[] = [];
      // As the pool, which answers a worker's message outside of any load.
      const real = pool.makeSaves;
      pool.makeSaves = (request) =>
         real({
            ...request,
            read: (missing) => load.exit(() => request.read(missing)),
         });
      try {
         await load.run("this load", () =>
            planned(STORED, {
               tables: (asked) => {
                  seen.push(load.getStore());
                  return own().tables(asked);
               },
            }),
         );
      } finally {
         pool.makeSaves = real;
      }
      expect(seen).toEqual(["this load"]);
   });

   it("refuses a new publish for a credential in a table's path before it reads the types", async () => {
      // The connection answers another path than the one that was asked for.
      const on = reading(async (asked, real) => {
         const { schemas, errors } = await real();
         const moved = Object.entries(schemas).map(([key, schema]) => [
            key,
            asked === "t" ? { ...schema, tablePath: SIGNED } : schema,
         ]);
         return { schemas: Object.fromEntries(moved), errors };
      });
      const { result, typeReads } = await planned(STORED, { on });
      if (!("refused" in result)) throw new Error("It was not refused.");
      expect(typeReads).toEqual([]);
      expect(result.refused).toHaveLength(1);
      expect(JSON.stringify(result.refused)).not.toContain("abc");
      expect(result.refused[0].why).toContain("copy the file into the package");
   });
});

it("says which file of its host a contract completes", async () => {
   const { requests } = await captured(BOTH, { namedFile: "hash of it" });
   expect(completedFileHash(requests)).toBe("hash of it");
   expect(completedFileHash((await captured(BOTH)).requests)).toBeUndefined();
   expect(completedFileHash(null)).toBeUndefined();
});

it("savesOver compiles an edited text that reads what the contract lacks", async () => {
   const file = fileOf(await captured({ "t.malloy": BOTH["t.malloy"] }));
   fs.writeFileSync(
      path.join(folder, "t.malloy"),
      `${BOTH["t.malloy"]}source: o is wh.table('u')\n`,
   );
   const on = reading(async (path, real) => {
      if (path !== "u") throw new Error(`read ${path}`);
      return real();
   });
   const { saves } = await savesOver({
      capture: new Capture(async () => on, file),
      pool,
      job: {
         folder,
         directory,
         paths: ["t.malloy"],
         connections: [{ name: "wh" }],
         queriesLimited: false,
      },
   });
   expect(saves.made).toMatchObject([{ path: "t.malloy", state: "saved" }]);
   expect(
      saves.inputs.map((i) => [
         i.kind === "table" && i.name,
         i.schema?.fields.map((f) => f.name),
      ]),
   ).toEqual([
      ["t", ["id", "amount", "hidden"]],
      ["u", ["id"]],
   ]);
});

describe("a new publish", () => {
   const refusedOf = async (files: Record<string, string>) => {
      const result = await capture(files, { published: "now" });
      if (!("refused" in result)) throw new Error("It was not refused.");
      // Nothing to write: no contract, and not what was asked for.
      expect(Object.keys(result)).toEqual(["refused"]);
      return result.refused;
   };

   it("is refused for a table that is not there, by its name", async () => {
      const refused = await refusedOf({
         ...BOTH,
         "gone.malloy": "source: g is wh.table('gone')\n",
      });
      expect(refused).toMatchObject([
         {
            code: "load-table-missing",
            severity: "error",
            detail: { connection: "wh", table: "gone" },
         },
      ]);
   });

   it("is refused for a virtual source that an author wrote", async () => {
      const said = async (more: string) => {
         const text = `##! experimental.virtual_source
type: rows is { id::number }
source: v is wh.virtual('v')::rows
`;
         const refused = await refusedOf({ "v.malloy": text + more });
         return refused.map(({ code, message }) => [code, message]);
      };
      const code = "load-virtual-source";
      expect(await said("source: t is wh.table('t')\n")).toEqual([
         [code, "Source v in v.malloy is a virtual source."],
      ]);
      expect(await said("")).toEqual([
         [code, "Source v in v.malloy is a virtual source."],
      ]);
   });

   for (const [what, text] of [
      ["path", `source: x is wh.table('${SIGNED}')\n`],
      ["SQL text", `source: x is wh.sql("SELECT * FROM '${SIGNED}'")\n`],
   ]) {
      it(`is refused for a credential in a ${what}, before anything reads it`, async () => {
         const refused = await refusedOf({ "x.malloy": text });
         expect(refused).toHaveLength(1);
         expect(JSON.stringify(refused)).not.toContain("abc");
         expect(refused[0].why).toContain("copy the file into the package");
         expect(fs.existsSync(directory)).toBe(false);
      });
   }

   it("is refused for output columns with no name, by their place and the source", async () => {
      const files = {
         "a.malloy": `import "my b.malloy"
source: more is raw extend {}
source: s is wh.table('t') extend { join_one: j is wh.sql("SELECT 2 AS id") on id = j.id }
query: q is wh.sql("SELECT 3 AS id") -> { group_by: id }
`,
         "my b.malloy": `source: over is wh.table('u') extend { join_one: r is wh.sql("SELECT 1 AS id") on id = r.id }
source: raw is wh.sql("SELECT 1 AS id")
`,
      };
      const own = nativeTypes(async () => db, describeOutputTypes);
      const types: NativeTypeReader = {
         ...own,
         output: async (name, sql) => ({
            ...(await own.output(name, sql)),
            unnamed: sql === "SELECT 2 AS id" ? [2, 4] : [2],
         }),
      };
      const result = await capture(files, { published: "now", types });
      if (!("refused" in result)) throw new Error("It was not refused.");
      expect(result.refused.map((f) => [f.code, f.message]).sort()).toEqual(
         [
            "Output column 2 of the SQL text that query q in a.malloy reads on connection wh has no name of its own.",
            "Output column 2 of the SQL text that source raw in my b.malloy reads on connection wh has no name of its own.",
            "Output columns 2, 4 of the SQL text that source s in a.malloy reads on connection wh have no names of their own.",
         ].map((message) => ["load-sql-refused", message]),
      );
      for (const { why } of result.refused)
         expect(why).toContain("`AS <name>`");

      const older = await captured(files, { types });
      expect(older.missing).toEqual([]);
      expect(older.contract).toBeDefined();
   });

   it("does not refuse a version published before for the same text", async () => {
      const on = reading(async (tablePath) => {
         const { schemas } = await db.fetchSchemaForTables({ t: "t" }, {});
         const name = `wh:${tablePath}`;
         return {
            schemas: { [name]: { ...schemas.t, name, tablePath } },
            errors: {},
         };
      });
      const types: NativeTypeReader = {
         tables: async (tables) =>
            Object.fromEntries(
               tables.map((t) => [
                  upstreamTableKey(t),
                  { unread: "not_found" as const },
               ]),
            ),
         output: async () => ({ unsupported: true }),
      };
      const files = { "x.malloy": `source: x is wh.table('${SIGNED}')\n` };
      const result = await captured(files, { on, types });
      expect(statesOf(result)).toEqual({ "x.malloy": "saved" });
      expect(result.missing).toEqual([]);
   });

   it("gives the mark to a version that has it in its row, and refuses it nothing", async () => {
      const files = {
         ...BOTH,
         "gone.malloy": "source: g is wh.table('gone')\n",
      };
      const some = await captured(files, { published: "since" });
      expect(some.contract).toBeUndefined();
      expect(some.missing.map((m) => m.asked)).toEqual(["gone"]);
      fs.rmSync(path.join(folder, "gone.malloy"));
      const all = await captured(BOTH, { published: "since" });
      expect(fileOf(all).needsTypes).toBe(true);
      expect(JSON.parse(all.requests).needsTypes).toBe(true);
      expect(fileOf(await captured(BOTH)).needsTypes).toBeUndefined();
   });

   it("records the types of a table that only a join to an SQL text reads", async () => {
      const result = await capture(
         {
            "j.malloy": `##! experimental.sql_functions
source: j is wh.sql("SELECT 1 AS id") extend {
   join_one: t is wh.table('t') on id = t.id
   dimension: raw is sql_number("${"$"}{TABLE}.id")
}
`,
         },
         { published: "now" },
      );
      if ("refused" in result) throw new Error(JSON.stringify(result.refused));
      expect(Object.values(fileOf(result).upstreamSchemas ?? {})).toMatchObject(
         [
            {
               columns: [
                  { name: "id" },
                  { name: "amount" },
                  { name: "hidden" },
               ],
            },
         ],
      );
   });

   it("marks its contract, or its row where it has none, for every later load", async () => {
      const result = await capture(BOTH, { published: "now" });
      if ("refused" in result) throw new Error("refused");
      const contract = fileOf(result);
      expect(contract.needsTypes).toBe(true);
      expect(keepsUntyped("1.0.0", { contract })).toBe(false);

      // Each way that a later load has no contract to go by.
      for (const load of [
         { capture: false },
         { capture: false, unreadable: "the server's store could not be read" },
         { capture: false, unreadable: "no contract at the location" },
      ]) {
         const publish = { ...load, isNewPublish: true as const };
         expect(keepsUntyped("1.0.0", publish)).toBe(false);
         for (const requests of [REQUESTS_OF_NEW_PUBLISH, result.requests]) {
            const later = asPublished(load, requests);
            expect(keepsUntyped("1.0.0", later)).toBe(false);
         }
         // A version published before 0.31.0 has no such mark.
         expect(keepsUntyped("1.0.0", asPublished(load, null))).toBe(true);
         const { requests } = await captured(BOTH);
         expect(keepsUntyped("1.0.0", asPublished(load, requests))).toBe(true);
      }
   });
});
