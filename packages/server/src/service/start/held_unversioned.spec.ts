// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A package that is served with no version, of a server that holds what it serves:
 * what a load, an edit and a run read and answer.
 */

import { DuckDBInstance } from "@duckdb/node-api";
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { type HeldServer, heldServer } from "../../test_helpers/held_server";
import { answerTo } from "../../test_helpers/every_query";
import { pollUntil } from "../../test_helpers/poll";
import { withNativeSchema } from "../../test_helpers/host_manifest";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { buildEnvironmentMalloyConfig } from "../connections/connection";
import { parsePackageName } from "../core/identity";
import type { FreshnessManifest } from "../materialization/domain/types";
import { setTransientRetryPolicyForTesting } from "../package/transient_retry";
import { withModel } from "../package/load_package";

const PKG = "dev";
const REFUSED = "connect ECONNREFUSED 127.0.0.1:5432";
const ORDERS = `source: orders is warehouse.table('orders') extend { measure: n is count() }
#(materialize)
source: by_region is orders -> { group_by: region; aggregate: n }`;
const CUSTOMERS = `source: customers is warehouse.table('customers') extend { measure: n is count() }`;

let stand: HeldServer;
let folder: string;
let reads: string[];
/** Whether the database answers for no table now. */
let isBusy: boolean;
let restore: (() => void)[];
beforeEach(async () => {
   stand = await heldServer();
   folder = path.join(fs.realpathSync(stand.directory), "source");
   reads = [];
   isBusy = false;
   const { warehouse } = stand.server;
   const read = warehouse.fetchSchemaForTables.bind(warehouse);
   const spy = spyOn(warehouse, "fetchSchemaForTables").mockImplementation(
      async (tables, ...rest) => {
         if (isBusy) {
            const errors = Object.keys(tables).map((key) => [key, REFUSED]);
            return { schemas: {}, errors: Object.fromEntries(errors) };
         }
         reads.push(...Object.values(tables));
         return read(tables, ...rest);
      },
   );
   restore = [() => spy.mockRestore()];
});
afterEach(async () => {
   for (const undo of restore) undo();
   await stand.close();
});

const environment = () => stand.server.environment;
const write = (files: Record<string, string>, manifest = {}) =>
   writePackageFiles(folder, files, { manifest: { name: PKG, ...manifest } });
async function open(files: Record<string, string>, manifest = {}) {
   write(files, manifest);
   await environment().setLiveRoot(PKG, folder);
   await environment().addPackage(PKG);
}
const now = () => environment().getPackage(parsePackageName(PKG));
/** What watch mode does on a save. */
const save = () => environment().getPackage(parsePackageName(PKG), true);
/** What `?reload=true` does. */
const reload = () =>
   environment().getPackage(parsePackageName(PKG), true, {
      refreshSchemas: true,
   });
const ask = async (query: string, file = "orders.malloy") =>
   withModel(await now(), file, (model) => answerTo(model!, query));
const all = (source: string) => `run: ${source} -> { select: * }`;
const count = (source: string) => `run: ${source} -> { aggregate: n }`;
const messageOf = (reloading: Promise<unknown>) =>
   reloading.then(
      () => undefined,
      (error: Error) => error.message,
   );

const LIVE = { servedFrom: null };
const STORED = { servedFrom: "database" };

/** A table that stands for the one of `by_region`, and an entry that names it. */
async function builtTable() {
   await stand.server.warehouse.runSQL(
      "CREATE OR REPLACE TABLE built AS SELECT 'east' AS region, 9::BIGINT AS n",
   );
   const { sourceEntityId } = Object.values(
      (await now()).getBuildPlan()!.sources!,
   ).find(({ name }) => name === "by_region")!;
   const entry = withNativeSchema(
      {
         sourceEntityId: sourceEntityId!,
         sourceName: "by_region",
         physicalTableName: "built",
         connectionName: "warehouse",
      },
      [
         { name: "region", type: "VARCHAR" },
         { name: "n", type: "BIGINT" },
      ],
   );
   return { id: sourceEntityId!, entry };
}

/** What a run says that it built. */
async function runsTables(): Promise<FreshnessManifest> {
   const { id, entry } = await builtTable();
   const built = { ...entry, tableName: "built", dataAsOf: new Date() };
   return { [id]: built } as unknown as FreshnessManifest;
}

async function manifestFile(): Promise<string> {
   const { id, entry } = await builtTable();
   const file = path.join(stand.directory, "manifest.json");
   const dataAsOf = new Date().toISOString();
   fs.writeFileSync(
      file,
      JSON.stringify({
         strict: false,
         entries: { [id]: { ...entry, dataAsOf } },
      }),
   );
   return file;
}

it("reads each table once, and after an edit only a table that it has not read", async () => {
   await open({ "orders.malloy": ORDERS });
   expect(reads).toEqual(["orders"]);
   expect(await ask(count("orders"))).toMatchObject({ rows: ['{"n":3}'] });

   write({ "customers.malloy": CUSTOMERS });
   await save();
   expect(reads).toEqual(["orders", "customers"]);
   expect(await ask(count("customers"), "customers.malloy")).toMatchObject({
      rows: ['{"n":2}'],
   });
   expect(stand.held.versionsOf("e1")).toHaveLength(1);
   expect(environment().heldVersions()).toEqual([]);
}, 60_000);

it("answers from the last text that compiled after an edit that does not", async () => {
   await open({ "orders.malloy": ORDERS });
   write({ "orders.malloy": `${ORDERS}\nsource: broken is nothing` });
   expect(await messageOf(save())).toContain("nothing");
   expect(environment().getStaleCompileErrors().has(PKG)).toBe(true);
   expect(await ask(count("orders"))).toMatchObject({ rows: ['{"n":3}'] });

   write({ "orders.malloy": ORDERS });
   await save();
   expect(environment().getStaleCompileErrors().has(PKG)).toBe(false);
}, 60_000);

it("refuses a notebook whose cell reads past what its source may carry, and goes on with the one before", async () => {
   const model = `##! experimental { access_modifiers }
source: base is warehouse.sql("SELECT 1 AS id, 2 AS code") extend {
   #(classification) "private"
   dimension: hidden is code
   #(classification) "none"
   dimension: shown is id
}
#(carries) ["none"]
source: kept is base include { internal: hidden; public: shown }`;
   const cell = (query: string) =>
      `>>>malloy\nimport "m.malloy"\n>>>malloy\nrun: ${query}\n`;
   const within = cell("kept -> { select: shown }");
   const past = cell("kept extend { dimension: z is hidden } -> { select: z }");
   await open({ "m.malloy": model, "nb.malloynb": within });
   for (const file of ["nb.malloynb", "more.malloynb"]) {
      write({ "nb.malloynb": within, [file]: past });
      expect(await messageOf(save())).toMatch(/carries/);
      expect(await messageOf(reload())).toMatch(/carries/);
      expect((await now()).getModelPaths()).toEqual([
         "m.malloy",
         "nb.malloynb",
      ]);
      expect(
         await ask("run: kept -> { select: shown }", "m.malloy"),
      ).toMatchObject({
         ...LIVE,
         rows: ['{"shown":1}'],
      });
   }
}, 60_000);

it("refuses only the file that reads a missing table, through later edits, until a reload finds it", async () => {
   const { warehouse } = stand.server;
   await warehouse.runSQL("DROP TABLE customers");
   await open({ "orders.malloy": ORDERS, "customers.malloy": CUSTOMERS });
   expect(await ask(count("orders"))).toMatchObject(LIVE);
   expect(await ask(count("customers"), "customers.malloy")).toMatchObject({
      refused: {
         name: "Error",
         message: expect.stringContaining("is not there"),
      },
   });

   write({ "orders.malloy": `${ORDERS}\nsource: more is orders` });
   await save();
   expect(await ask(count("more"))).toMatchObject(LIVE);

   await stand.server.seed();
   await reload();
   expect(await ask(count("customers"), "customers.malloy")).toMatchObject({
      rows: ['{"n":2}'],
   });
}, 60_000);

it("refuses only the file whose SQL text the database refuses, until a save corrects it", async () => {
   const text = (sql: string) =>
      `source: texts is warehouse.sql("""${sql}""") extend { measure: n is count() }`;
   await open({
      "orders.malloy": ORDERS,
      "texts.malloy": text("SELECT nope(1) AS a"),
   });
   expect(await ask(count("orders"))).toMatchObject(LIVE);
   expect(await ask(count("texts"), "texts.malloy")).toMatchObject({
      refused: {
         name: "Error",
         message: expect.stringContaining("refuses a SQL text"),
      },
   });
   // The operator is told why.
   const [{ message }] = environment().getUnreadTables();
   expect(message).toContain("nope");

   write({ "texts.malloy": text("SELECT 1 AS a") });
   await save();
   expect(await ask(count("texts"), "texts.malloy")).toMatchObject({
      rows: ['{"n":1}'],
   });
}, 60_000);

it("stays as it is when a reload cannot read a table that it could read before", async () => {
   await open({ "orders.malloy": ORDERS, "customers.malloy": CUSTOMERS });
   const before = await now();
   await stand.server.warehouse.runSQL("DROP TABLE customers");
   expect(await messageOf(reload())).toContain("answers as before");
   expect(await now()).toBe(before);
   expect(await ask(count("orders"))).toMatchObject(LIVE);
}, 60_000);

it("answers from its manifest's tables, through a reload, a change of the location and its removal", async () => {
   await open({ "orders.malloy": ORDERS });
   const file = await manifestFile();
   const patch = (body: object) =>
      environment().updatePackage(PKG, { name: PKG, ...body });
   await patch({ manifestLocation: file });
   expect(await ask(all("by_region"))).toMatchObject(STORED);
   await reload();
   expect(await ask(all("by_region"))).toMatchObject(STORED);

   const before = await now();
   expect(
      await messageOf(patch({ manifestLocation: `${file}.none` })),
   ).toBeDefined();
   expect(await now()).toBe(before);
   expect((await now()).getManifestLocation()).toBe(file);
   expect(
      JSON.parse(fs.readFileSync(path.join(folder, "publisher.json"), "utf8")),
   ).toMatchObject({ manifestLocation: file });

   await patch({ manifestLocation: null });
   expect(await ask(all("by_region"))).toMatchObject(LIVE);
}, 60_000);

it("has its publisher.json as it was after a change that it cannot load", async () => {
   await open({ "orders.malloy": ORDERS }, { description: "as written" });
   const file = path.join(folder, "publisher.json");
   const text = `${fs.readFileSync(file, "utf8")}\n\n`;
   fs.writeFileSync(file, text);
   write({ "broken.malloy": "source: broken is nothing" });
   fs.writeFileSync(file, text);
   const patched = environment().updatePackage(PKG, {
      name: PKG,
      queryableSources: "all",
   });
   expect(await messageOf(patched)).toContain("nothing");
   expect(fs.readFileSync(file, "utf8")).toBe(text);
   expect(await ask(count("orders"))).toMatchObject(LIVE);
}, 60_000);

it("answers from what a run built, also after an edit, and live after the tables are gone", async () => {
   await open({ "orders.malloy": ORDERS });
   const database = await runsTables();
   const load = await environment().loadRunManifest({
      packageName: PKG,
      database,
      extracts: {},
      commit: async () => {},
   });
   expect(load).toMatchObject({ loaded: true });
   expect(await ask(all("by_region"))).toMatchObject(STORED);
   write({ "customers.malloy": CUSTOMERS });
   await save();
   expect(await ask(all("by_region"))).toMatchObject(STORED);
   await environment().rebindPackageFromStore(PKG, async () => ({
      database: {},
      extracts: {},
   }));
   expect(await ask(all("by_region"))).toMatchObject(LIVE);
}, 60_000);

it("is let go with the package", async () => {
   await open({ "orders.malloy": ORDERS });
   await environment().unloadPackage(PKG);
   expect(stand.held.versionsOf("e1")).toEqual([]);
}, 60_000);

it("answers as a file at its manifest's location says once there is one", async () => {
   await open({ "orders.malloy": ORDERS });
   const file = await manifestFile();
   const away = `${file}.away`;
   fs.renameSync(file, away);
   await environment().unloadPackage(PKG);
   write({}, { manifestLocation: file });
   await environment().addPackage(PKG);
   expect(await ask(all("by_region"))).toMatchObject(LIVE);
   fs.renameSync(away, file);
   await reload();
   expect(await ask(all("by_region"))).toMatchObject(STORED);
}, 60_000);

it("loads again by itself where the database could not answer for a table", async () => {
   isBusy = true;
   setTransientRetryPolicyForTesting({ firstDelayMs: 100 });
   restore.push(() => setTransientRetryPolicyForTesting(undefined));
   await open({ "orders.malloy": ORDERS });
   expect(await ask(count("orders"))).toMatchObject({
      refused: { message: expect.stringContaining("tried again") },
   });
   isBusy = false;
   const isAnswered = await pollUntil(async () => {
      const answer = await ask(count("orders"));
      return !Object.hasOwn(answer as object, "refused");
   }, 10_000);
   expect(isAnswered).toBe(true);
}, 60_000);

it("reads its tables again on a save after its connection leads elsewhere, and answers from no table there before", async () => {
   await open({ "orders.malloy": ORDERS });
   const database = await runsTables();
   const read = async () => ({ database, extracts: {} });
   await environment().rebindPackageFromStore(PKG, read);
   expect(await ask(all("by_region"))).toMatchObject(STORED);

   const other = path.join(stand.directory, "other.duckdb");
   const setupSQL = `ATTACH '${other}' AS other;
USE other;
CREATE OR REPLACE TABLE orders AS SELECT 'south' AS region, 7 AS added`;
   const warehouse = { name: "warehouse", type: "duckdb" } as const;
   for (const connections of [
      [],
      [{ ...warehouse, duckdbConnection: { setupSQL } }],
   ]) {
      environment().updateConnections(
         buildEnvironmentMalloyConfig(connections, stand.directory),
      );
   }
   expect(await ask(all("by_region"))).toMatchObject({
      rows: ['{"n":1,"region":"south"}'],
      ...LIVE,
   });
   write({
      "orders.malloy": `${ORDERS}\nsource: more is orders extend { measure: added_sum is added.sum() }`,
   });
   await save();
   expect(await ask("run: more -> { aggregate: added_sum }")).toMatchObject({
      rows: ['{"added_sum":7}'],
   });
}, 60_000);

it("gives way to its first published version, and to nothing when it is deleted", async () => {
   await open({ "orders.malloy": ORDERS });
   await environment().deletePackage(PKG);
   expect(stand.held.versionsOf("e1")).toEqual([]);

   const placed = environment().packageRoot("placed");
   writePackageFiles(
      placed,
      { "orders.malloy": ORDERS },
      { manifest: { name: "placed" } },
   );
   await environment().addPackage("placed");
   expect(stand.held.versionsOf("e1")).toHaveLength(1);
   const next = path.join(stand.directory, "next");
   writePackageFiles(
      next,
      { "orders.malloy": ORDERS },
      { manifest: { name: "placed", version: "1.0.0" } },
   );
   await environment()
      .getVersionService()!
      .publish(
         "placed",
         async (folder) => fs.promises.cp(next, folder, { recursive: true }),
         { sourceLocation: next, promotion: "on-publish" },
      );
   expect(stand.held.versionsOf("e1").map(({ row }) => row.versionId)).toEqual([
      "1.0.0",
   ]);
   const loaded = await environment().getPackage(parsePackageName("placed"));
   expect(loaded.getVersionId()).toBe("1.0.0");
}, 60_000);

it("keeps the text it loaded while a run's tables are bound over an edit, and answers from them once it is loaded", async () => {
   await open({ "orders.malloy": ORDERS });
   const database = await runsTables();
   write({ "orders.malloy": `${ORDERS}\nsource: added is orders` });
   const load = await environment().loadRunManifest({
      packageName: PKG,
      database,
      extracts: {},
      commit: async () => {},
   });
   expect(load).toMatchObject({ loaded: true });
   // No model over the tables can be made of a text that is not there any more.
   expect(await ask(all("by_region"))).toMatchObject(LIVE);
   expect(await ask(count("added"))).not.toHaveProperty("rows");
   await save();
   expect(await ask(all("by_region"))).toMatchObject(STORED);
   expect(await ask(count("added"))).toMatchObject({ rows: ['{"n":3}'] });
}, 60_000);

it("answers from the tables that a run of its own builds, through a save and a reload", async () => {
   await open({ "orders.malloy": ORDERS });
   expect(await ask(all("by_region"))).toMatchObject(LIVE);
   expect(await stand.server.build(PKG)).toMatchObject({
      status: "MANIFEST_FILE_READY",
      failures: [],
   });
   expect(await ask(all("by_region"))).toMatchObject(STORED);
   for (const again of [save, reload]) {
      write({ "customers.malloy": `${CUSTOMERS}\n// ${again.name}` });
      await again();
      expect(await ask(all("by_region"))).toMatchObject(STORED);
   }
}, 60_000);

it.each([
   ["watched, on a save", true, save],
   ["in the environment's folder, on a reload", false, reload],
])(
   "builds the text as it was edited, for a package that is %s",
   async (_, isWatched, again) => {
      if (isWatched) await open({ "orders.malloy": ORDERS });
      else {
         folder = path.join(environment().getEnvironmentPath(), PKG);
         write({ "orders.malloy": ORDERS });
         await environment().addPackage(PKG);
      }
      const nameOf = ({ built }: { built: string[] }) =>
         built.map((each) => each.split(" ")[0]);
      expect(nameOf(await stand.server.build(PKG))).toEqual(["by_region"]);
      const edited = ORDERS.replace(
         "source: by_region is",
         "source: renamed is",
      );
      write({
         "orders.malloy": edited.replace(
            "aggregate: n }",
            "aggregate: twice is n * 2 }",
         ),
      });
      await again();
      expect(await stand.server.build(PKG)).toMatchObject({
         status: "MANIFEST_FILE_READY",
         built: [expect.stringMatching(/^renamed /)],
         failures: [],
      });
      const answer = await ask(all("renamed"));
      expect(answer).toMatchObject(STORED);
      expect(JSON.stringify(answer)).toContain("twice");
   },
   60_000,
);

/** The rows of a data file before, and after each change of its columns. */
const BEFORE = "SELECT * FROM (VALUES (5, 'a'), (7, 'b')) t(v, w)";
const CHANGES = {
   "a column of another type": {
      rows: "SELECT * FROM (VALUES ('five', 'a'), ('7', 'b')) t(v, w)",
      use: "",
      gives: ['{"v":"five","w":"a"}', '{"v":7,"w":"b"}'].sort(),
   },
   "a new column": {
      rows: "SELECT * FROM (VALUES (5, 'a', 1), (7, 'b', 2)) t(v, w, extra)",
      use: "extend { dimension: twice is extra * 2 }",
      gives: [
         '{"extra":1,"twice":2,"v":5,"w":"a"}',
         '{"extra":2,"twice":4,"v":7,"w":"b"}',
      ],
   },
   "a column less": {
      rows: "SELECT * FROM (VALUES (5), (7)) t(v)",
      use: "",
      gives: ['{"v":5}', '{"v":7}'],
   },
} as const;
const FORMATS = {
   csv: "FORMAT csv, HEADER",
   json: "FORMAT json",
   parquet: "FORMAT parquet",
   xlsx: "FORMAT xlsx, HEADER true",
};

describe.each(Object.entries(FORMATS))("over its own %s file", (type, how) => {
   const put = async (rows: string) => {
      fs.mkdirSync(path.join(folder, "data"), { recursive: true });
      const file = path.join(folder, "data", `t.${type}`);
      fs.rmSync(file, { force: true });
      const writer = await DuckDBInstance.create(":memory:");
      const connection = await writer.connect();
      if (type === "xlsx") await connection.run("INSTALL excel; LOAD excel");
      await connection.run(`COPY (${rows}) TO '${file}' (${how})`);
      connection.closeSync();
      writer.closeSync();
   };
   const model = (use = "") => ({
      "orders.malloy": `source: t is duckdb.table('data/t.${type}') ${use}
source: by_text is duckdb.sql("SELECT * FROM 'data/t.${type}'") ${use}`,
   });

   it.each(Object.entries(CHANGES))(
      "answers its rows after a save of %s, with the model or alone",
      async (_, { rows, use, gives }) => {
         for (const isAlone of [false, true]) {
            await put(BEFORE);
            if (isAlone) await reload();
            else await open(model());
            await put(rows);
            // Alone: nothing else of the package changed.
            if (!isAlone) write(model(use));
            await save();
            for (const source of ["t", "by_text"]) {
               const { rows: found } = (await ask(all(source))) as {
                  rows: string[];
               };
               // A format says on its own how large an integer is, and so how it is written.
               expect(
                  found.map((row) => row.replace(/"(\d+)"/g, "$1")).sort(),
               ).toEqual(
                  // Alone, the model says nothing of the new column.
                  gives.map((row) =>
                     isAlone ? row.replace(/"twice":\d+,/, "") : row,
                  ),
               );
            }
            write(model());
         }
      },
      60_000,
   );
});
