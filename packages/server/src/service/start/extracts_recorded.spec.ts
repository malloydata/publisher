// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What was worked out for a version's extracts is in the version's file. A later job
 * takes it from there, so it makes the same keys and opens no connection for them.
 */

import { afterEach, beforeEach, expect, it, spyOn } from "bun:test";
import type { DuckDBConnection } from "@malloydata/db-duckdb";
import type { MalloyConfig } from "@malloydata/malloy";
import * as fs from "fs";
import * as path from "path";
import { heldLake, type HeldLake } from "../../test_helpers/held_lake";
import { answerTo } from "../../test_helpers/every_query";
import { sandboxesOpenedFor } from "../../test_helpers/sandboxes_opened";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { SaveStore } from "../compile/saves/save_store";
import { type VersionFile, VersionFiles } from "../compile/saves/version_file";
import type { VersionRecord } from "../compile/saves/version_record";
import type { WrittenSave } from "../compile/saves/written_saves";
import { VersionMaker } from "../compile/saves/version_maker";
import type { StartingEnvironment } from "../environment/environment";
import {
   ExtractBinder,
   type ExtractEnvironment,
} from "../extracts/extract_binding";
import { SchemaWaits } from "../extracts/extract_schema_waits";
import type { VersionContract } from "../inputs/contract";
import { asNamed } from "../inputs/contract_config";
import { withModel } from "../package/load_package";
import { Package } from "../package/package";

const NAME = {
   environmentName: "e1",
   packageName: "pkg",
   versionId: "2.0.0",
};
const FILES = {
   "m.malloy": `source: orders is warehouse.table('orders')
#(materialize)
source: kept is orders -> { select: id, amount }
source: raw is origin.table('main.src') extend {
   # label="The number"
   dimension: num is id
}
#(extract) into="lake.src_x"
query: src_x is raw -> { select: num, amount }
source: copied is lake.table('src_x') extend { measure: n is count() }
`,
   "over.malloy": `import "m.malloy"\nsource: over is kept extend {}`,
};

let stand: HeldLake;
let files: Record<string, string>;
/** What each job that writes over stored tables answered. */
let written: WrittenSave[][];
/** The connections that do not open now, and which were asked for. */
let away: Set<string>;
/** The connections whose database accepts a session and then says nothing. */
let silent: Set<string>;
/** One more managed connection, which the environment lists first and no version uses. */
let unused: string | undefined;
let opened: string[];
beforeEach(async () => {
   files = FILES;
   written = [];
   away = new Set();
   silent = new Set();
   unused = undefined;
   opened = [];
   stand = await heldLake(
      (makeSaves) => async (request) => {
         const answer = await makeSaves(request);
         if ("written" in (request.job as object)) {
            written.push(answer as WrittenSave[]);
         }
         return answer;
      },
      () => told(),
      [
         {
            name: "origin",
            type: "duckdb",
            duckdbConnection: {
               setupSQL:
                  "CREATE TABLE IF NOT EXISTS src AS SELECT 1 AS id, 2.5 AS amount, TIMESTAMP '2026-01-02' AS at",
            },
         } as never,
      ],
   );
});
afterEach(() => stand.close());

/** The environment's connections, but for those that are away. */
function told(): Partial<StartingEnvironment> {
   const own = stand?.server.environment.atStart();
   if (!own) return {};
   return {
      ...(unused && {
         extracts: () => {
            const extracts = own.extracts();
            const first = { name: unused, type: "ducklake" } as const;
            return {
               ...extracts,
               connections: () => [first, ...extracts.connections!()],
            };
         },
      }),
      malloyConfig: () => {
         const config = own.malloyConfig();
         const lookupConnection = async (name: string) => {
            opened.push(name);
            if (away.has(name)) throw new Error(`${name} does not answer`);
            if (silent.has(name)) return new Promise<never>(() => {});
            return config.connections.lookupConnection(name);
         };
         return new Proxy(config, {
            get: (target, field) => {
               if (field === "connections") return { lookupConnection };
               const value = Reflect.get(target, field) as unknown;
               return typeof value === "function" ? value.bind(target) : value;
            },
         });
      },
   };
}

async function publish(version: string): Promise<void> {
   const source = path.join(stand.directory, `source-${version}`);
   writePackageFiles(source, files, {
      manifest: {
         name: "pkg",
         version,
         materialization: { scope: "package" },
      },
   });
   await stand.server.environment
      .getVersionService()!
      .publish("pkg", (to) => fs.promises.cp(source, to, { recursive: true }), {
         sourceLocation: source,
         promotion: "on-publish",
         accepted: true,
      });
}

/** The keys that the jobs saved. All that they were asked for are. */
function saved(): string[] {
   const each = written.flat();
   written = [];
   expect(each).toEqual(each.map(({ key }) => ({ key, state: "saved" })));
   return each.map(({ key }) => key).sort();
}

/** Two versions over one stored table, and the keys of what the second one answers with from it. */
async function bound(): Promise<string[]> {
   await publish("1.0.0");
   await stand.server.build();
   await publish("2.0.0");
   const keys = saved();
   expect(keys).toHaveLength(2);
   return keys;
}

/** Has the connections in `names` go away as soon as a bind writes, while `run` runs. */
async function awayAtTheWrite<T>(
   names: string[],
   run: () => Promise<T>,
): Promise<T> {
   const write = VersionMaker.prototype.write;
   const spy = spyOn(VersionMaker.prototype, "write").mockImplementation(
      function (this: VersionMaker, ...of) {
         away = new Set(names);
         opened = [];
         return write.apply(this, of);
      },
   );
   try {
      return await run();
   } finally {
      spy.mockRestore();
   }
}

it.each([["origin"], ["lake"]])(
   "writes the models over stored tables while %s does not open",
   async (name) => {
      const keys = await bound();
      const store = new SaveStore(stand.directory);
      for (const key of keys) await store.delete(key);
      const error = await awayAtTheWrite([name], () => stand.held.rebind(NAME));
      expect(error).toBeUndefined();
      expect(saved()).toEqual(keys);
      expect(opened).toEqual([]);
   },
   60_000,
);

/** The key of the version's file, and what became of each model file. */
function compiled(versionId = "2.0.0") {
   const held = stand.held.all().find(({ row }) => row.versionId === versionId);
   if (held?.state !== "loaded") return held;
   const { key, version } = (held.record as VersionRecord).current.compiled!;
   return { key, files: version.files, holdsTexts: "extracts" in version };
}

async function loseTheVersionFiles(): Promise<void> {
   const { store } = new VersionFiles(stand.directory);
   for (const key of (await store.list()).keys()) await store.delete(key);
}

/** The contract of version 1.0.0 lacks what its extract reads from now on. `isListed`: it still says the dialect there. */
async function loseTheContractOfTheOrigin(isListed = false): Promise<void> {
   const { store } = stand.server;
   const key = ["env-1", "pkg", "1.0.0"] as const;
   const { contentHash, contract } = (await store.getVersionContract(...key))!;
   const said = JSON.parse(contract!) as VersionContract;
   await store.deleteVersionContract(...key);
   await store.putCapturedVersionContract(...key, {
      contentHash,
      contract: JSON.stringify({
         ...said,
         inputs: said.inputs.filter(
            ({ connectionName }) => connectionName !== "origin",
         ),
         connections: said.connections!.filter(
            ({ name }) => isListed || name !== "origin",
         ),
      }),
   });
}

it("works the extracts out again only for a file that reads another table on their connection", async () => {
   const scan = spyOn(Package, "extractsToMakeWith");
   const list = spyOn(Package, "listOnWorker");
   try {
      for (const [version, more, scans] of [
         ["1.0.0", {}, 0],
         // The contract can hold it under a name that only this connection gives.
         [
            "2.0.0",
            { "gone.malloy": "source: gone is lake.table('main.gone')" },
            1,
         ],
      ] as const) {
         files = { ...FILES, ...more };
         await publish(version);
         const before = compiled(version);
         const { files: made } = before as Pick<VersionFile, "files">;
         const over = made.find(({ path }) => path === "over.malloy")!;
         await new SaveStore(stand.directory).delete(over.key!);
         scan.mockClear();
         list.mockClear();
         await stand.restart({ captures: false });
         expect(scan).toHaveBeenCalledTimes(scans);
         // The file has the listing too.
         expect(list).not.toHaveBeenCalled();
         expect(compiled(version)).toEqual(before);
      }
   } finally {
      list.mockRestore();
      scan.mockRestore();
   }
}, 60_000);

it("does not keep the texts of a held version in memory, and gives them on demand", async () => {
   await publish("2.0.0");
   const { key } = compiled() as { key: string };
   const versions = new VersionFiles(stand.directory);
   const read = await versions.get(key);
   expect(read.found && "extracts" in read.version).toBe(false);
   expect(await versions.extractsOf(key)).toMatchObject({
      job: { rewrites: [{ modelPath: "m.malloy" }] },
      targets: [{ kind: "table", connection: "lake", name: "src_x" }],
   });
}, 60_000);

/** What `source` of the held version answers. */
async function answered(source: string, file = "m.malloy") {
   const { loaded } = (await stand.server.environment
      .getVersionService()!
      .getLoaded("pkg", "1.0.0"))!;
   return withModel(loaded, file, (model) =>
      answerTo(
         model!,
         source.includes("{")
            ? `run: ${source}`
            : `run: ${source} -> { select: * }`,
         {},
      ),
   );
}

it("makes a version that has no file without the origin of its extract, as with it", async () => {
   // The one that a build of the helper is of.
   await publish("1.0.0");
   const { built } = await stand.server.build();
   expect(built).toHaveLength(1);
   await stand.held.rebind({ ...NAME, versionId: "1.0.0" });
   await stand.restart({ captures: false });
   const state = async () => {
      const { key } = compiled("1.0.0") as { key: string };
      return {
         compiled: compiled("1.0.0"),
         extracts: await new VersionFiles(stand.directory).extractsOf(key),
         row: (await stand.server.environment.atStart().versions())[0],
         answers: [await answered("orders"), await answered("kept")],
      };
   };
   const before = await state();
   expect(before.answers).toMatchObject([
      { rows: { length: 3 }, servedFrom: null },
      { rows: { length: 3 }, servedFrom: "database" },
   ]);
   await loseTheVersionFiles();
   away = new Set(["origin"]);
   opened = [];
   await stand.restart({ captures: false });
   expect(await state()).toEqual(before);
   // What was just made is held without its long texts, as what is read from its file.
   expect(compiled("1.0.0")).toMatchObject({ holdsTexts: false });
   expect(await stand.restart({ captures: false })).toBe(0);
}, 60_000);

/** Starts again with a limit of 1.5 s, not 30 s, on what one connection takes; `late` hears each time it passes. */
async function startWithShortWaits(late: () => void = () => {}) {
   const { ask } = SchemaWaits.prototype;
   const spy = spyOn(SchemaWaits.prototype, "ask").mockImplementation(
      async function <T>(
         this: SchemaWaits,
         name: string,
         work: () => Promise<T>,
      ) {
         Object.assign(this, { ms: 1_500 });
         try {
            return (await ask.call(this, name, work)) as T;
         } catch (error) {
            late();
            throw error;
         }
      },
   );
   try {
      await stand.restart({ captures: false });
   } finally {
      spy.mockRestore();
   }
}
const CANNOT_OPEN = {
   state: "failed",
   reason: expect.stringContaining(
      'Connection "lake", into which it extracts, cannot be opened now.',
   ),
   triesAgain: true,
};

it("does not hold the start for a database that never answers, and waits for it once", async () => {
   await publish("1.0.0");
   await publish("2.0.0");
   await loseTheVersionFiles();
   silent = new Set(["lake"]);
   const start = Date.now();
   await startWithShortWaits();
   // The limit, and the 5 s that all later waits have together.
   expect(Date.now() - start).toBeLessThan(15_000);
   expect(compiled("1.0.0")).toMatchObject(CANNOT_OPEN);
   expect(compiled("2.0.0")).toMatchObject(CANNOT_OPEN);
   silent = new Set();
   await stand.restart({ captures: false });
   expect(compiled("1.0.0")).toMatchObject({ holdsTexts: false });
   expect(compiled("2.0.0")).toMatchObject({ holdsTexts: false });
}, 60_000);

it("tries a version again whose database answers only after the wait for it", async () => {
   await publish("2.0.0");
   await loseTheVersionFiles();
   silent = new Set(["lake"]);
   await startWithShortWaits(() => silent.clear());
   expect(compiled()).toMatchObject(CANNOT_OPEN);
}, 60_000);

it("names the database that a version waited for, where another is silent too", async () => {
   await publish("2.0.0");
   await loseTheVersionFiles();
   unused = "unused";
   silent = new Set(["unused", "lake"]);
   await startWithShortWaits();
   expect(compiled()).toMatchObject(CANNOT_OPEN);
}, 60_000);

const ORDERED = `source: raw is origin.table('main.src') extend {
   # label="The number"
   dimension: num is id
}
#(extract) into="lake.ranked"
query: ranked is raw -> {
   group_by: num, in_month is at.month
   aggregate: total is amount.sum()
   order_by: total desc
}
source: reader is lake.table('ranked') extend { measure: n is count() }
`;

/** What `extractsToMakeWith` gives for `ORDERED` over `contract`, with `environment` in place of its own. */
async function textsOver(
   contract: VersionContract,
   environment: Partial<ExtractEnvironment>,
   malloyConfig?: () => MalloyConfig,
   table = "main.src",
) {
   const own = {
      ...stand.server.environment.atStart(),
      ...told(),
   } as StartingEnvironment;
   const packagePath = path.join(stand.directory, "ordered");
   writePackageFiles(packagePath, {
      "m.malloy": ORDERED.replace("main.src", table),
   });
   const { extracts } = await Package.extractsToMakeWith(
      { packageName: "pkg", packagePath },
      malloyConfig ?? own.malloyConfig,
      { ...own.extracts(), ...environment },
      contract,
   );
   return extracts;
}
const contractOfOrdered = async () => {
   files = { "m.malloy": ORDERED };
   await publish("2.0.0");
   const { loaded } = (await stand.server.environment
      .getVersionService()!
      .getLoaded("pkg", "2.0.0"))!;
   return structuredClone(loaded.getInputContract()!);
};

it.each([
   [
      "bigquery",
      "standardsql",
      { bigqueryConnection: { defaultProjectId: "p" } },
   ],
   [
      "databricks",
      "databricks",
      {
         databricksConnection: {
            host: "h",
            defaultCatalog: "c",
            defaultSchema: "s",
         },
      },
   ],
   ["duckdb", "duckdb", {}],
   [
      "mysql",
      "mysql",
      { mysqlConnection: { host: "h", port: 3306, database: "d" } },
   ],
   [
      "postgres",
      "postgres",
      { postgresConnection: { host: "h", port: 5432, databaseName: "d" } },
   ],
   [
      "snowflake",
      "snowflake",
      { snowflakeConnection: { account: "a", database: "D", schema: "S" } },
   ],
   [
      "trino",
      "trino",
      { trinoConnection: { server: "http://h:1", catalog: "c", schema: "s" } },
   ],
])(
   "writes a copy of a %s table without that database as with it",
   async (type, dialect, config) => {
      // Each is named as far as its database asks for.
      const table = /^(duckdb|mysql|postgres)$/.test(type)
         ? "main.src"
         : "db.main.src";
      const contract = JSON.parse(
         JSON.stringify(await contractOfOrdered()).replaceAll(
            "main.src",
            table,
         ),
      ) as VersionContract;
      for (const { connectionName, schema } of contract.inputs) {
         if (connectionName === "origin") Object.assign(schema!, { dialect });
      }
      const own = stand.server.environment.atStart();
      const settings = (type?: string) => ({
         connections: () =>
            own.extracts().connections!().map((one) =>
               one.name === "origin"
                  ? ({ ...one, ...config, type } as never)
                  : one,
            ),
      });
      let asked = 0;
      const open = () => {
         const config = own.malloyConfig();
         const lookupConnection = async (name: string) => {
            if (name !== "origin") {
               return config.connections.lookupConnection(name);
            }
            asked++;
            return asNamed(name, dialect);
         };
         return new Proxy(config, {
            get: (target, field) => {
               if (field === "connections") return { lookupConnection };
               const value = Reflect.get(target, field) as unknown;
               return typeof value === "function" ? value.bind(target) : value;
            },
         });
      };
      // With no type it is no connection that the contract can stand for.
      const withIt = await textsOver(contract, settings(), open, table);
      expect(withIt.queries).toHaveLength(1);
      expect(asked).toBeGreaterThan(0);
      away = new Set(["origin"]);
      const without = await textsOver(
         contract,
         settings(type),
         undefined,
         table,
      );
      expect(without).toEqual(withIt);
      const [{ source }] = without.rewrites;
      expect(source).toContain("order_by: total desc");
      expect(source).toContain('# label="The number"');
      expect(source).toContain("in_month is in_month.month");
   },
   60_000,
);

it("serves no version whose contract lacks what its extract reads, until the origin opens", async () => {
   await publish("1.0.0");
   const before = compiled("1.0.0");
   await loseTheContractOfTheOrigin();
   await loseTheVersionFiles();
   away = new Set(["origin"]);
   await stand.restart();
   expect(opened).toContain("origin");
   await expect(answered("orders")).rejects.toThrow("is not loaded");
   // The query began a try, which a restart of this stand does not end.
   const tried = await stand.held.tryNow({ ...NAME, versionId: "1.0.0" });
   expect(tried).toMatchObject({ state: "failed", triesAgain: true });
   away = new Set();
   await stand.restart();
   expect(compiled("1.0.0")).toEqual(before);
   expect(await answered("orders")).toMatchObject({ rows: { length: 3 } });
}, 60_000);

it.each([
   // Its file is another release's, which has no key that this one reads.
   [
      "has a freshness at its root",
      '{"freshness":{},',
      "freshness-key-unknown",
      true,
   ],
   ["is no JSON, beside a file with the record", "{", "publisher.json", false],
] as const)(
   "refuses a version whose publisher.json %s, and tries it no more",
   async (_, start, why, losesFiles) => {
      await publish("1.0.0");
      const { files: made } = compiled("1.0.0") as Pick<VersionFile, "files">;
      const name = { ...NAME, versionId: "1.0.0" };
      const environment = stand.server.environment.atStart();
      const folder = await environment.folderOf(stand.held.get(name)!.row);
      const manifest = path.join(folder, "publisher.json");
      const text = fs.readFileSync(manifest, "utf8");
      fs.writeFileSync(
         manifest,
         text
            .trim()
            .replace("{", start)
            .concat(losesFiles ? "" : "{"),
      );
      const over = made.find(({ path }) => path === "over.malloy")!;
      await new SaveStore(stand.directory).delete(over.key!);
      if (losesFiles) await loseTheVersionFiles();
      const make = spyOn(VersionMaker.prototype, "make");
      const stop = stand.held.bindEvery(5);
      try {
         await stand.restart();
         const refused = stand.held.get(name)!;
         expect(refused).toMatchObject({
            state: "failed",
            isRefused: true,
         });
         const makes = make.mock.calls.length;
         await expect(answered("orders")).rejects.toThrow(why);
         await Bun.sleep(200);
         expect(stand.held.get(name)).toBe(refused);
         expect(make).toHaveBeenCalledTimes(makes);
      } finally {
         stop();
         make.mockRestore();
      }
   },
   60_000,
);

it("makes a version again in the same process once its origin opens", async () => {
   await publish("1.0.0");
   const before = compiled("1.0.0");
   const name = { ...NAME, versionId: "1.0.0" };
   await loseTheContractOfTheOrigin();
   await loseTheVersionFiles();
   away = new Set(["origin"]);
   await stand.restart();
   expect(stand.held.get(name)).toMatchObject({
      state: "failed",
      triesAgain: true,
   });
   away = new Set();
   await stand.held.tryNow(name);
   expect(compiled("1.0.0")).toEqual(before);
}, 60_000);

it("answers for no file that reads what the contract lacks, where that says the origin's dialect, until the origin opens", async () => {
   files = {
      ...FILES,
      "apart.malloy": "source: apart is warehouse.table('orders')",
   };
   await publish("1.0.0");
   const before = compiled("1.0.0");
   await loseTheContractOfTheOrigin(true);
   await loseTheVersionFiles();
   away = new Set(["origin"]);
   await stand.restart();
   for (const source of ["orders", "copied"]) {
      expect(await answered(source)).toMatchObject({
         refused: { message: expect.stringContaining("cannot answer") },
      });
   }
   expect(await answered("apart", "apart.malloy")).toMatchObject({
      rows: { length: 3 },
   });
   away = new Set();
   await stand.restart();
   // A query has it tried again.
   const deadline = Date.now() + 20_000;
   while (Date.now() < deadline) {
      if ("rows" in ((await answered("orders")) as object)) break;
      await Bun.sleep(50);
   }
   expect(await answered("orders")).toMatchObject({ rows: { length: 3 } });
   expect(compiled("1.0.0")).toEqual(before);
}, 60_000);

it.each([
   ["has another shape", { definitions: undefined }],
   [
      "has an own query that does not compile",
      { queries: [{ connection: "lake", target: "src_x", name: "x" }] },
   ],
   [
      "has other texts, which give another key",
      { rewrites: [{ modelPath: "m.malloy", source: FILES["m.malloy"] }] },
   ],
])(
   "makes a lost save again where the file's record %s",
   async (_, wrong) => {
      await publish("2.0.0");
      const before = compiled() as Extract<
         ReturnType<typeof compiled>,
         { key: string }
      >;
      const { store } = new VersionFiles(stand.directory);
      const read = await store.get(before.key);
      if (!read.found) throw new Error(read.reason);
      const file = read.value as VersionFile;
      const { extracts } = file;
      const job = { ...extracts!.job, ...wrong };
      await store.delete(before.key);
      await store.put(before.key, { ...file, extracts: { ...extracts, job } });
      const over = before.files.find(({ path }) => path === "over.malloy")!;
      await new SaveStore(stand.directory).delete(over.key);
      await stand.restart({ captures: false });
      expect(compiled()).toEqual(before);
      expect(await store.get(before.key)).toMatchObject({
         value: { extracts },
      });
   },
   60_000,
);

it("records one sentence for each extract whose query gives no columns", async () => {
   files = {
      ...FILES,
      "bad.malloy": `#(extract) into="lake.bad_x"
query: bad_x is origin.sql("SELECT * FROM gone_marker") -> { select: * }
source: reader is lake.table('bad_x') extend {}`,
   };
   await publish("2.0.0");
   const { key } = compiled() as { key: string };
   const recorded = await new VersionFiles(stand.directory).extractsOf(key);
   expect(recorded!.targets).toContainEqual(
      expect.objectContaining({
         name: "bad_x",
         refused:
            "its extract's query gave no columns when the version was made",
      }),
   );
   expect(JSON.stringify(recorded!.targets)).not.toContain("gone_marker");
}, 60_000);

it("makes the same keys again beside an extract whose own query does not compile", async () => {
   files = {
      ...FILES,
      "bad.malloy": `#(extract) into="lake.bad_x"
query: bad_x is origin.table('main.src') -> { select: not_there }`,
   };
   await publish("2.0.0");
   const before = compiled();
   const { key } = before as { key: string };
   const versions = new VersionFiles(stand.directory);
   const recorded = await versions.extractsOf(key);
   // Compiled with no label of its own, as it was written.
   expect(recorded).toMatchObject({
      job: {
         rewrites: [{ modelPath: "bad.malloy" }, { modelPath: "m.malloy" }],
      },
   });
   expect(before).toMatchObject({
      files: [
         {
            path: "bad.malloy",
            state: "refused",
            inputs: [{ kind: "table", connection: "lake", name: "bad_x" }],
         },
         { path: "m.malloy", state: "saved" },
         { path: "over.malloy", state: "saved" },
      ],
   });
   await loseTheVersionFiles();
   await stand.restart({ captures: false });
   expect(compiled()).toEqual(before);
   expect(await versions.extractsOf(key)).toEqual(recorded);
}, 60_000);

it("compiles no query of an extract at a start or a bind that finds every model", async () => {
   await bound();
   const compiles = spyOn(
      ExtractBinder.prototype as unknown as { compile(): Promise<unknown> },
      "compile",
   );
   try {
      await stand.restart({ captures: false });
      expect(await stand.held.rebind(NAME)).toBeUndefined();
      expect(saved()).toEqual([]);
      expect(compiles).not.toHaveBeenCalled();
   } finally {
      compiles.mockRestore();
   }
}, 60_000);

it("opens no DuckDB for texts that are still made once the scan has failed", async () => {
   files = {
      "m.malloy": `source: raw is duckdb.sql("SELECT 1 AS id")
#(extract) into="lake.own"
query: own is raw -> { select: id }`,
   };
   await publish("2.0.0");
   const { loaded } = (await stand.server.environment
      .getVersionService()!
      .getLoaded("pkg", "2.0.0"))!;
   const packagePath = path.join(stand.directory, "own");
   writePackageFiles(packagePath, files);
   const sandboxes = sandboxesOpenedFor(packagePath);
   const failed = new Error("one of the reads failed");
   type Bases = { base(name?: string): Promise<DuckDBConnection> };
   let goOn!: () => void;
   const hasEnded = new Promise<void>((resolve) => (goOn = resolve));
   let late: Promise<unknown> | undefined;
   const { rerootedTexts } = ExtractBinder.prototype;
   const spies = [
      spyOn(ExtractBinder.prototype, "rerootedTexts").mockImplementation(
         function (this: ExtractBinder) {
            const texts = hasEnded.then(() => rerootedTexts.call(this));
            late ??= texts.catch((error: unknown) => error);
            return texts;
         },
      ),
      // It fails once it has used the sandbox, which the scan then has to close.
      spyOn(ExtractBinder.prototype, "boundFiles").mockImplementation(
         async function (this: ExtractBinder) {
            const { base } = this as unknown as Bases;
            await (await base.call(this, "duckdb")).runSQL("SELECT 1");
            throw failed;
         },
      ),
   ];
   try {
      const own = stand.server.environment.atStart();
      await expect(
         Package.extractsToMakeWith(
            { packageName: "pkg", packagePath },
            own.malloyConfig,
            own.extracts(),
            loaded.getInputContract()!,
         ),
      ).rejects.toBe(failed);
      expect([sandboxes.opened(), sandboxes.open()]).toEqual([1, 0]);
      const asked = spyOn(ExtractBinder.prototype as unknown as Bases, "base");
      spies.push(asked as never);
      goOn();
      await late;
      const lookups = await Promise.allSettled(
         asked.mock.results.map(({ value }) => value as Promise<never>),
      );
      // An instance opens with the first statement on it at the latest.
      for (const lookup of lookups) {
         if (lookup.status === "fulfilled") {
            await (lookup.value as DuckDBConnection).runSQL("SELECT 1");
         }
      }
      expect(sandboxes.opened()).toBe(1);
      expect(asked).toHaveBeenCalledWith("duckdb");
      expect(new Set(lookups.map(({ status }) => status))).toEqual(
         new Set(["rejected"]),
      );
   } finally {
      sandboxes.stop();
      spies.forEach((spy) => spy.mockRestore());
   }
}, 60_000);
