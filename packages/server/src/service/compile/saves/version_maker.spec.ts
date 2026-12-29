// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import type { TableSourceDef } from "@malloydata/malloy";
import { afterAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import {
   PackageLoadPool,
   type MakeSavesJob,
} from "../../package/load/package_load_pool";
import { withSettings } from "../../../test_helpers/settings_env";
import {
   measurePackageLoad,
   packageLoadTimes,
} from "../../../package_load_metrics";
import { describeOutputTypes } from "../../extracts/describe_extract";
import { Capture, type NativeTypeReader } from "../../inputs/capture";
import { nativeTypes } from "../../inputs/read_inputs";
import { withPackageLoadDeadline } from "../../sessions/package_load_deadline";
import type { GivenInput } from "./given_schemas";
import type { SavesJob } from "./make_saves";
import { SaveStore } from "./save_store";
import { captureVersion } from "./version_capture";
import { VersionFiles } from "./version_file";
import { VersionMaker, type VersionToMake } from "./version_maker";
import type { WantedTypes } from "./whole_saves";

const root = fs.mkdtempSync(path.join(os.tmpdir(), "version-maker-"));
const pools: PackageLoadPool[] = [];
afterAll(async () => {
   await Promise.all(pools.map((pool) => pool.shutdown()));
   fs.rmSync(root, { recursive: true, force: true });
});

function poolOf(size: number, jobTimeoutMs?: number): PackageLoadPool {
   const pool = new PackageLoadPool(size, undefined, { jobTimeoutMs });
   pools.push(pool);
   return pool;
}

const on = { connection: "wh", dialect: "postgres" };
const ORDERS: GivenInput = {
   ...on,
   kind: "table",
   name: "shop.orders",
   schema: {
      type: "table",
      name: "wh:shop.orders",
      tablePath: "shop.orders",
      ...on,
      fields: [
         { type: "number", name: "id", numberType: "integer" },
      ] as TableSourceDef["fields"],
   },
};

let folders = 0;
/** A version whose two files import one another's text; `extra` is its own. */
function versionOf(
   packageName: string,
   directory: string,
   changes: Partial<VersionToMake> & { extra?: string } = {},
): VersionToMake {
   const { extra = "", ...rest } = changes;
   const folder = path.join(root, `v-${folders++}`);
   fs.mkdirSync(folder);
   const files = {
      "base.malloy": `source: orders is wh.table('shop.orders') extend { measure: n is count() }`,
      "mart.malloy": `import "base.malloy"\nsource: mart is orders extend { where: id > 1 }\n${extra}`,
   };
   for (const [file, text] of Object.entries(files)) {
      fs.writeFileSync(path.join(folder, file), text);
   }
   const job: SavesJob = {
      folder,
      directory,
      paths: Object.keys(files),
      inputs: [ORDERS],
      connections: [{ name: "wh", dialect: on.dialect }],
      queriesLimited: false,
   };
   return {
      environmentName: "env",
      packageName,
      job,
      contentHash: folder,
      ...rest,
   };
}

const filesOf = (directory: string) =>
   Object.fromEntries(
      fs
         .readdirSync(directory)
         .filter((name) => name !== "versions")
         .map((name) => [name, fs.statSync(path.join(directory, name)).ino]),
   );

describe("the maker of versions", () => {
   it("makes the same with one worker and with four", async () => {
      const results = [];
      for (const workers of [1, 4]) {
         const directory = path.join(root, `workers-${workers}`);
         const maker = new VersionMaker(poolOf(workers));
         const made = await Promise.all(
            ["a", "b", "c", "d", "e"].map((name) =>
               maker.make(
                  versionOf(name, directory, {
                     extra: `source: ${name} is mart`,
                     contentHash: name,
                  }),
               ),
            ),
         );
         const versions = new VersionFiles(directory);
         results.push({
            made,
            files: await Promise.all(made.map(({ key }) => versions.get(key!))),
            saves: [...(await new SaveStore(directory).list()).keys()].sort(),
         });
      }
      expect(results[1]).toEqual(results[0]!);
      const [{ made, files, saves }] = results;
      expect(made.every(({ key }) => key !== undefined)).toBe(true);
      expect(files[0]).toMatchObject({ found: true, gone: [] });
      // One for the file they share, and one for each version's own.
      expect(saves).toHaveLength(6);
   }, 60_000);

   it("writes the listing that its saves give, and fails only the version whose listing fails", async () => {
      const directory = path.join(root, "listed");
      const maker = new VersionMaker(poolOf(1));
      const [listed, failed] = await Promise.all([
         maker.make(
            versionOf("one", directory, {
               list: async ({ made }) => ({ files: made.length }),
            }),
         ),
         maker.make(
            versionOf("two", directory, {
               list: async () => {
                  throw new Error("no listing");
               },
            }),
         ),
      ]);
      expect(await new VersionFiles(directory).get(listed!.key!)).toMatchObject(
         { version: { listing: { files: 2 } } },
      );
      expect(failed).toMatchObject({
         key: undefined,
         why: { message: "no listing" },
      });
   });

   it("compiles a text once for two versions of a package, asked for together", async () => {
      const directory = path.join(root, "shared");
      const pool = poolOf(2);
      const written: Record<string, number>[] = [];
      const maker = new VersionMaker({
         makeSaves: async (request) => {
            const answer = await pool.makeSaves(request);
            written.push(filesOf(directory));
            return answer;
         },
      });
      const made = await Promise.all(
         [1, 2].map(() =>
            maker.make(versionOf("shop", directory, { background: true })),
         ),
      );
      // A save that is made again is another file on the disk.
      expect(Object.keys(written[0]!)).toHaveLength(2);
      expect(written[1]).toEqual(written[0]!);
      // They are two versions, with a file each.
      expect(made[0]!.key).not.toBe(made[1]!.key);
   }, 30_000);

   it("runs packages side by side, and the background versions of one in turn", async () => {
      const running: string[] = [];
      const ends = new Map<string, () => void>();
      const maker = new VersionMaker({
         makeSaves: ({ job }: MakeSavesJob) => {
            const { folder } = job as SavesJob;
            running.push(folder);
            return new Promise((_, reject) =>
               ends.set(folder, () => reject(new Error("over"))),
            );
         },
      });
      const background = true;
      const first = versionOf("shop", root, { background });
      const second = versionOf("shop", root, { background });
      const other = versionOf("other", root, { background });
      const elsewhere = versionOf("shop", root, {
         background,
         environmentName: "elsewhere",
      });
      // Somebody waits for this one.
      const wanted = versionOf("shop", root);
      const folders = (...versions: VersionToMake[]) =>
         versions.map(({ job }) => job.folder);
      const all = [first, second, other, elsewhere, wanted];
      const made = all.map((version) => maker.make(version));
      await Bun.sleep(0);
      expect(running.sort()).toEqual(
         folders(first, other, elsewhere, wanted).sort(),
      );
      // The next one starts when this one ends, though it failed.
      ends.get(first.job.folder)!();
      expect(await made[0]!).toMatchObject({ why: new Error("over") });
      await Bun.sleep(0);
      expect(running.at(-1)).toBe(second.job.folder);
      for (const { job } of all) ends.get(job.folder)!();
      await Promise.all(made);
   });

   it("cancels a version that runs, one that waits for a worker and one that waits for its turn", async () => {
      const directory = path.join(root, "cancelled");
      const maker = new VersionMaker(poolOf(1));
      const cancels = [0, 1, 2].map(() => new AbortController());
      const [{ signal }, second, third] = cancels as [
         AbortController,
         AbortController,
         AbortController,
      ];
      let reading = () => {};
      const started = new Promise<void>((resolve) => (reading = resolve));
      const background = true;
      const running = versionOf("shop", directory, {
         background,
         signal,
         read: () => {
            reading();
            return new Promise(() => {});
         },
      });
      const lacking = { ...running, job: { ...running.job, inputs: [] } };
      const made = [maker.make(lacking)];
      await started;
      for (const version of [
         versionOf("other", directory, { signal: second.signal }),
         versionOf("shop", directory, { background, signal: third.signal }),
         versionOf("shop", directory, { background }),
      ]) {
         made.push(maker.make(version));
      }
      for (const i of [2, 1, 0]) cancels[i]!.abort(new Error(`gone ${i}`));
      for (const i of [0, 1, 2]) {
         expect(await made[i]!).toEqual({
            key: undefined,
            why: new Error(`gone ${i}`),
         });
      }
      // The one behind them is made, on a new worker.
      expect(await made[3]!).toMatchObject({ key: expect.any(String) });
   }, 30_000);

   it("stops with the package load it is made in, at that load's deadline too", async () => {
      const directory = path.join(root, "deadline");
      const maker = new VersionMaker(poolOf(1));
      const version = versionOf("shop", directory, {
         read: () => new Promise(() => {}),
      });
      const lacking = { ...version, job: { ...version.job, inputs: [] } };
      await withSettings(
         { env: { PUBLISHER_PACKAGE_LOAD_TIMEOUT_MS: "300" } },
         async () => {
            let made: ReturnType<typeof maker.make> | undefined;
            const load = withPackageLoadDeadline("shop", async () => {
               made = maker.make(lacking);
               await made;
            });
            await expect(load).rejects.toThrow("packageLoad.timeoutMs");
            expect(await made).toMatchObject({
               key: undefined,
               why: { setting: "packageLoad.timeoutMs" },
            });
         },
      );
      expect(await maker.make(versionOf("shop", directory))).toMatchObject({
         key: expect.any(String),
      });
   }, 30_000);

   it("says why a version has no file, and makes the others", async () => {
      const directory = path.join(root, "failing");
      const maker = new VersionMaker(poolOf(2, 1_500));
      const lacking = { ...versionOf("x", directory).job, inputs: [] };
      const [good, slow, away, refused, gone, broken] = await Promise.all([
         maker.make(versionOf("good", directory)),
         maker.make(
            versionOf("slow", directory, {
               job: lacking,
               read: () => new Promise(() => {}),
            }),
         ),
         maker.make(
            versionOf("away", directory, {
               job: lacking,
               read: () => Promise.reject(new Error("the database is away")),
            }),
         ),
         maker.make(versionOf("refused", directory, { job: lacking })),
         maker.make(
            versionOf("gone", directory, {
               job: { ...lacking, inputs: [ORDERS], paths: ["none.malloy"] },
            }),
         ),
         maker.make(versionOf("broken", directory, { extra: "source: a is" })),
      ]);
      expect(good).toMatchObject({ key: expect.any(String) });
      expect(slow).toMatchObject({
         key: undefined,
         why: { name: "PackageLoadTimeoutError" },
      });
      if (slow!.key !== undefined) throw new Error("it has a file");
      expect(slow!.why.message).toContain("packageLoad.jobTimeoutMs");
      expect(away).toMatchObject({
         why: { message: "the database is away" },
      });
      expect(gone).toMatchObject({
         why: {
            message:
               "Some files have no save. none.malloy: The package has no such file.",
         },
         saves: { inputs: [ORDERS] },
      });
      // What follows from the text or from an input is in the version's file.
      const versions = new VersionFiles(directory);
      for (const [made, state] of [
         [refused, "refused"],
         [broken, "failed"],
      ] as const) {
         expect(await versions.get(made!.key!)).toMatchObject({
            version: {
               files: [
                  { state: made === refused ? state : "saved" },
                  { state },
               ],
            },
         });
      }
   }, 60_000);

   it("gives the inputs it read, and the saves when the disk refuses the version's file", async () => {
      const directory = path.join(root, "read");
      const maker = new VersionMaker(poolOf(1));
      const version = versionOf("shop", directory);
      const made = await maker.make({
         ...version,
         job: { ...version.job, inputs: [] },
         read: async () => ({ inputs: [ORDERS], connections: [] }),
      });
      expect(made).toMatchObject({
         key: expect.any(String),
         saves: { inputs: [ORDERS] },
      });
      // The folder of the version files cannot be made where a file is.
      const full = path.join(root, "full");
      fs.mkdirSync(full);
      fs.writeFileSync(path.join(full, "versions"), "");
      expect(await maker.make(versionOf("shop", full))).toMatchObject({
         key: undefined,
         why: { code: expect.any(String) },
         saves: { made: [{ state: "saved" }, { state: "saved" }] },
      });
   }, 30_000);
});

describe("a capture on a worker, whose plan asks for types", () => {
   const pool = poolOf(1);
   let folder = 0;

   /**
    * Captures a stored table, its types read by `read`, whose `real` answers at once.
    * `answered`: a job has ended. `waitMs`: how long one waits for the types.
    */
   async function capture(
      read: (
         real: () => ReturnType<NativeTypeReader["tables"]>,
      ) => ReturnType<NativeTypeReader["tables"]>,
      {
         answered = () => {},
         waitMs,
      }: { answered?: () => void; waitMs?: number } = {},
   ) {
      const at = path.join(root, `capture-${folder++}`);
      fs.mkdirSync(at);
      fs.writeFileSync(
         path.join(at, "m.malloy"),
         `source: s is wh.table('t')
#(materialize) name="kept"
source: kept is s -> { group_by: id }
`,
      );
      const db = new DuckDBConnection("wh", path.join(at, "wh.duckdb"));
      let jobs = 0;
      let reads = 0;
      try {
         await db.runSQL("CREATE TABLE t (id INT)");
         const real = nativeTypes(async () => db, describeOutputTypes);
         const held = await real.tables([{ connectionName: "wh", table: "t" }]);
         const result = await captureVersion({
            capture: new Capture(async () => db),
            pool: {
               makeSaves: async (request) => {
                  jobs++;
                  const answer = await pool.makeSaves({
                     ...request,
                     packageName: "p",
                     read: (missing) =>
                        request.read(
                           Array.isArray(missing) || waitMs === undefined
                              ? missing
                              : { ...(missing as WantedTypes), waitMs },
                        ),
                  });
                  answered();
                  return answer;
               },
            },
            job: {
               folder: at,
               directory: path.join(at, ".saves"),
               paths: ["m.malloy"],
               connections: [{ name: "wh", dialect: "duckdb" }],
               queriesLimited: false,
               storedTables: {
                  materialization: null,
                  versionScoped: false,
                  extractReaderStored: [],
                  version: { id: "1.0.0" },
               },
            },
            types: {
               ...real,
               tables: () => {
                  reads++;
                  return read(async () => held);
               },
            },
            published: "now",
         });
         if ("refused" in result) throw new Error(JSON.stringify(result));
         return { ...result, jobs, reads };
      } finally {
         await db.close();
      }
   }

   it("plans in a second job over types that come once the first has ended", async () => {
      const inTime = await capture((real) => real());
      let end = () => {};
      const ended = new Promise<void>((resolve) => (end = resolve));
      const late = await capture((real) => ended.then(real), {
         answered: end,
      });
      expect([inTime.jobs, inTime.reads]).toEqual([1, 1]);
      expect([late.jobs, late.reads]).toEqual([2, 1]);
      expect(late.saves.storedTables).toEqual(inTime.saves.storedTables);
      expect(late.saves.askedTables).toEqual(inTime.saves.askedTables);
      expect(late.saves.inputs).toEqual(inTime.saves.inputs);
      expect(late.knownText).toBe(inTime.knownText);
   }, 60_000);

   it("counts the wait for types in neither the compile nor the plan", async () => {
      const WAIT = 2_000;
      const broken = new Error("the read broke");
      const slow = async <T>(then: () => Promise<T>) => {
         await new Promise((resolve) => setTimeout(resolve, WAIT));
         return then();
      };
      /** How much of the worker's time is not the compile's. */
      const waited = async (load: () => Promise<unknown>) => {
         let times: ReturnType<typeof packageLoadTimes>;
         const ended = measurePackageLoad(
            "p",
            () => "compilation_error",
            () => {
               times = packageLoadTimes();
               return load();
            },
         );
         await ended.catch((error) => expect(error).toBe(broken));
         return times!.phases.worker! - times!.compileMs!;
      };
      let planMs: number | undefined;
      const read = await waited(async () => {
         ({ planMs } = (
            await capture((real) => slow(real), { waitMs: 9_000 })
         ).saves);
      });
      expect(read).toBeGreaterThan(WAIT - 50);
      expect(planMs).toBeLessThan(WAIT - 50);
      const failed = await waited(() =>
         capture(() => slow(() => Promise.reject(broken)), { waitMs: 9_000 }),
      );
      expect(failed).toBeGreaterThan(WAIT - 50);
   }, 60_000);
});
