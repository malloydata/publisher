// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A version is loaded beside what the server holds of it: a publish and a host's bind
 * write the row first, and only then does the new one answer.
 */

import { afterEach, beforeEach, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import type {
   ResourceRepository,
   Version,
   VersionBindingStore,
} from "../../storage/DatabaseInterface";
import {
   contractServer,
   type ContractServer,
} from "../../test_helpers/contract_server";
import { checksOver, modelsIn } from "../../test_helpers/held_checks";
import type { StartingEnvironment } from "../environment/environment";
import { SaveStore } from "../compile/saves/save_store";
import type { VersionFile } from "../compile/saves/version_file";
import { VersionMaker } from "../compile/saves/version_maker";
import { PackageLoadPool } from "../package/load/package_load_pool";
import { bindAtStart } from "./bind_at_start";
import { HeldVersions } from "./held_versions";
import type { InStore } from "./start_versions";

const FILES = {
   "orders.malloy": `source: orders is warehouse.table('orders') extend {
   measure: n is count()
}
#(materialize)
source: kept is orders -> { group_by: region; aggregate: n }`,
   "customers.malloy": `source: customers is warehouse.table('customers')`,
};
const KEY = ["env-1", "pkg", "1.0.0"] as const;
const NAME = { environmentName: "e1", packageName: "pkg", versionId: "1.0.0" };

let directory: string;
let server: ContractServer;
let pool: PackageLoadPool;
/** The environment, in place of the server's own. */
let led: StartingEnvironment | undefined;
beforeEach(async () => {
   directory = fs.mkdtempSync(path.join(os.tmpdir(), "prepare-"));
   pool = new PackageLoadPool(1);
   led = undefined;
   server = await contractServer();
   await server.publish(FILES);
});
afterEach(async () => {
   await server.close();
   await pool.shutdown();
   fs.rmSync(directory, { recursive: true, force: true });
});

const theRow = async () => (await server.environment.atStart().versions())[0]!;
interface Instead {
   duringJob?: () => Promise<unknown>;
   duringBind?: () => Promise<unknown>;
   inStore?: () => Promise<InStore | undefined>;
}
const holder = async (instead: Instead = {}) => {
   const { checks, held: heldChecks } = await checksOver(server.environment)();
   const held = new HeldVersions({
      models: modelsIn(directory),
      directory,
      maker: new VersionMaker(pool),
      bind: async (...given) => {
         await instead.duringBind?.();
         return bindAtStart(...given);
      },
      checks: () => heldChecks,
      inStore: instead.inStore ?? (async () => undefined),
      pool: {
         makeSaves: async (request) => {
            await instead.duringJob?.();
            return pool.makeSaves(request);
         },
      },
      environment: (name) =>
         name === "e1" ? (led ?? server.environment.atStart()) : undefined,
   });
   return { held, checks };
};
const signal = () => new AbortController().signal;
const recordOf = (held: HeldVersions) =>
   (held.get(NAME) as { record?: unknown } | undefined)?.record;
const thrownBy = (run: Promise<unknown>) =>
   run.then(
      () => undefined,
      (error: unknown) => error as Error,
   );
const published = async (row: Version) => ({
   folder: await server.environment.atStart().folderOf(row),
   accepted: false,
});

it("answers only once it is held, and its checks with it", async () => {
   const { held, checks } = await holder();
   const row = await theRow();
   const publish = await published(row);
   const one = await held.prepare("e1", row, { publish, signal: signal() });
   expect(one.commit.wholeContract).toBeDefined();
   expect(held.get(NAME)).toBeUndefined();
   const judged = () => checks.standing({ environmentId: KEY[0], ...NAME });
   expect(judged()).toBeUndefined();
   await one.hold(row);
   expect(held.get(NAME)).toMatchObject({ state: "loaded", missing: [] });
   expect(judged()).toHaveLength(2);

   // As a host binds another manifest: the tables that the row will name.
   const before = recordOf(held);
   const { status, built } = await server.build();
   expect({ status, built: built.length }).toEqual({
      status: "MANIFEST_FILE_READY",
      built: 1,
   });
   const dropped = await held.prepare("e1", row, { signal: signal() });
   dropped.drop();
   expect(recordOf(held)).toBe(before);
   const next = await held.prepare("e1", row, { signal: signal() });
   expect(next.commit).toEqual({});
   expect(recordOf(held)).toBe(before);
   await next.hold(row);
   const { record } = held.get(NAME) as typeof next.version & {
      state: "loaded";
   };
   expect(Object.keys(record.current.binding.tables)).toHaveLength(1);

   held.releaseAll("e2");
   expect(held.all()).toHaveLength(1);
   held.releaseAll("e1");
   expect(held.all()).toEqual([]);
   expect(judged()).toBeUndefined();
}, 60_000);

it("changes nothing when it fails or is cancelled, and lets the next one begin", async () => {
   const { held } = await holder();
   const row = await theRow();
   const publish = await published(row);
   const first = await held.prepare("e1", row, { publish, signal: signal() });
   await first.hold(row);
   const before = recordOf(held);

   await server.warehouse.runSQL("ALTER TABLE customers RENAME TO hidden");
   const refused = await thrownBy(
      held.prepare("e1", row, { publish, signal: signal() }),
   );
   expect(refused?.name).toBe("InputsRefusedError");
   const gone = new Error("cancelled");
   const cancelled = await thrownBy(
      held.prepare("e1", row, { publish, signal: AbortSignal.abort(gone) }),
   );
   expect(cancelled).toBe(gone);
   expect(recordOf(held)).toBe(before);

   // One that is accepted answers with the rest, and a later try reads what it lacks.
   const partly = await held.prepare("e1", row, {
      publish: { ...publish, accepted: true },
      signal: signal(),
   });
   expect(partly.version).toMatchObject({ uncaptured: true });
   partly.drop();
}, 60_000);

it("is tried again from its row when the store fails on its binding row", async () => {
   const { held } = await holder();
   const row = await theRow();
   const publish = await published(row);
   const prepared = await held.prepare("e1", row, {
      publish,
      signal: signal(),
   });
   if (prepared.version.state !== "loaded") throw new Error("not loaded");
   const { record } = prepared.version;
   record.beginBind = () => async () => {
      throw new Error("the store is away: /its/path");
   };
   await prepared.hold(row);
   const failed = held.get(NAME);
   expect(failed).toMatchObject({ state: "failed", triesAgain: true });
   expect(JSON.stringify(failed)).not.toContain("/its/path");
   held.triedByQuery(NAME);
   await held.tryNow(NAME);
   expect(held.get(NAME)).toMatchObject({ state: "loaded", missing: [] });
}, 60_000);

it("holds a version that nothing is held of when it is asked for", async () => {
   const { held } = await holder({});
   const row = await theRow();
   held.release(NAME);
   const loaded = await held.load("e1", row);
   expect(loaded.record).toBeDefined();
   expect(held.get(NAME)).toMatchObject({ state: "loaded", row });
   expect((await held.load("e1", row)).record).toBe(loaded.record);
}, 60_000);

it("is bound again when a connection was edited before it is held", async () => {
   await server.build();
   const row = await theRow();
   const { held } = await holder();
   const bound = () => {
      const version = held.get(NAME)!;
      if (version.state !== "loaded") throw new Error(version.state);
      return Object.keys(version.record.current.binding.tables);
   };
   await held.load("e1", row);
   expect(bound()).toHaveLength(1);

   const nowhere = server.environment.atStart();
   const boundMeanwhile: string[][] = [];
   nowhere.runTables = async () => {
      boundMeanwhile.push(bound());
      return { from: "runs", tables: {}, extracts: {} };
   };
   for (const viaStart of [false, true]) {
      held.release(NAME);
      led = undefined;
      const edit = () => {
         // The connection leads to a place where nothing was built.
         led = nowhere;
         held.connectionsChanged("e1", new Set(["warehouse"]));
      };
      if (viaStart) {
         const other = await holder();
         await other.held.load("e1", row);
         const { loadedAt: _, ...found } = other.held.get(NAME)!;
         await held.holdFound(async () => {
            edit();
            return { started: [found] };
         });
      } else {
         const prepared = await held.prepare("e1", row, { signal: signal() });
         edit();
         expect(await prepared.hold(row)).toBe(true);
      }
      expect(bound()).toEqual([]);
   }
   expect(boundMeanwhile).toEqual([[], []]);
}, 60_000);

it("stays as it is when a reload's capture reads nothing new", async () => {
   let jobs = 0;
   const { held } = await holder({ duringJob: async () => jobs++ });
   const row = await theRow();
   const publish = { ...(await published(row)), accepted: true };
   await server.warehouse.runSQL("ALTER TABLE customers RENAME TO hidden");
   const partly = await held.prepare("e1", row, { publish, signal: signal() });
   await server.store.deleteVersionContract!(...KEY);
   await partly.hold(row);
   const before = held.get(NAME);
   const jobsBefore = jobs;
   await held.tryNow(NAME);
   expect(jobs).toBeGreaterThan(jobsBefore);
   expect(held.get(NAME)).toBe(before);
}, 60_000);

it("stops waiting for a try once it is cancelled", async () => {
   const inJob = Promise.withResolvers<void>();
   const goOn = Promise.withResolvers<void>();
   const { held } = await holder({
      duringJob: () => (inJob.resolve(), goOn.promise),
   });
   const row = await theRow();
   await server.store.deleteVersionContract!(...KEY);
   held.hold({ environmentName: "e1", row, state: "no_contract" });
   const trying = held.tryNow(NAME);
   await inJob.promise;
   const ends = new AbortController();
   const preparing = thrownBy(held.prepare("e1", row, { signal: ends.signal }));
   const cancelled = new Error("cancelled");
   ends.abort(cancelled);
   expect(await preparing).toBe(cancelled);
   goOn.resolve();
   await trying;
}, 60_000);

it("waits for no database once it is cancelled, and changes nothing then", async () => {
   const inBind = Promise.withResolvers<void>();
   const answers = Promise.withResolvers<void>();
   const instead: Instead = {};
   const { held } = await holder(instead);
   const row = await theRow();
   const publish = await published(row);
   await (
      await held.prepare("e1", row, { publish, signal: signal() })
   ).hold(row);
   const before = held.get(NAME);
   for (const how of [{ publish }, {}]) {
      instead.duringBind = () => (inBind.resolve(), answers.promise);
      const ends = new AbortController();
      const preparing = thrownBy(
         held.prepare("e1", row, { ...how, signal: ends.signal }),
      );
      await inBind.promise;
      const cancelled = new Error("cancelled");
      ends.abort(cancelled);
      expect(await preparing).toBe(cancelled);

      // The next one begins while that database has not answered yet.
      instead.duringBind = undefined;
      const next = await held.prepare("e1", row, { ...how, signal: signal() });
      next.drop();
   }
   answers.resolve();
   await Bun.sleep(100);
   expect(held.get(NAME)).toBe(before);
}, 60_000);

it("ends a try that runs, so that no try answers from the row or the contract of before", async () => {
   let entered: () => Promise<unknown> = async () => {};
   const { held, checks } = await holder({ duringJob: () => entered() });
   const row = await theRow();
   const publish = await published(row);
   await server.warehouse.runSQL("ALTER TABLE customers RENAME TO hidden");
   const partly = await held.prepare("e1", row, {
      publish: { ...publish, accepted: true },
      signal: signal(),
   });
   await server.store.deleteVersionContract!(...KEY);
   await partly.hold(row);
   await server.warehouse.runSQL("ALTER TABLE hidden RENAME TO customers");

   const inJob = Promise.withResolvers<void>();
   const goOn = Promise.withResolvers<void>();
   entered = () => {
      entered = async () => {};
      inJob.resolve();
      return goOn.promise;
   };
   const trying = held.tryNow(NAME);
   await inJob.promise;
   const preparing = held.prepare("e1", row, { publish, signal: signal() });
   goOn.resolve();
   const whole = await preparing;
   await whole.hold(row);
   const { record } = held.get(NAME) as { record?: unknown };
   await trying;
   expect(recordOf(held)).toBe(record);
   expect(held.get(NAME)).toMatchObject({ state: "loaded", missing: [] });
   expect(checks.standing({ environmentId: KEY[0], ...NAME })).toHaveLength(2);
}, 60_000);

it("keeps the compiled models of a version that is published while unused ones are deleted", async () => {
   let asked = 0;
   const rows: Version[] = [];
   const { held } = await holder({
      inStore: async () => {
         asked++;
         return { versions: rows, saves: new Set() };
      },
   });
   const row = await theRow();
   // One that waits for a capture is what makes the deletion run.
   await server.store.deleteVersionContract!(...KEY);
   held.hold({ environmentName: "e1", row, state: "no_contract" });
   const other = { ...row, versionId: "2.0.0", contentHash: "content-2" };
   const publish = await published(row);
   const preparing = held.prepare("e1", other, { publish, signal: signal() });
   const deleting = held.captureWaiting();
   const two = await preparing;
   await Bun.sleep(50);
   expect(asked).toBe(0);
   rows.push(row, other);
   await two.hold(other);
   await deleting;
   expect(asked).toBeGreaterThan(0);
   const { version } = two;
   if (version.state !== "loaded") throw new Error(version.state);
   const { key } = version.record.current.compiled!;
   const files = fs
      .readdirSync(directory, { recursive: true })
      .map(String)
      .filter((file) => file.includes(key));
   expect(files).not.toEqual([]);
}, 60_000);

it("keeps the tables of the manifest before until the row names the new one", async () => {
   const { held } = await holder();
   const repo = server.store as unknown as ResourceRepository &
      Required<VersionBindingStore>;
   expect((await server.build()).status).toBe("MANIFEST_FILE_READY");
   const [run] = await repo.listMaterializations("env-1", "pkg");
   const files = ["one.json", "two.json"].map((name) => {
      const file = path.join(directory, name);
      fs.writeFileSync(
         file,
         JSON.stringify({ entries: run!.manifest!.entries, name }),
      );
      return file;
   });
   const bindTo = async (manifestPath: string, isDropped = false) => {
      const next = await held.prepare(
         "e1",
         { ...(await theRow()), manifestPath },
         { signal: signal() },
      );
      if (isDropped) {
         next.drop();
         return undefined;
      }
      const { version: row } = (await repo.bindVersion(
         ...KEY,
         (await theRow()).contentHash,
         {
            ...next.commit,
            manifestPath,
            hostOwned: true,
         },
      ))!;
      await next.hold(row);
      const { record } = held.get(NAME) as typeof next.version & {
         state: "loaded";
      };
      return record.current.binding;
   };
   const one = (await bindTo(files[0]!))!;
   expect(Object.keys(one.tables)).toHaveLength(1);
   expect(one.manifestDigest).toMatch(/^[0-9a-f]{64}$/);
   const kept = () => repo.getVersionBinding(...KEY);
   expect(await kept()).toMatchObject({ manifestPath: files[0] });
   await bindTo(files[1]!, true);
   expect(await kept()).toMatchObject({ manifestPath: files[0] });
   const two = (await bindTo(files[1]!))!;
   expect(two.manifestDigest).not.toBe(one.manifestDigest!);
   expect(await kept()).toMatchObject({
      manifestPath: files[1],
      manifestDigest: two.manifestDigest!,
   });
}, 60_000);

it("reads no save of a publish on this thread", async () => {
   await server.publish(
      {
         ...FILES,
         "index.malloy": `import "orders.malloy"\nexport { orders }`,
      },
      { version: "2.0.0" },
   );
   const row = (await server.environment.atStart().versions()).find(
      ({ versionId }) => versionId === "2.0.0",
   )!;
   const { held } = await holder();
   const publish = await published(row);
   const read = spyOn(SaveStore.prototype, "get");
   // One of these is read back as it is written, and is the version file.
   const wrote = spyOn(SaveStore.prototype, "put");
   try {
      const one = await held.prepare("e1", row, { publish, signal: signal() });
      if (one.version.state !== "loaded") throw new Error("not loaded");
      const { files } = wrote.mock.calls[0]![1] as VersionFile;
      const keys = files.map(({ key }) => key).sort();
      expect(keys).toHaveLength(3);
      // A load worker lists the version from them.
      const reads = read.mock.calls.map(([key]) => key);
      expect(reads.filter((key) => keys.includes(key))).toEqual([]);
      expect(wrote).toHaveBeenCalledTimes(1);

      one.drop();
   } finally {
      read.mockRestore();
      wrote.mockRestore();
   }
}, 60_000);
