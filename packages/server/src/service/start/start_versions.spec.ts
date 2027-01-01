// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { MalloyConfig } from "@malloydata/malloy";
import {
   afterAll,
   afterEach,
   beforeAll,
   beforeEach,
   describe,
   expect,
   it,
} from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import {
   contractServer,
   type ContractServer,
} from "../../test_helpers/contract_server";
import { SaveStore } from "../compile/saves/save_store";
import { VERSION_OUTPUT, outputsOf } from "../address/compiler_output";
import { compiledVersionKey } from "../address/compiled_model_key";
import stated from "../address/compiler_output.json";
import { VersionFiles } from "../compile/saves/version_file";
import { NO_CHECKS, modelsIn } from "../../test_helpers/held_checks";
import { VersionMaker } from "../compile/saves/version_maker";
import { PackageLoadPool } from "../package/load/package_load_pool";
import { REFUSED_FILES } from "../../test_helpers/refused_files";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { modelsOfRow } from "../extracts/extract_places";
import { bindAtStart } from "./bind_at_start";
import { HeldVersions } from "./held_versions";
import { startVersions } from "./start_versions";

const FILES = {
   "orders.malloy": `source: orders is warehouse.table('orders') extend { measure: n is count() }`,
   "mart.malloy": `import "orders.malloy"
source: mart is warehouse.sql("SELECT region, amount FROM orders")
query: by_region is orders -> { group_by: region; aggregate: n }`,
};

let server: ContractServer;
let pool: PackageLoadPool;
let root: string;
let made: string[] = [];
let directory: string;
const maker = {
   make: (version: Parameters<VersionMaker["make"]>[0]) => {
      made.push(version.packageName);
      return new VersionMaker(pool).make(version);
   },
   write: (...given: Parameters<VersionMaker["write"]>) =>
      new VersionMaker(pool).write(...given),
   buildModels: (...given: Parameters<VersionMaker["buildModels"]>) =>
      new VersionMaker(pool).buildModels(...given),
};

beforeAll(() => {
   root = fs.mkdtempSync(path.join(os.tmpdir(), "start-versions-"));
   pool = new PackageLoadPool(1);
});
afterAll(async () => {
   await pool.shutdown();
   fs.rmSync(root, { recursive: true, force: true });
});
beforeEach(async () => {
   made = [];
   directory = fs.mkdtempSync(path.join(root, "saves-"));
   await publishAlone(FILES);
});
const publishAlone = async (files: Record<string, string>) => {
   server = await contractServer();
   await server.seed();
   await server.publish(files);
};
afterEach(() => server.close());

const start = async (
   changes: Partial<Parameters<typeof startVersions>[0]> = {},
) => {
   const progress: { versions: number; done: number }[] = [];
   const answer = await startVersions({
      hold: NO_CHECKS.hold,
      environments: [server.environment.atStart()],
      inStore: { versions: await rows(), saves: new Set() },
      directory,
      maker,
      workers: 1,
      bind: async () => ({ saves: [] }),
      progress: (now) => void progress.push(now),
      ...changes,
   });
   return { ...answer, progress };
};
const rows = () => server.environment.atStart().versions();
/** The record of the one version, which has to be loaded. */
const recordOf = ({ started }: Awaited<ReturnType<typeof start>>) => {
   const [version] = started;
   if (version?.state !== "loaded") throw new Error(JSON.stringify(version));
   return version.record;
};
/** Keep `contract` as an earlier release did. */
/** Has the version keep `contract` as a 0.30.x server does, in place of its own. */
const keepContract = async (contract: unknown) => {
   await server.store.deleteVersionContract(...KEY);
   await server.store.putCapturedVersionContract(...KEY, {
      contentHash: (await rows())[0]!.contentHash,
      contract: JSON.stringify(contract),
   });
};
const forget = () => fs.rmSync(directory, { recursive: true, force: true });
const KEY = ["env-1", "pkg", "1.0.0"] as const;
const saves = async () => [...(await new SaveStore(directory).list()).keys()];

describe("the versions that a start finds", () => {
   it("are made from their contracts, with no table left in the database, and found by the next start", async () => {
      await server.warehouse.runSQL("DROP TABLE orders");
      const first = await start();
      expect(first.started).toHaveLength(1);
      const record = recordOf(first);
      expect(
         record.current.compiled!.version.files.map(({ path, state }) => [
            path,
            state,
         ]),
      ).toEqual([
         ["mart.malloy", "saved"],
         ["orders.malloy", "saved"],
      ]);
      expect(first.progress).toEqual([
         { versions: 1, done: 0 },
         { versions: 1, done: 1 },
      ]);

      const { contract } = (await server.store.getVersionContract(...KEY))!;
      expect(await server.store.getWholeVersionContract!(...KEY)).toMatchObject(
         { file: `{"schema":${contract!}}`, named: false },
      );
      made = [];
      const second = await start();
      expect(made).toEqual([]);
      expect(recordOf(second).current.compiled).toEqual(
         record.current.compiled,
      );
   });

   it("wait for a capture with no contract, and nothing on disk is deleted then", async () => {
      await start();
      const before = await saves();
      await server.store.deleteVersionContract(...KEY);
      const { started, progress } = await start();
      expect(started).toEqual([
         expect.objectContaining({
            state: "no_contract",
            environmentName: "e1",
         }),
      ]);
      expect(progress).toEqual([{ versions: 1, done: 0 }]);
      expect(await saves()).toEqual(before);
   });

   it("wait for a capture when the contract lacks an input, and are no failure", async () => {
      const contract = await server.contract();
      await keepContract({
         ...contract,
         inputs: contract.inputs.filter(({ kind }) => kind === "sql"),
      });
      const { started, progress } = await start();
      expect(started[0]).toMatchObject({
         state: "lacks_input",
         missing: [{ kind: "table", name: "orders" }],
      });
      expect(progress).toEqual([
         { versions: 1, done: 0 },
         { versions: 0, done: 0 },
      ]);
      expect(await server.store.getWholeVersionContract!(...KEY)).toBeNull();
   });

   it("are bound, and what neither a version nor its bind uses is deleted", async () => {
      const store = new SaveStore(directory);
      const [used, unused] = ["a", "b"].map((c) => c.repeat(64));
      for (const key of [used!, unused!]) await store.put(key, {});
      await new VersionFiles(directory).put("c".repeat(64), {
         contentHash: "old",
         compilerOutput: "old",
         files: [],
         readAt: [],
         dialects: [],
      });
      const asked: string[] = [];
      const answer = await start({
         bind: async ({ row }, record) => {
            asked.push(`${row.versionId} ${!!record.current.compiled}`);
            return { saves: [used!] };
         },
      });
      expect(asked).toEqual(["1.0.0 true"]);
      const { key, version } = recordOf(answer).current.compiled!;
      expect((await saves()).sort()).toEqual(
         [used!, ...version.files.map((file) => file.key)].sort(),
      );
      expect([
         ...(await new VersionFiles(directory).store.list()).keys(),
      ]).toEqual([key]);
   });

   it("are not called whole while a part of the contract is not read, and say so", async () => {
      const contract = await server.contract();
      const strange = { ...contract.inputs[0]!, kind: "graph" };
      await keepContract({
         ...contract,
         inputs: [...contract.inputs, strange],
      });
      const kept = (await server.store.getVersionContract(...KEY))!;
      for (let n = 0; n < 2; n++) {
         const { started } = await start();
         expect(started[0]).toMatchObject({
            state: "loaded",
            unread: [{ why: expect.stringContaining("kind") }],
         });
         expect(await server.store.getVersionContract(...KEY)).toEqual(kept);
         expect(await server.store.getWholeVersionContract!(...KEY)).toBeNull();
         forget();
      }
      // What a compile needs may be what was not read: nothing captures it anew.
      await keepContract({ ...contract, inputs: [strange] });
      expect((await start()).started[0]).toMatchObject({
         state: "contract_unread",
         reason: expect.stringContaining("kind"),
      });
   });

   it("are never held with what no load may serve, made now or found on disk", async () => {
      const environment = server.environment.atStart();
      const contract = await server.contract();
      for (const [name, [text, why]] of Object.entries(REFUSED_FILES)) {
         forget();
         // The files are others, so what their compile read is not kept.
         await keepContract(contract);
         const folder = path.join(root, name);
         writePackageFiles(folder, { ...FILES, "refused.malloy": text });
         const holds: unknown[] = [];
         // Its contract has nothing that Publisher does not allow, so a capture says it.
         const isAsked = text.startsWith("source: forbidden");
         for (const folderOf of [
            async () => folder,
            ...(isAsked
               ? []
               : [() => Promise.reject(new Error("Its file is there."))]),
         ]) {
            const { started } = await start({
               environments: [{ ...environment, folderOf }],
               hold: (...of) => void holds.push(of),
            });
            expect(started[0]).toMatchObject(
               isAsked
                  ? { state: "lacks_input" }
                  : { state: "failed", reason: expect.stringContaining(why) },
            );
            expect(started[0]).not.toHaveProperty("record");
         }
         expect(holds).toEqual([]);
      }
   }, 60_000);

   it("are compiled again when what was kept of them was saved while a key held every connection of the environment", async () => {
      let inputsHash: string | undefined;
      const first = recordOf(
         await start({
            maker: {
               ...maker,
               make: async (version) => {
                  const one = await maker.make(version);
                  if (one.key !== undefined) inputsHash = one.inputsHash;
                  return one;
               },
            },
         }),
      );
      const files = new VersionFiles(directory);
      const [key] = [...(await files.store.list()).keys()];
      const read = await files.get(key!);
      if (!read.found) throw new Error(read.reason);
      const { version } = read;
      // As the release before left it: its file and its models, by the keys of then.
      const [, ...since] = [...stated.changes].reverse();
      const earlier = outputsOf({ ...stated, changes: since.reverse() });
      expect(earlier.versionOutput).not.toBe(VERSION_OUTPUT);
      const store = new SaveStore(directory);
      const old = ["b".repeat(64), "c".repeat(64)];
      for (const each of await saves()) await store.delete(each);
      fs.rmSync(path.join(directory, "versions"), { recursive: true });
      for (const each of old) await store.put(each, {});
      const { contentHash } = version;
      const before = compiledVersionKey({
         contentHash,
         inputsHash: inputsHash!,
         compilerOutput: earlier.versionOutput,
      });
      expect(before).not.toBe(key!);
      await files.put(before, {
         ...version,
         compilerOutput: earlier.versionOutput,
         files: version.files.map((file, i) => ({ ...file, key: old[i]! })),
      });

      made = [];
      const record = recordOf(await start());
      expect(made).toEqual(["pkg"]);
      const now = record.current.compiled!.version.files;
      expect(now).toEqual(first.current.compiled!.version.files);
      for (const { key: of } of now) expect(old).not.toContain(of);
   });

   it.each([
      [
         "other rules for an author's SQL",
         { sqlRules: { ...stated.sqlRules, "core/quoting.ts": "other" } },
      ],
      ["a release before a change of the plan", { planChanges: [] }],
   ])(
      "are listed again when what was kept of them is of %s",
      async (_, then) => {
         await keepContract(await server.contract());
         const folder = path.join(root, "of-other-rules");
         const [text, why] = REFUSED_FILES.expression;
         writePackageFiles(folder, { ...FILES, "refused.malloy": text });
         const environment = server.environment.atStart();
         const hashes: string[] = [];
         const startNow = async () => {
            const { started } = await start({
               environments: [{ ...environment, folderOf: async () => folder }],
               maker: {
                  ...maker,
                  make: async (version) => {
                     const one = await maker.make(version);
                     if (one.key !== undefined) hashes.push(one.inputsHash);
                     return one;
                  },
               },
            });
            return started[0]!;
         };
         const REFUSED = {
            state: "failed",
            reason: expect.stringContaining(why),
         };
         expect(await startNow()).toMatchObject(REFUSED);
         const files = new VersionFiles(directory);
         const [key] = [...(await files.store.list()).keys()];
         const read = await files.get(key!);
         if (!read.found) throw new Error(read.reason);
         const { version } = read;
         // To that release, nothing of it was refused.
         const listing = { ...version.listing, refusals: [] };
         const [inputsHash] = hashes;
         const compilerOutput = outputsOf({ ...stated, ...then }).versionOutput;
         const { contentHash } = version;
         const before = compiledVersionKey({
            contentHash,
            inputsHash: inputsHash!,
            compilerOutput,
         });
         expect(
            compiledVersionKey({
               contentHash,
               inputsHash: inputsHash!,
               compilerOutput: VERSION_OUTPUT,
            }),
         ).toBe(key!);
         fs.rmSync(path.join(directory, "versions"), { recursive: true });
         await files.put(before, { ...version, compilerOutput, listing });
         expect(await startNow()).toMatchObject(REFUSED);
      },
      60_000,
   );

   it("tell a contract that cannot be read from none, and one of a later release from both", async () => {
      await keepContract({ ...(await server.contract()), formatVersion: 999 });
      expect((await start()).started[0]).toMatchObject({
         state: "no_contract",
         laterFormat: { why: expect.any(String) },
      });
      await keepContract({ formatVersion: "one" });
      const environment = server.environment.atStart();
      const unread = { state: "contract_unread", reason: expect.any(String) };
      expect((await start()).started[0]).toMatchObject(unread);
      const down = {
         ...server.store,
         getWholeVersionContract: () => Promise.reject(new Error("/srv/db")),
      } as unknown as typeof server.store;
      const { started, progress } = await start({
         environments: [{ ...environment, contracts: down }],
      });
      expect(started[0]).toMatchObject(unread);
      expect(JSON.stringify(started)).not.toContain("/srv");
      expect(progress).toEqual([{ versions: 1, done: 1 }]);
   });

   it("keep their files when the start is not told of their environment, or not what is in the store", async () => {
      await start();
      const before = await saves();
      expect(before).toHaveLength(2);
      const store = new SaveStore(directory);
      const form = "a".repeat(64);
      await store.put(form, {});
      await start({
         environments: [],
         inStore: { versions: await rows(), saves: new Set([form]) },
      });
      expect((await saves()).sort()).toEqual([...before, form].sort());
      await start({ environments: [], inStore: undefined });
      expect(await saves()).toHaveLength(3);
      await start({
         environments: [],
         inStore: { versions: [], saves: new Set() },
      });
      expect(await saves()).toEqual([]);
   });

   it("have the room of the models of another compiler on a full disk, though a row names them", async () => {
      const store = new SaveStore(directory);
      const old = "a".repeat(64);
      await store.put(old, {});
      const { versionOutput } = outputsOf({ ...stated, changes: ["Another."] });
      const binding = JSON.stringify({
         format: 1,
         models: { compilerOutput: versionOutput, keys: [old] },
      });
      const { started, diskFull } = await start({
         inStore: {
            versions: await rows(),
            saves: new Set(modelsOfRow({ binding })),
         },
         maker: {
            ...maker,
            make: async (version) => {
               if (!(await store.list()).has(old)) return maker.make(version);
               throw Object.assign(new Error("ENOSPC: no space left"), {
                  code: "ENOSPC",
                  syscall: "write",
               });
            },
         },
      });
      expect(diskFull).toBe(false);
      expect(started).toMatchObject([{ state: "loaded" }]);
   });

   it("fail alone, with a reason and no path of the server", async () => {
      const environment = server.environment.atStart();
      const [row] = await rows();
      const other = { ...row!, versionId: "2.0.0" };
      const two = {
         ...environment,
         versions: async () => [row!, other],
         contracts: undefined,
         contractOf: async () => environment.contractOf(row!),
      };
      const gone = await start({
         environments: [
            {
               ...two,
               folderOf: async (version) => {
                  if (version === row) throw new Error("/srv/data is gone");
                  return environment.folderOf(row!);
               },
            },
         ],
      });
      const unbound = await start({
         environments: [two],
         bind: async ({ row: { versionId } }) => {
            if (versionId === "1.0.0") throw new Error("/srv/data");
            return { saves: [] };
         },
      });
      for (const { started } of [gone, unbound]) {
         expect(started.map(({ state }) => state)).toEqual([
            "failed",
            "loaded",
         ]);
         expect(started[0]).toMatchObject({ triesAgain: true });
         expect(JSON.stringify(started[0])).not.toContain("/srv");
      }
      expect(gone.started[0]).toMatchObject({
         reason: expect.stringContaining("files are not on this server"),
      });
      expect(unbound.started[0]).toMatchObject({
         reason: expect.stringContaining("stored tables"),
      });
   });

   it("answer without a table's types, and are whole once the contract has them", async () => {
      await server.close();
      await publishAlone({
         "orders.malloy": `${FILES["orders.malloy"]}
#(materialize)
source: kept is orders -> { group_by: region; aggregate: n }`,
      });
      const contract = await server.contract();
      const { upstreamSchemas, ...untyped } = contract;
      expect(Object.keys(upstreamSchemas!)).toHaveLength(1);
      await keepContract(untyped);
      const addressIn = ({ current }: ReturnType<typeof recordOf>) => {
         const planned = current.compiled!.version.storedTables!;
         if ("failed" in planned) throw new Error(planned.failed);
         return Object.values(planned.tables)[0]!.address;
      };
      for (let n = 0; n < 2; n++) {
         const answer = await start();
         expect(answer.started[0]).toMatchObject({
            state: "loaded",
            missing: [
               { connectionName: "warehouse", asked: "orders", lacks: "types" },
            ],
         });
         expect(addressIn(recordOf(answer))).toEqual({
            untextable: expect.stringContaining("orders"),
         });
         expect(await server.store.getWholeVersionContract!(...KEY)).toBeNull();
      }
      // As once a capture has read them.
      await keepContract(contract);
      const typed = await start();
      expect(typed.started[0]).toMatchObject({ state: "loaded", missing: [] });
      expect(addressIn(recordOf(typed))).not.toHaveProperty("untextable");
      expect(
         await server.store.getWholeVersionContract!(...KEY),
      ).not.toBeNull();
   });

   it("fail for now when a connection of which the contract says nothing does not open", async () => {
      const { started } = await start({ environments: [await away()] });
      expect(started[0]).toMatchObject({
         state: "failed",
         triesAgain: true,
         reason: expect.stringContaining('"warehouse" cannot be opened'),
      });
   });

   it("have all their manifests read before any of them is bound, however slow a warehouse is", async () => {
      const did: string[] = [];
      const environment = {
         ...server.environment.atStart(),
         manifestTables: async (_row: unknown, signal: AbortSignal) => {
            did.push(signal.aborted ? "given up" : "manifest");
            return undefined;
         },
      };
      const many = 40;
      await start({
         environments: Array.from({ length: many }, () => environment),
         bind: async () => {
            did.push("bind");
            await Bun.sleep(5);
            return { saves: [] };
         },
      });
      expect(did).toEqual([
         ...Array.from({ length: many }, () => "manifest"),
         ...Array.from({ length: many }, () => "bind"),
      ]);
   });

   it("are not counted as done when they have no contract, and nothing is read for them here", async () => {
      await server.store.deleteVersionContract(...KEY);
      const calls: string[] = [];
      const counted = new Proxy(server.warehouse, {
         get(target, key) {
            const value = Reflect.get(target, key, target);
            if (typeof value !== "function") return value;
            return (...given: unknown[]) => {
               calls.push(String(key));
               return value.apply(target, given);
            };
         },
      });
      const config = new MalloyConfig({ connections: {} });
      config.wrapConnections(() => ({
         lookupConnection: async (name) => {
            calls.push(`open ${name}`);
            return counted;
         },
      }));
      const environment = {
         ...server.environment.atStart(),
         malloyConfig: () => config,
      };
      const { started, progress } = await start({
         environments: [environment],
         bind: bindAtStart,
      });
      expect(started[0]!.state).toBe("no_contract");
      expect(progress).toEqual([{ versions: 1, done: 0 }]);
      expect(calls).toEqual([]);

      // The same connection counts what a compile that may read it asks.
      const connection = await config.connections.lookupConnection("warehouse");
      await connection.fetchSchemaForTables({ orders: "orders" }, {});
      await connection.fetchSchemaForSQLStruct(
         { connection: "warehouse", selectStr: "SELECT 1 AS one" },
         {},
      );
      await connection.runSQL("SELECT 1");
      expect(calls).toEqual([
         "open warehouse",
         "fetchSchemaForTables",
         "fetchSchemaForSQLStruct",
         "runSQL",
      ]);
   });
});

/** The environment, while its one connection does not open. */
const away = async () => {
   const { connections: _, ...contract } = await server.contract();
   await keepContract({ ...contract, inputs: [] });
   const config = new MalloyConfig({ connections: {} });
   config.wrapConnections(() => ({
      lookupConnection: () => Promise.reject(new Error("at secret.host")),
   }));
   return { ...server.environment.atStart(), malloyConfig: () => config };
};

describe("a version that a start could not load", () => {
   const name = {
      environmentName: "e1",
      packageName: "pkg",
      versionId: "1.0.0",
   };
   const MINUTE = 60_000;
   let environment: Awaited<ReturnType<typeof away>>;
   let held: HeldVersions;
   beforeEach(async () => {
      const whole = await server.contract();
      environment = await away();
      const { started } = await start({ environments: [environment] });
      // Its contract has the inputs again: only the connection is in the way.
      await keepContract(whole);
      held = new HeldVersions({
         models: modelsIn(directory),
         inStore: async () => undefined,
         checks: () => NO_CHECKS,
         directory,
         maker,
         pool,
         bind: async () => ({ saves: [] }),
         environment: () => environment,
      });
      held.hold(started[0]!);
      made = [];
   });
   const settled = async () => {
      for (let i = 0; i < 200 && held.get(name)!.state === "failed"; i++) {
         await Bun.sleep(25);
      }
      return held.get(name)!.state;
   };

   it("is tried by the first query, then by one after a minute", async () => {
      const folderOf = environment.folderOf;
      let tries = 0;
      environment.folderOf = () => {
         tries++;
         return Promise.reject(new Error("The store is away."));
      };
      const now = new Date();
      const later = (ms: number) => new Date(now.getTime() + ms);
      held.triedByQuery(name, now);
      held.triedByQuery(name, later(2 * MINUTE)); // One runs.
      await held.tryNow(name);
      expect(tries).toBe(1);
      expect(held.get(name)).toMatchObject({ state: "failed" });

      held.triedByQuery(name, later(MINUTE - 1));
      await Bun.sleep(50);
      expect(tries).toBe(1);

      environment.folderOf = folderOf;
      held.triedByQuery(name, later(MINUTE));
      expect(await settled()).toBe("loaded");
      expect(made).toEqual(["pkg"]);
   }, 30_000);

   it("is tried at once by a reload, and has a new time", async () => {
      const before = held.get(name)!.loadedAt;
      await Bun.sleep(2);
      const now = await held.tryNow(name);
      expect(now!.state).toBe("loaded");
      expect(now!.loadedAt.getTime()).toBeGreaterThan(before.getTime());
      // It is whole: nothing to try.
      await held.tryNow(name);
      expect(made).toEqual(["pkg"]);
   }, 30_000);

   it("is what a publish made of it, when that ended during the try", async () => {
      const trying = held.tryNow(name);
      const [row] = await rows();
      held.hold({ environmentName: "e1", row: row!, state: "no_contract" });
      await trying;
      expect(held.get(name)!.state).toBe("no_contract");
   }, 30_000);

   it("is held no more once the store has it no more", async () => {
      environment.versions = async () => [];
      expect(await held.tryNow(name)).toBeUndefined();
      expect(held.all()).toEqual([]);
   });
});
