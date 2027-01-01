// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a version's binding row keeps through a restart of the whole server: the
 * tables of its manifest while that cannot be read, and the saved models that answer
 * from its stored tables while their warehouse is away. So neither is lost, and
 * nothing is compiled once the server is ready.
 */

import { afterAll, beforeAll, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import type {
   ResourceRepository,
   StoredVersionBinding,
} from "../../storage/DatabaseInterface";
import { runToSettled } from "../../test_helpers/materialization_service_harness";
import { pollUntil } from "../../test_helpers/poll";
import { installSettings } from "../../test_helpers/settings_env";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { VERSION_OUTPUT, outputsOf } from "../address/compiler_output";
import stated from "../address/compiler_output.json";
import { parseEnvironmentName, VersionRef } from "../core/identity";
import { buildEnvironmentMalloyConfig } from "../connections/connection";
import { MaterializationService } from "../materialization/run/materialization_service";
import { PackageLoadPool } from "../package/load/package_load_pool";
import { EnvironmentStore } from "../server_root/environment_store";
import { holdVersions } from "./server_versions";

/** The plan of stored tables that 0.31.0 to 0.32.5 state. */
const storedTables =
   "bc3d8792f6fc0da08184b9742e679e985f477abbd386ac8299d2fd7c1027d071";
/** What judged an author's SQL in 0.31.0 to 0.32.7. */
const sqlRules = {
   ...stated.sqlRules,
   "duckdb/duckdb_introspection.ts":
      "a569130d6a640ce0cbef815b17ff25f9d7f8fd0b5bc1e964f8a399729d5a338f",
   "duckdb/duckdb_lockdown.ts":
      "f3124a4e73d8d821ed2529f542cec54c4575ceb2edc7c52e7203afbca84ab6ef",
};
/** What 0.32.3 to 0.32.5, and 0.32.6 and 0.32.7, write in the row. */
const OF_0323_ON = {
   "0.32.3": outputsOf({ ...stated, storedTables, planChanges: [], sqlRules })
      .versionOutput,
   "0.32.6": outputsOf({ ...stated, planChanges: [], sqlRules }).versionOutput,
};
/**
 * What 0.31.0 to 0.32.2 write in the row: their own listings, and the key of a
 * model file as it was made then (`changes`).
 */
const OF_EARLIER = outputsOf({
   ...stated,
   storedTables,
   planChanges: [],
   sqlRules,
   changes: stated.changes.slice(0, 1),
   listings: "38af39aed097b5b7a2786a7bdf439a3af282407123bb5bf9903892d51bfbe51b",
}).versionOutput;
const NAME = { environmentName: "Shop", packageName: "sales" };
const VERSION = "1.0.0";
const MODEL = `source: orders is warehouse.table('orders') extend {
   #(rollup) grain=["region"]
   measure: n is count()
}
#(materialize)
source: kept is orders -> { group_by: region; aggregate: n }`;

const WAREHOUSE = {
   name: "warehouse",
   type: "duckdb" as const,
   duckdbConnection: {
      setupSQL:
         "CREATE TABLE IF NOT EXISTS orders AS SELECT * FROM (VALUES ('east'), ('west')) t(region)",
   },
};

let root: string;
let restore = () => {};
const at = (...parts: string[]) => path.join(root, ...parts);
beforeAll(() => {
   root = fs.mkdtempSync(path.join(os.tmpdir(), "binding-row-"));
   writePackageFiles(
      at("sales"),
      { "sales.malloy": MODEL },
      { manifest: { name: "sales", version: VERSION } },
   );
   fs.mkdirSync(at("server"));
   fs.writeFileSync(
      at("server", "publisher.config.json"),
      JSON.stringify({
         environments: [
            {
               name: NAME.environmentName,
               packages: [{ name: "sales", location: at("sales") }],
               connections: [WAREHOUSE],
            },
         ],
      }),
   );
   restore = installSettings({
      cwd: at("server"),
      env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
   }).restore;
});
afterAll(() => {
   restore();
   fs.rmSync(root, { recursive: true, force: true });
});

/** A server from its start to its stop, with `work` done once it is ready. */
async function served<T>(
   work: (server: {
      store: EnvironmentStore;
      repository: ResourceRepository;
      /** The addresses of the stored tables that the version is bound to. */
      bound(): string[];
      /** How many jobs it gave to the compiler since it was ready. */
      compiled(): number;
   }) => Promise<T>,
): Promise<T> {
   const pool = new PackageLoadPool(1);
   const store = new EnvironmentStore(at("server"));
   const { held, stop } = holdVersions(store, {
      pool,
      workers: 1,
      timeoutMs: 60_000,
   });
   void store.start();
   await store.finishedInitialization;
   expect(store.getInitError()).toBeNull();
   const jobs = spyOn(pool, "makeSaves");
   try {
      return await work({
         store,
         repository: store.storageManager.getRepository(),
         bound: () => {
            const version = held.get({ ...NAME, versionId: VERSION });
            if (version?.state !== "loaded") throw new Error(version?.state);
            return Object.keys(version.record.current.binding.tables).sort();
         },
         compiled: () => jobs.mock.calls.length,
      });
   } finally {
      jobs.mockRestore();
      stop();
      for (const each of store.getLoadedEnvironments()) {
         await each.closeAllConnections();
      }
      await store.storageManager.close();
      await pool.shutdown();
   }
}

const environmentId = async (repository: ResourceRepository) =>
   (await repository.getEnvironmentByName(NAME.environmentName))!.id;
const saved = () => {
   const directory = at("server", "publisher_data", ".compiled");
   return (fs.readdirSync(directory, { recursive: true }) as string[])
      .filter((file) => fs.statSync(path.join(directory, file)).isFile())
      .sort();
};
/** The files of the warehouse, which the server keeps in the environment's folder. */
const warehouseFiles = () =>
   (fs.readdirSync(at("server"), { recursive: true }) as string[])
      .filter((file) => path.basename(file).startsWith("warehouse.duckdb"))
      .map((file) => at("server", file));
/** Puts in the warehouse's place what is no database. Answers how to put it back. */
const warehouseAway = () => {
   const all = warehouseFiles().sort((a, b) => a.length - b.length);
   expect(all).not.toEqual([]);
   all.forEach((file, i) => fs.renameSync(file, at(`away.${i}`)));
   const [main] = all;
   fs.writeFileSync(main!, "x".repeat(8192));
   let isAway = true;
   return () => {
      if (!isAway) return;
      isAway = false;
      fs.rmSync(main!, { force: true });
      all.forEach((file, i) => fs.renameSync(at(`away.${i}`), file));
   };
};

let addresses: string[];
let files: string[];

/** Builds the stored tables, and binds the version to what the runs made. */
const buildAll = () =>
   served(async ({ store, repository, bound }) => {
      const runs = new MaterializationService(store);
      const run = await runToSettled(
         runs,
         repository,
         "Shop",
         "sales",
         60_000,
         {
            versionId: VersionRef.parse(VERSION),
         },
      );
      const entries = run.manifest!.entries!;
      addresses = Object.keys(entries).sort();
      expect(addresses).toHaveLength(2);
      await pollUntil(async () => bound().length === 2);
      return entries;
   });

it("keeps the saves over the tables of its own runs while the warehouse is away, and compiles nothing once it is back", async () => {
   const entries = await buildAll();
   fs.writeFileSync(at("manifest.json"), JSON.stringify({ entries }));
   files = saved();
   const warehouseBack = warehouseAway();
   try {
      await served(async ({ store, bound, compiled }) => {
         expect(bound()).toEqual([]);
         expect(saved()).toEqual(files);
         warehouseBack();
         // Taken away and added again: a file that did not open is not tried again.
         const environment = await store.getEnvironment(
            parseEnvironmentName("Shop"),
            false,
         );
         for (const connections of [[], [WAREHOUSE]]) {
            environment.updateConnections(
               buildEnvironmentMalloyConfig(
                  connections,
                  at("server", "publisher_data", "Shop"),
               ),
            );
         }
         // Each edit binds again by itself: a try asked for beside it is unbound again.
         await pollUntil(() => bound().length > 0, 30_000);
         expect(bound()).toEqual(addresses);
         expect(compiled()).toBe(0);
      });
   } finally {
      warehouseBack();
   }
}, 120_000);

it("binds the tables of its manifest while that cannot be read, and compiles nothing", async () => {
   await served(async ({ repository }) => {
      await repository.setVersionManifestPath(
         await environmentId(repository),
         "sales",
         VERSION,
         at("manifest.json"),
      );
   });
   const readable = await served(async ({ bound }) => bound());
   expect(readable).toEqual(addresses);
   // A link to itself: neither a manifest nor its absence.
   fs.renameSync(at("manifest.json"), at("manifest.kept"));
   fs.symlinkSync(at("manifest.json"), at("manifest.json"));
   files = saved();
   await served(async ({ bound, compiled }) => {
      expect(bound()).toEqual(addresses);
      expect(compiled()).toBe(0);
      expect(saved()).toEqual(files);
   });
}, 120_000);

it("keeps its saves while neither the manifest nor the warehouse can be read, through two starts", async () => {
   const warehouseBack = warehouseAway();
   try {
      for (let start = 0; start < 2; start++) {
         await served(async ({ bound }) => {
            expect(bound()).toEqual([]);
            expect(saved()).toEqual(files);
         });
      }
   } finally {
      warehouseBack();
   }
   await served(async ({ bound, compiled }) => {
      expect(bound()).toEqual(addresses);
      expect(compiled()).toBe(0);
      expect(saved()).toEqual(files);
   });
}, 120_000);

it.each(Object.entries(OF_0323_ON))(
   "keeps the saves of a row that %s wrote, and lists only those in use after the next bind",
   async (_, compilerOutput) => {
      const key = async (repository: ResourceRepository) =>
         [await environmentId(repository), "sales", VERSION] as const;
      const rowOf = async (repository: ResourceRepository) =>
         (await repository.getVersionBinding!(...(await key(repository))))!;
      let keys: string[] = [];
      // One that no bind uses any more.
      const other = "0".repeat(64);
      await served(async ({ repository }) => {
         const row = await rowOf(repository);
         const { models, ...rest } = JSON.parse(row.binding);
         keys = models.keys;
         const binding = JSON.stringify({
            ...rest,
            models: { compilerOutput, keys: [...keys, other] },
         });
         expect(
            await repository.putVersionBinding!(...(await key(repository)), {
               ...row,
               binding,
            }),
         ).toBe(true);
      });
      const file = files.find((each) => each.includes(keys[0]!))!;
      const ofOther = file.replaceAll(keys[0]!, other);
      const directory = at("server", "publisher_data", ".compiled");
      fs.mkdirSync(path.dirname(path.join(directory, ofOther)), {
         recursive: true,
      });
      fs.copyFileSync(
         path.join(directory, file),
         path.join(directory, ofOther),
      );
      const both = [...files, ofOther].sort();
      const warehouseBack = warehouseAway();
      try {
         await served(async ({ bound }) => {
            expect(bound()).toEqual([]);
            expect(saved()).toEqual(both);
         });
      } finally {
         warehouseBack();
      }
      await served(async ({ repository, bound, compiled }) => {
         expect(bound()).toEqual(addresses);
         expect(compiled()).toBe(0);
         const { models } = JSON.parse((await rowOf(repository)).binding);
         expect(models.keys).toEqual(keys);
      });
      await served(async () => expect(saved()).toEqual(files));
   },
   120_000,
);

it("does not keep the saves that only a row of an earlier release names, and makes them again at the next bind", async () => {
   const key = async (repository: ResourceRepository) =>
      [await environmentId(repository), "sales", VERSION] as const;
   const rowOf = async (repository: ResourceRepository) =>
      (await repository.getVersionBinding!(...(await key(repository))))!;
   let keys: string[] = [];
   // One that no bind uses any more.
   const other = "0".repeat(64);
   await served(async ({ repository }) => {
      const row = await rowOf(repository);
      const { models, ...rest } = JSON.parse(row.binding);
      keys = models.keys;
      const binding = JSON.stringify({
         ...rest,
         models: { compilerOutput: OF_EARLIER, keys: [...keys, other] },
      });
      expect(
         await repository.putVersionBinding!(...(await key(repository)), {
            ...row,
            binding,
         }),
      ).toBe(true);
   });
   const file = files.find((each) => each.includes(keys[0]!))!;
   const ofOther = file.replaceAll(keys[0]!, other);
   const directory = at("server", "publisher_data", ".compiled");
   fs.mkdirSync(path.dirname(path.join(directory, ofOther)), {
      recursive: true,
   });
   fs.copyFileSync(path.join(directory, file), path.join(directory, ofOther));
   expect(saved()).toEqual([...files, ofOther].sort());
   // A key of then names no save of now, so a start keeps none for such a row:
   // what was saved under it is deleted, though no bind has replaced it yet.
   const ofRow = (file: string) =>
      [...keys, other].some((each) => file.includes(each));
   const withoutRow = files.filter((file) => !ofRow(file));
   expect(withoutRow.length).toBeLessThan(files.length);
   const warehouseBack = warehouseAway();
   try {
      await served(async ({ bound }) => {
         expect(bound()).toEqual([]);
         expect(saved()).toEqual(withoutRow);
      });
   } finally {
      warehouseBack();
   }
   // The next start's bind makes them again, before the server is ready, and
   // the row is this release's.
   await served(async ({ repository, bound }) => {
      expect(bound()).toEqual(addresses);
      expect(saved()).toEqual(files);
      const { models } = JSON.parse((await rowOf(repository)).binding);
      expect(models).toEqual({ compilerOutput: VERSION_OUTPUT, keys });
   });
   await served(async ({ bound, compiled }) => {
      expect(bound()).toEqual(addresses);
      expect(compiled()).toBe(0);
      expect(saved()).toEqual(files);
   });
}, 120_000);

it("deletes the saves that no row names", async () => {
   await served(async ({ repository }) => {
      const key = [await environmentId(repository), "sales", VERSION] as const;
      const row = (await repository.getVersionBinding!(...key))!;
      const { models, ...rest } = JSON.parse(row.binding);
      expect(models.keys.length).toBeGreaterThan(0);
      const without: StoredVersionBinding = {
         ...row,
         binding: JSON.stringify(rest),
      };
      expect(await repository.putVersionBinding!(...key, without)).toBe(true);
   });
   const warehouseBack = warehouseAway();
   try {
      await served(async () => {
         expect(saved().length).toBeLessThan(files.length);
      });
   } finally {
      warehouseBack();
   }
}, 60_000);
