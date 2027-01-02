// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A package's own DuckDB is in memory and closes with its last holder. A reload
 * puts a new copy of the package in place of the one that holds it, and lets go
 * of the old copy half a minute later. The tables stored in that DuckDB, which
 * exist nowhere else, outlive the old copy, also where nothing asked the new one
 * anything meanwhile. They never reach a package that is added, or a version that
 * is published, once the one that held them was unloaded or deleted: it may be
 * another under the same name.
 */

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { parsePackageName } from "../../src/service/core/identity";
import { Environment } from "../../src/service/environment/environment";
import { unrecordedAudit } from "../../src/service/governance/access_record";
import type { MaterializationService } from "../../src/service/materialization/run/materialization_service";
import { runStoreBindingResolverFor } from "../../src/service/materialization/run/run_history";
import type { Package } from "../../src/service/package/package";
import type { ResourceRepository } from "../../src/storage/DatabaseInterface";
import type { DuckDBConnection } from "../../src/storage/duckdb/DuckDBConnection";
import { serviceOverEnvironment } from "../../src/test_helpers/materialization_service_harness";
import { installSettings } from "../../src/test_helpers/settings_env";
import { heldModel } from "../../src/test_helpers/spec_environment";
import { writePackageFiles } from "../../src/test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../src/test_helpers/temp_storage";

const ENV = "e1";
const ENV_ID = "env-1";
const PKG = "pkg";
const VERSION = "1.0.0";
const MODEL = `##! experimental { persistence }
#(materialize) name="kept_t" freshness.window="1h" freshness.fallback="refuse"
source: kept is duckdb.sql("SELECT 1 AS id") -> { group_by: id }
`;

describe("a copy of a package that another replaces", () => {
   let root: string;
   let envPath: string;
   let db: DuckDBConnection;
   let repo: ResourceRepository;
   let env: Environment;
   let service: MaterializationService;
   let restore: () => void;

   const get = (reload = false): Promise<Package> =>
      env.getPackage(parsePackageName(PKG), reload);
   const sql = async (pkg: Package, text: string) =>
      (await (await pkg.getMalloyConnection("duckdb")).runSQL(text)).rows;

   /** What the timers of the replaced copies do once their drain ends. */
   const drain = () =>
      (
         env as unknown as {
            releaseAllRetiredConnectionGenerations(): Promise<void>;
         }
      ).releaseAllRetiredConnectionGenerations();

   async function build(): Promise<void> {
      const { id } = await service.createMaterialization(ENV, PKG, {} as never);
      const { runningAbortControllers: running } = service as unknown as {
         runningAbortControllers: Map<string, unknown>;
      };
      while (running.has(id)) await Bun.sleep(10);
      const run = await repo.getMaterializationById(id);
      expect([run?.status, run?.error]).toEqual(["MANIFEST_FILE_READY", null]);
   }

   async function ask() {
      const model = await heldModel(await get(), "m.malloy");
      const { compactResult, servedFrom } = await model!.runQuery(
         unrecordedAudit(),
         { query: "run: kept -> { select: * }" },
      );
      return { rows: compactResult as unknown, servedFrom };
   }
   const STORED = { rows: [{ id: 1 }], servedFrom: "database" as const };

   function write(folder: string, version?: string, model = MODEL): void {
      writePackageFiles(
         folder,
         { "m.malloy": model },
         { manifest: { name: PKG, ...(version && { version }) } },
      );
   }

   async function publish(version: string, model = MODEL): Promise<void> {
      const source = path.join(root, "source");
      write(source, version, model);
      await env
         .getVersionService()!
         .publish(
            PKG,
            (staging) => fs.promises.cp(source, staging, { recursive: true }),
            { sourceLocation: source, promotion: "on-publish" },
         );
   }

   async function start(version?: string): Promise<void> {
      if (!version) write(path.join(envPath, PKG));
      env = await Environment.create(ENV, envPath, []);
      if (version) {
         env.bindVersions(repo, ENV_ID, {
            downloaderFor: () => {
               throw new Error("Nothing is downloaded here.");
            },
         });
      }
      env.setRunStoreBindingResolver(runStoreBindingResolverFor(repo, ENV_ID));
      if (version) {
         await publish(version);
      } else {
         await repo.createPackage({ environmentId: ENV_ID, name: PKG });
         await env.addPackage(PKG);
      }
      service = serviceOverEnvironment(
         () => repo,
         () => env,
      );
   }

   beforeEach(async () => {
      restore = installSettings({ env: {} }).restore;
      ({ root, envPath, db, repo } = await openTempStorage("keeps-sandbox-", {
         id: ENV_ID,
         name: ENV,
      }));
   });

   afterEach(async () => {
      await env?.closeAllConnections().catch(() => undefined);
      await disposeTempStorage({ db, root });
      restore();
   });

   it("leaves its stored tables to a reload that nothing has asked yet, and so on through a second", async () => {
      await start();
      await build();
      expect(await ask()).toEqual(STORED);
      await get(true);
      await get(true);
      await drain();
      expect(await ask()).toEqual(STORED);
      await get(true);
      await drain();
      expect(await ask()).toEqual(STORED);
   });

   it("leaves a version's stored tables to the copy loaded after it", async () => {
      await start(VERSION);
      await build();
      expect(await ask()).toEqual(STORED);
      const before = await get();
      env.getVersionService()!.cache.evictAll();
      expect(await get()).not.toBe(before);
      await drain();
      expect(await ask()).toEqual(STORED);
   });

   it("leaves what a statement made in it", async () => {
      await start();
      await sql(await get(), "CREATE TABLE made AS SELECT 7 AS n");
      const pkg = await get(true);
      await drain();
      expect(await sql(pkg, "SELECT n FROM made")).toEqual([{ n: 7 }]);
   });

   it("takes it along where nothing replaced it", async () => {
      await start();
      await sql(await get(), "CREATE TABLE made AS SELECT 7 AS n");
      const pkg = await get();
      await env.unloadPackage(PKG);
      await drain();
      await expect(sql(pkg, "SELECT n FROM made")).rejects.toThrow("made");
   });

   const MADE = "SELECT n FROM made";
   const make = async () =>
      sql(await get(), "CREATE TABLE made AS SELECT 7 AS n");

   /** What is served now has nothing of the DuckDB before it, during its drain or after. */
   async function sharesNothing(): Promise<void> {
      await expect(sql(await get(), MADE)).rejects.toThrow("made");
      await drain();
      await expect(sql(await get(), MADE)).rejects.toThrow("made");
   }

   for (const reloaded of [false, true]) {
      for (const [content, model] of [
         ["the same", MODEL],
         ["other", MODEL.replace("SELECT 1 AS id", "SELECT 2 AS id")],
      ] as const) {
         const after = reloaded ? "a reload and an unload" : "an unload";
         it(`gives nothing to a package with ${content} content added after ${after}`, async () => {
            await start();
            await build();
            await make();
            if (reloaded) await get(true);
            await env.unloadPackage(PKG);
            write(path.join(envPath, PKG), undefined, model);
            await env.addPackage(PKG);
            await sharesNothing();
            await build();
            expect(await ask()).toEqual({
               ...STORED,
               rows: [{ id: content === "other" ? 2 : 1 }],
            });
            // And the new one's own reloads keep its own.
            await get(true);
            await drain();
            expect((await ask()).servedFrom).toBe("database");
         });
      }
   }

   it("gives nothing to a package added again that nothing asks before the drain ends", async () => {
      await start();
      await make();
      await get(true);
      await env.unloadPackage(PKG);
      await env.addPackage(PKG);
      await drain();
      await expect(sql(await get(), MADE)).rejects.toThrow("made");
   });

   for (const whole of [false, true]) {
      it(`gives nothing to a version published again after ${whole ? "its package" : "it"} was deleted`, async () => {
         await start(VERSION);
         if (!whole) await publish("2.0.0");
         const versions = env.getVersionService()!;
         const first = async () =>
            (await versions.getLoaded(PKG, VERSION))!.loaded as Package;
         await sql(await first(), "CREATE TABLE made AS SELECT 7 AS n");
         if (whole) {
            await env.deletePackage(PKG, {
               removeRecords: async () => {
                  const row = await repo.getPackageByName(ENV_ID, PKG);
                  return repo.deletePackage(row!.id);
               },
            });
         } else await versions.deleteVersion(PKG, VERSION);
         await publish(
            VERSION,
            MODEL.replace("SELECT 1 AS id", "SELECT 2 AS id"),
         );
         await expect(sql(await first(), MADE)).rejects.toThrow("made");
         await drain();
         await expect(sql(await first(), MADE)).rejects.toThrow("made");
      });
   }

   it("ends with an unload that follows a reload at once", async () => {
      await start();
      await make();
      const first = await get();
      const second = await get(true);
      await env.unloadPackage(PKG);
      await drain();
      for (const copy of [first, second]) {
         await expect(sql(copy, MADE)).rejects.toThrow("made");
      }
   });
});
