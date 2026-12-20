// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A caller's drop (MaterializationService.dropMaterializedTable) through a
 * real Environment, version registry and DuckDB warehouse, against the
 * build manifests registered here (Environment.registeredManifests): a
 * table a registered version's manifest names is refused `TABLE_IN_USE`
 * while that version is not loaded, after a memory unload and after a
 * restart, and stays in the warehouse; the manifest's bytes as they are now
 * count, and one that cannot be read refuses; an unversioned package's
 * publisher.json `manifestLocation` counts as well. Once the version is
 * deleted the guard lets the drop through (to the ownership check, which
 * refuses the unmarked table this spec plants, so nothing is dropped
 * either way). The guard's cases one by one, on both sites, are
 * src/service/materialization/run/drop_registered_manifest.spec.ts.
 */

import {
   afterAll,
   afterEach,
   beforeAll,
   beforeEach,
   describe,
   expect,
   it,
   spyOn,
} from "bun:test";
import * as fs from "fs";
import * as path from "path";
import {
   internalErrorToHttpError,
   MaterializedTableDropRefusedError,
} from "../../src/errors";
import { Environment } from "../../src/service/environment/environment";
import type { MaterializationService } from "../../src/service/materialization/run/materialization_service";
import { runStoreBindingResolverFor } from "../../src/service/materialization/run/run_history";
import { VersionService } from "../../src/service/versions/version_service";
import type { ResourceRepository } from "../../src/storage/DatabaseInterface";
import type { DuckDBConnection } from "../../src/storage/duckdb/DuckDBConnection";
import { serviceOverEnvironment } from "../../src/test_helpers/materialization_service_harness";
import { installSettings } from "../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../src/test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../src/test_helpers/temp_storage";

const ENV = "e1";
const ENV_ID = "env-1";
const PKG = "pa";
const TABLE = "orders_t";

const MODEL = [`source: base is warehouse.sql("SELECT 1 AS k")`, ""].join("\n");

let root: string;
let envPath: string;
let db: DuckDBConnection;
let repo: ResourceRepository;
let env: Environment;
let service: MaterializationService;
let restoreSettings: () => void;
const environments: Environment[] = [];

async function newEnvironment(): Promise<Environment> {
   const created = await Environment.create(ENV, envPath, [
      {
         name: "warehouse",
         type: "duckdb",
         duckdbConnection: { setupSQL: "SELECT 1" },
      },
   ]);
   environments.push(created);
   created.bindVersions(repo, ENV_ID, {
      downloaderFor: (_packageName, location) => async (stagingPath) => {
         await fs.promises.cp(location, stagingPath, { recursive: true });
      },
   });
   created.setRunStoreBindingResolver(runStoreBindingResolverFor(repo, ENV_ID));
   return created;
}

/** Publish version `versionId` of PKG. */
async function publish(versionId: string): Promise<void> {
   const location = path.join(root, "sources", versionId);
   writePackageFiles(
      location,
      { "model.malloy": MODEL },
      { manifest: { name: PKG, version: versionId } },
   );
   await env.getVersionService()!.publish(
      PKG,
      async (stagingPath) => {
         await fs.promises.cp(location, stagingPath, { recursive: true });
      },
      { sourceLocation: location, promotion: "on-publish" },
   );
}

/** Write a build manifest naming `tables` on the warehouse; its path. */
function writeManifest(name: string, tables: string[]): string {
   const file = path.join(root, "manifests", `${name}.json`);
   fs.mkdirSync(path.dirname(file), { recursive: true });
   fs.writeFileSync(
      file,
      JSON.stringify({
         entries: Object.fromEntries(
            tables.map((t, i) => [
               `id${i}`,
               {
                  sourceEntityId: `id${i}`,
                  sourceName: "base",
                  physicalTableName: t,
                  connectionName: "warehouse",
               },
            ]),
         ),
      }),
   );
   return file;
}

async function warehouseSQL(sql: string): Promise<Record<string, unknown>[]> {
   const connection = await env.getMalloyConnection("warehouse");
   return (await connection.runSQL(sql)).rows as Record<string, unknown>[];
}

async function tableExists(): Promise<boolean> {
   const rows = await warehouseSQL(
      `SELECT 1 FROM duckdb_tables() WHERE table_name = '${TABLE}'`,
   );
   return rows.length > 0;
}

const drop = () => service.dropMaterializedTable(ENV, PKG, "warehouse", TABLE);

async function refusedWith(
   reason: string,
): Promise<MaterializedTableDropRefusedError> {
   const err = await drop().then(
      () => {
         throw new Error("expected the drop to be refused");
      },
      (e: unknown) => e as Error,
   );
   expect(err).toBeInstanceOf(MaterializedTableDropRefusedError);
   expect((err as MaterializedTableDropRefusedError).reason as string).toBe(
      reason,
   );
   return err as MaterializedTableDropRefusedError;
}

beforeAll(() => {
   restoreSettings = installSettings({
      env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
   }).restore;
});
afterAll(() => restoreSettings());

beforeEach(async () => {
   ({ root, envPath, db, repo } = await openTempStorage(
      "drop-registered-manifest-",
      { id: ENV_ID, name: ENV },
   ));
   env = await newEnvironment();
   service = serviceOverEnvironment(
      () => repo,
      () => env,
   );
   await publish("1.0.0");
   // A table nothing marks and no run records: past every in-use guard, the
   // ownership check refuses it (TABLE_OWNERSHIP_UNVERIFIED).
   await warehouseSQL(`CREATE TABLE ${TABLE} AS SELECT 1 AS k`);
});

afterEach(async () => {
   for (const environment of environments.splice(0)) {
      await environment.closeAllConnections().catch(() => undefined);
   }
   await disposeTempStorage({ db, root });
});

describe("a drop against the manifests registered on this server", () => {
   it("refuses a table a registered version's manifest names after a memory unload, and after a restart; the table stays", async () => {
      // The drop resolves (and loads) the package's latest: 2.0.0.
      await publish("2.0.0");
      // Version 1.0.0's manifest names the table; it is not loaded.
      await repo.setVersionManifestPath(
         ENV_ID,
         PKG,
         "1.0.0",
         writeManifest("v1", [TABLE]),
      );
      env.getVersionService()!.cache.evict(PKG, "1.0.0");
      expect(env.getLoadedVersionIds(PKG)).not.toContain("1.0.0");

      let err = await refusedWith("TABLE_IN_USE");
      expect(err.heldBy).toEqual({
         packageName: PKG,
         versionId: "1.0.0",
         loaded: false,
         via: "manifest",
      });
      // The 409's body names the holder beside its reason.
      expect(internalErrorToHttpError(err, { log: false })).toMatchObject({
         status: 409,
         json: {
            reason: "TABLE_IN_USE",
            heldBy: {
               packageName: PKG,
               versionId: "1.0.0",
               loaded: false,
               via: "manifest",
            },
         },
      });
      expect(await tableExists()).toBe(true);

      // A restart: nothing is loaded.
      env = await newEnvironment();
      service = serviceOverEnvironment(
         () => repo,
         () => env,
      );
      expect(env.getLoadedVersionIds(PKG)).toEqual([]);
      err = await refusedWith("TABLE_IN_USE");
      expect(err.heldBy).toMatchObject({ versionId: "1.0.0", loaded: false });
      expect(await tableExists()).toBe(true);
   });

   it("reads the manifest's bytes as they are now: rewritten in place without the table, it no longer holds it", async () => {
      // The drop resolves (and loads) the package's latest: 2.0.0.
      await publish("2.0.0");
      const file = writeManifest("v1", [TABLE]);
      await repo.setVersionManifestPath(ENV_ID, PKG, "1.0.0", file);
      env.getVersionService()!.cache.evict(PKG, "1.0.0");
      await refusedWith("TABLE_IN_USE");

      writeManifest("v1", ["other_t"]);
      // Past the manifest guard, to the ownership check.
      await refusedWith("TABLE_OWNERSHIP_UNVERIFIED");
      expect(await tableExists()).toBe(true);
   });

   it("refuses while a registered version's manifest is not there, naming that version and the fix", async () => {
      await publish("2.0.0");
      await repo.setVersionManifestPath(
         ENV_ID,
         PKG,
         "1.0.0",
         path.join(root, "manifests", "missing.json"),
      );
      env.getVersionService()!.cache.evict(PKG, "1.0.0");
      const err = await refusedWith("TABLE_IN_USE");
      // Nothing is there, so a retry fails the same way: the fix is named.
      expect(err.message).toContain(
         `the manifest of version 1.0.0 of package '${PKG}' cannot be used`,
      );
      // A connection's table: archiving would not release it, so not offered.
      expect(err.message).toContain(
         "Bind that version to a manifest that can be read, or delete it, first.",
      );
      expect(await tableExists()).toBe(true);
   });

   it("lets the drop through once the version is deleted", async () => {
      await publish("2.0.0");
      await repo.setVersionManifestPath(
         ENV_ID,
         PKG,
         "1.0.0",
         writeManifest("v1", [TABLE]),
      );
      await env.getVersionService()!.deleteVersion(PKG, "1.0.0");
      await refusedWith("TABLE_OWNERSHIP_UNVERIFIED");
   });

   it("refuses a table another, unversioned package's publisher.json manifestLocation names", async () => {
      writePackageFiles(
         path.join(envPath, "pb"),
         { "model.malloy": MODEL },
         {
            manifest: {
               name: "pb",
               manifestLocation: writeManifest("pb", [TABLE]),
            },
         },
      );
      await env.addPackage("pb");
      const err = await refusedWith("TABLE_IN_USE");
      expect(err.heldBy).toMatchObject({ packageName: "pb", loaded: true });
      expect(err.heldBy).not.toHaveProperty("versionId");
      expect(await tableExists()).toBe(true);
   });

   it("refuses a table only a version's previous manifest names while a rebind of it is under way, and keeps it when the bind fails", async () => {
      // The drop resolves (and loads) the package's latest: 2.0.0.
      await publish("2.0.0");
      const previous = writeManifest("v1", [TABLE]);
      await repo.setVersionManifestPath(ENV_ID, PKG, "1.0.0", previous);
      env.getVersionService()!.cache.evict(PKG, "1.0.0");
      expect(env.getLoadedVersionIds(PKG)).not.toContain("1.0.0");
      const next = writeManifest("v1-next", ["other_t"]);

      // The rebind of the unloaded version loads it first, ahead of the
      // version's lock (docs/design/server-domain.md §2.3, rule 3): held
      // here, before it has written anything.
      let reachedLoad!: () => void;
      const atLoad = new Promise<void>((r) => (reachedLoad = r));
      let releaseLoad!: () => void;
      const loadReleased = new Promise<void>((r) => (releaseLoad = r));
      const proto = VersionService.prototype as unknown as {
         loadOffCache: (...args: unknown[]) => Promise<unknown>;
      };
      const realLoad = proto.loadOffCache;
      const load = spyOn(proto, "loadOffCache").mockImplementation(
         async function (this: unknown, ...args: unknown[]) {
            reachedLoad();
            await loadReleased;
            return realLoad.apply(this, args);
         },
      );
      // Then, under the version's lock, it writes the new manifestPath, and
      // is held there; then it fails.
      let reachedWrite!: () => void;
      const atWrite = new Promise<void>((r) => (reachedWrite = r));
      let releaseWrite!: () => void;
      const writeReleased = new Promise<void>((r) => (releaseWrite = r));
      const realWrite = repo.setVersionManifestPath.bind(repo);
      const write = spyOn(repo, "setVersionManifestPath").mockImplementation(
         async (envId, pkg, versionId, manifestPath) => {
            const written = await realWrite(
               envId,
               pkg,
               versionId,
               manifestPath,
            );
            if (versionId === "1.0.0" && manifestPath === next) {
               reachedWrite();
               await writeReleased;
               throw new Error("the bind failed");
            }
            return written;
         },
      );
      try {
         const rebind = env
            .getVersionService()!
            .setManifest(PKG, "1.0.0", next)
            .then(
               () => undefined,
               (e: unknown) => e,
            );

         // Its load ahead of the lock: the row still names the previous
         // manifest, which holds the table.
         await atLoad;
         expect(
            (await repo.getVersion(ENV_ID, PKG, "1.0.0"))?.manifestPath,
         ).toBe(previous);
         const early = await refusedWith("TABLE_IN_USE");
         expect(early.heldBy).toMatchObject({
            packageName: PKG,
            versionId: "1.0.0",
            loaded: false,
         });
         expect(await tableExists()).toBe(true);
         releaseLoad();

         // Under the lock, the row names the new one and no loaded copy is
         // bound to either: the previous one still holds the table.
         await atWrite;
         expect(
            (await repo.getVersion(ENV_ID, PKG, "1.0.0"))?.manifestPath,
         ).toBe(next);
         const err = await refusedWith("TABLE_IN_USE");
         expect(err.heldBy).toMatchObject({
            packageName: PKG,
            versionId: "1.0.0",
            loaded: false,
         });
         expect(await tableExists()).toBe(true);

         releaseWrite();
         expect(await rebind).toBeInstanceOf(Error);
      } finally {
         load.mockRestore();
         write.mockRestore();
      }
      // The failed bind put the previous manifest back, and its table is
      // still there.
      expect((await repo.getVersion(ENV_ID, PKG, "1.0.0"))?.manifestPath).toBe(
         previous,
      );
      expect(await tableExists()).toBe(true);
      await refusedWith("TABLE_IN_USE");
   });
});
