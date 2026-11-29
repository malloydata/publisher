// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The writes simulated materialization (`materialize.simulate`) refuses that
 * reach the run store indirectly, over a real registry and environment:
 *
 *  - publishing a version whose id a deleted version left run records under,
 *    which the commit would clear while the reclaim that owns their tables is
 *    skipped (a publish that clears nothing goes ahead);
 *  - a publish or an install carrying a `manifestLocation`, which writes the
 *    binding past the PATCH guard;
 *  - deleting a package, versioned or not, that holds run records or
 *    incremental-ledger rows (one with neither still deletes).
 *
 * Each also runs with the setting off, so the difference is the setting's.
 */

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { PackageController } from "../controller/package.controller";
import { internalErrorToHttpError, SimulationActiveError } from "../errors";
import type { ResourceRepository } from "../storage/DatabaseInterface";
import { DuckDBConnection } from "../storage/duckdb/DuckDBConnection";
import { installSettings } from "../test_helpers/settings_env";
import { testFileURL } from "../test_helpers/test_file_url";
import { fakeOf } from "../test_helpers/store_fakes";
import {
   disposeTempStorage,
   openTempStorage,
} from "../test_helpers/temp_storage";
import { testRetrieval } from "../test_helpers/test_retrieval";
import { Environment } from "./environment";
import type { PackageAdmin } from "./environment_ports";
import { parsePackageName } from "./identity";

const ENV_NAME = "testEnv";
const ENV_ID = "env-1";
const PKG = "sales";
const SIMULATE = { PUBLISHER_MATERIALIZE_SIMULATE: "true" };

let root: string;
let db: DuckDBConnection;
let repo: ResourceRepository;
let env: Environment;
let controller: PackageController;
let downloads: string[];
let restoreSettings: (() => void) | undefined;

function useSettings(vars: Record<string, string>): void {
   restoreSettings?.();
   restoreSettings = installSettings({ env: vars }).restore;
}

function source(
   name: string,
   version?: string,
   extra: Record<string, unknown> = {},
): string {
   const dir = path.join(root, "sources", name, version ?? "unversioned");
   fs.mkdirSync(dir, { recursive: true });
   fs.writeFileSync(
      path.join(dir, "publisher.json"),
      JSON.stringify({ name, ...(version ? { version } : {}), ...extra }),
   );
   fs.writeFileSync(
      path.join(dir, "model.malloy"),
      `source: numbers is duckdb.sql("SELECT 1 AS answer")\n`,
   );
   return dir;
}

function copyFrom(location: string) {
   return async (stagingPath: string) => {
      downloads.push(location);
      await fs.promises.cp(location, stagingPath, { recursive: true });
   };
}

function publish(version: string, manifestLocation?: string) {
   const location = source(PKG, version);
   return env.getVersionService()!.publish(PKG, copyFrom(location), {
      sourceLocation: location,
      promotion: "on-publish",
      manifestLocation,
   });
}

/** A run a deleted version of `version` left: a settled, owned auto-run. */
function seedOwedRun(version: string) {
   return repo.createMaterialization(
      ENV_ID,
      PKG,
      "MANIFEST_FILE_READY",
      { scope: "version", mode: "auto" },
      { version },
   );
}

async function expectRefused(run: () => Promise<unknown>): Promise<void> {
   const error = await run().then(
      () => undefined,
      (err: unknown) => err,
   );
   expect(error).toBeInstanceOf(SimulationActiveError);
   const answer = internalErrorToHttpError(error as Error, { log: false });
   expect(answer.status).toBe(409);
   expect(answer.json.reason).toBe("SIMULATION_ACTIVE");
}

beforeEach(async () => {
   useSettings({});
   downloads = [];
   let envPath: string;
   ({ root, envPath, db, repo } = await openTempStorage("simulation-records-", {
      id: ENV_ID,
      name: ENV_NAME,
   }));
   env = await Environment.create(ENV_NAME, envPath, []);
   env.bindVersions(repo, ENV_ID, {
      downloaderFor: (_packageName, location) => copyFrom(location),
      ensurePackageRecord: async (packageName, description) => {
         const existing = await repo.getPackageByName(ENV_ID, packageName);
         if (!existing) {
            await repo.createPackage({
               environmentId: ENV_ID,
               name: packageName,
               description: description ?? undefined,
               manifestPath: "",
            });
            return true;
         }
         return false;
      },
      removePackageRecord: async (packageName) => {
         const row = await repo.getPackageByName(ENV_ID, packageName);
         if (row) await repo.deletePackage(row.id);
      },
   });
   // The store installs this resolver (bindVersionRegistry), over the same
   // registry query.
   env.setRunStateResolver((packageName) =>
      repo.hasPackageRunState(ENV_ID, packageName),
   );
   const admin = fakeOf<PackageAdmin>({
      publisherConfigIsFrozen: false,
      getEnvironment: async () => env,
      deletePackageFromDatabase: async (_env: string, packageName: string) => {
         const row = await repo.getPackageByName(ENV_ID, packageName);
         if (row) await repo.deletePackage(row.id);
      },
      addPackageToDatabase: async () => {},
      downloadPackageInto: async (
         _env: string,
         _pkg: string,
         location: string,
         target: string,
      ) => copyFrom(location)(target),
   });
   controller = new PackageController(admin, testRetrieval(admin));
});

afterEach(async () => {
   restoreSettings?.();
   restoreSettings = undefined;
   await env.closeAllConnections();
   await disposeTempStorage({ db, root });
});

describe("publishing a version id a deleted version left run records under", () => {
   it("is refused under simulation, and the records and the id stay as they were", async () => {
      const owed = await seedOwedRun("1.0.0");
      useSettings(SIMULATE);
      await expectRefused(() => publish("1.0.0"));
      expect(await repo.getMaterializationById(owed.id)).not.toBeNull();
      expect(await repo.getVersion(ENV_ID, PKG, "1.0.0")).toBeNull();
   });

   it("goes ahead under simulation for an id that owes nothing", async () => {
      const owed = await seedOwedRun("1.0.0");
      useSettings(SIMULATE);
      await publish("1.1.0");
      expect(await repo.getVersion(ENV_ID, PKG, "1.1.0")).not.toBeNull();
      expect(await repo.getMaterializationById(owed.id)).not.toBeNull();
   });

   it("clears the records with simulation off, as before", async () => {
      const owed = await seedOwedRun("1.0.0");
      await publish("1.0.0");
      expect(await repo.getVersion(ENV_ID, PKG, "1.0.0")).not.toBeNull();
      expect(await repo.getMaterializationById(owed.id)).toBeNull();
   });
});

describe("a publish carrying a manifestLocation", () => {
   const MANIFEST = "gs://bucket/manifest.json";

   it("is refused under simulation when it publishes a version again, and the row keeps its manifest", async () => {
      await publish("1.0.0");
      useSettings(SIMULATE);
      await expectRefused(() => publish("1.0.0", MANIFEST));
      const row = await repo.getVersion(ENV_ID, PKG, "1.0.0");
      expect(row?.manifestPath ?? null).toBeNull();
      // The same publish again with no manifest is a placement, as before.
      await publish("1.0.0");
   });

   it("is refused under simulation for a new version, before anything is downloaded", async () => {
      useSettings(SIMULATE);
      await expectRefused(() => publish("2.0.0", MANIFEST));
      expect(downloads).toEqual([]);
      expect(await repo.getVersion(ENV_ID, PKG, "2.0.0")).toBeNull();
   });

   it("is refused under simulation for an install with versioning off, before the download", async () => {
      useSettings({ ...SIMULATE, PUBLISHER_PACKAGE_VERSIONING: "off" });
      await expectRefused(() =>
         controller.addPackage(ENV_NAME, {
            name: "unv",
            location: source("unv"),
            manifestLocation: MANIFEST,
         }),
      );
      expect(downloads).toEqual([]);
      expect(env.getPackageStatus("unv")).toBeUndefined();
   });

   it("still installs with versioning off under simulation when it carries none", async () => {
      useSettings({ ...SIMULATE, PUBLISHER_PACKAGE_VERSIONING: "off" });
      await controller.addPackage(ENV_NAME, {
         name: "unv",
         location: source("unv"),
      });
      expect(env.getPackageStatus("unv")).toBeDefined();
   });
});

describe("deleting an unversioned package", () => {
   async function installUnversioned(): Promise<void> {
      useSettings({ PUBLISHER_PACKAGE_VERSIONING: "off" });
      await controller.addPackage(ENV_NAME, {
         name: "unv",
         location: source("unv"),
      });
      await repo.createPackage({
         environmentId: ENV_ID,
         name: "unv",
         manifestPath: "",
      });
   }

   it("is refused under simulation while it has a run record, and keeps it all", async () => {
      await installUnversioned();
      const run = await repo.createMaterialization(
         ENV_ID,
         "unv",
         "MANIFEST_FILE_READY",
         { mode: "auto" },
      );
      useSettings(SIMULATE);
      await expectRefused(() => controller.deletePackage(ENV_NAME, "unv"));
      expect(await repo.getMaterializationById(run.id)).not.toBeNull();
      expect(await repo.getPackageByName(ENV_ID, "unv")).not.toBeNull();
      expect(
         await env.getPackage(parsePackageName("unv")).catch(() => undefined),
      ).toBeDefined();
   });

   it("is refused by the environment itself, whoever calls it", async () => {
      await installUnversioned();
      await repo.createMaterialization(ENV_ID, "unv", "FAILED", {
         mode: "auto",
      });
      useSettings(SIMULATE);
      await expectRefused(() => env.deletePackage("unv"));
      expect(env.getPackageStatus("unv")).toBeDefined();
   });

   it("is refused under simulation while it has an incremental-ledger row", async () => {
      await installUnversioned();
      await repo.upsertIncrementalLedgerEntry({
         environmentId: ENV_ID,
         packageName: "unv",
         sourceEntityId: "src-1",
         coveredThroughValue: "2026-01-01T00:00:00.000Z",
         coveredThroughType: "timestamp",
         watermarkDimension: "created_at",
         mergeKeyDimensions: [],
         derivedStrategy: "range_replace",
         physicalTableName: "events_t",
         connectionName: "duckdb",
         advancedByMaterializationId: null,
      });
      useSettings(SIMULATE);
      await expectRefused(() => controller.deletePackage(ENV_NAME, "unv"));
      expect(await repo.hasPackageRunState(ENV_ID, "unv")).toBe(true);
      expect(await repo.getPackageByName(ENV_ID, "unv")).not.toBeNull();
   });

   it("deletes under simulation when it has neither", async () => {
      await installUnversioned();
      useSettings(SIMULATE);
      await controller.deletePackage(ENV_NAME, "unv");
      expect(await repo.getPackageByName(ENV_ID, "unv")).toBeNull();
      expect(env.getPackageStatus("unv")).toBeUndefined();
   });

   it("deletes its run record with simulation off, as before", async () => {
      await installUnversioned();
      const run = await repo.createMaterialization(
         ENV_ID,
         "unv",
         "MANIFEST_FILE_READY",
         { mode: "auto" },
      );
      await controller.deletePackage(ENV_NAME, "unv");
      expect(await repo.getMaterializationById(run.id)).toBeNull();
   });
});

describe("reloading a package installed with a manifestLocation in its publisher.json", () => {
   const MANIFEST = testFileURL("nonexistent", "simulation", "manifest.json");

   it("reinstalls under simulation, serving live with the simulation-manifest-bound warning", async () => {
      useSettings({ PUBLISHER_PACKAGE_VERSIONING: "off" });
      await controller.addPackage(ENV_NAME, {
         name: "m1",
         location: source("m1", undefined, { manifestLocation: MANIFEST }),
      });
      useSettings({ ...SIMULATE, PUBLISHER_PACKAGE_VERSIONING: "off" });
      const reloaded = await controller.reloadPackage(ENV_NAME, "m1");
      expect(reloaded.mode).toBe("reinstalled");
      const pkg = await env.getPackage(parsePackageName("m1"));
      expect(pkg.getOperationalFields().manifestBindingStatus).toBe("unbound");
      expect(
         (pkg.getPackageMetadata().warnings ?? []).map((w) => w.code),
      ).toContain("simulation-manifest-bound");
   });
});
