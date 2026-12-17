// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Package content never causes a guarded https fetch. A version binds the
 * manifest its row names, which only a request sets; an unversioned package
 * binds the one its publisher.json names, so a guarded https one is never
 * bound there: it serves live and says why.
 */
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { logger } from "../logger";
import { MANIFEST_HTTPS_FOR_TESTS } from "./materialization/run/manifest_loader";
import { restoredSpies } from "../test_helpers/restored_spies";
import { writePackageFiles } from "../test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
   type TempStorage,
} from "../test_helpers/temp_storage";
import { Environment } from "./environment";
import type { Package } from "./package";
import { parsePackageName, VersionRef } from "./identity";

const spied = restoredSpies();

const ENV_ID = "env-1";
const PKG = "sales";
const V = "1.0.0";
const CONTENT_MANIFEST = "https://content.example.test/m.json";
const MODEL = `source: numbers is duckdb.sql("SELECT 1 AS answer")\n`;

const originalFetch = MANIFEST_HTTPS_FOR_TESTS.fetch;
let requested: string[];
let storage: TempStorage;
const opened: Environment[] = [];

beforeEach(async () => {
   requested = [];
   MANIFEST_HTTPS_FOR_TESTS.fetch = (async (input: unknown) => {
      requested.push(String(input));
      return Response.json({ entries: {} });
   }) as never;
   storage = await openTempStorage("content-manifest-", {
      id: ENV_ID,
      name: "testEnv",
   });
});

afterEach(async () => {
   MANIFEST_HTTPS_FOR_TESTS.fetch = originalFetch;
   for (const env of opened.splice(0)) await env.closeAllConnections();
   await disposeTempStorage(storage);
});

/** A tree whose publisher.json names `manifestLocation`, as package content may. */
function tree(
   name: string,
   manifestLocation: string,
   extra: Record<string, unknown> = {},
): string {
   const dir = path.join(storage.root, "sources", name);
   writePackageFiles(
      dir,
      { "model.malloy": MODEL },
      { manifest: { name: PKG, manifestLocation, ...extra } },
   );
   return dir;
}

async function versionedEnvironment(): Promise<Environment> {
   const env = await Environment.create("testEnv", storage.envPath, []);
   env.bindVersions(storage.repo, ENV_ID, {
      downloaderFor: (_packageName, location) => async (stagingPath) => {
         await fs.promises.cp(location, stagingPath, { recursive: true });
      },
   });
   opened.push(env);
   return env;
}

describe("a version published from a tree whose publisher.json names an https manifest", () => {
   it("makes no request to it through a publish, a restart's load, a reload and a second worker's placement", async () => {
      const dir = tree("versioned", CONTENT_MANIFEST, { version: V });
      let env = await versionedEnvironment();
      const published = await env.getVersionService()!.publish(
         PKG,
         async (stagingPath) => {
            await fs.promises.cp(dir, stagingPath, { recursive: true });
         },
         { sourceLocation: dir, promotion: "on-publish" },
      );
      // The row, not the content, names what a version binds.
      expect(published.loaded.getManifestLocation() ?? null).toBeNull();
      expect(requested).toEqual([]);

      // A restart: a new environment loads the version from its row.
      await env.closeAllConnections();
      env = await versionedEnvironment();
      const restarted = await env.getVersionService()!.getLoaded(PKG, V);
      expect(restarted!.loaded.getManifestLocation() ?? null).toBeNull();
      expect(requested).toEqual([]);

      // A reload answers a version unchanged, reading nothing.
      await env.getPackage(parsePackageName(PKG), true, {
         versionId: VersionRef.parse(V),
      });
      expect(requested).toEqual([]);

      // A second worker places the version again from where it was published.
      await env.closeAllConnections();
      fs.rmSync(path.join(storage.envPath, PKG, V), { recursive: true });
      env = await versionedEnvironment();
      const placed = await env.getVersionService()!.getLoaded(PKG, V);
      expect(placed!.loaded.getManifestLocation() ?? null).toBeNull();
      expect(requested).toEqual([]);
   }, 60_000);
});

describe("an unversioned package whose publisher.json names an https manifest", () => {
   const ELSEWHERE = "https://account.blob.core.windows.net/c/m.json?sig=x";
   let source: string;
   let warnings: string[];

   beforeEach(() => {
      warnings = [];
      spied(logger, "warn").mockImplementation(((message: string) => {
         warnings.push(String(message));
         return logger;
      }) as never);
   });

   const install = async (env: Environment, reload = false) =>
      env.installPackage(
         PKG,
         async (stagingPath) =>
            fs.promises.cp(source, stagingPath, { recursive: true }),
         { update: { location: source }, ...(reload ? { reload } : {}) },
      );
   const refusalWarnings = () =>
      warnings.filter((message) => message.includes("never binds"));

   async function expectServedLive(pkg: Awaited<ReturnType<typeof install>>) {
      expect(requested).toEqual([]);
      expect(pkg.getOperationalFields().manifestBindingStatus).toBe(
         "bind_failed",
      );
      expect(pkg.getOperationalFields().boundManifestUri).toBeNull();
      const reasons = (pkg.getPackageMetadata().warnings ?? []).filter(
         (warning) => warning.code === "content-manifest-not-bound",
      );
      expect(reasons).toEqual([
         expect.objectContaining({
            severity: "warn",
            message: expect.stringContaining("serves live"),
         }),
      ]);
      // The location is content's own, and could carry a credential: never quoted.
      expect(JSON.stringify(reasons)).not.toContain("content.example.test");
   }

   for (const [label, location] of [
      ["an ordinary https URL", CONTENT_MANIFEST],
      ["an Azure SAS link", ELSEWHERE],
   ]) {
      it(`serves live on a load, a reload and a restart's load, with no request for ${label}, and warns once per load`, async () => {
         source = tree("unversioned", location);
         let env = await Environment.create("testEnv", storage.envPath, []);
         opened.push(env);

         const loaded = await install(env);
         await expectServedLive(loaded);
         expect(refusalWarnings()).toHaveLength(1);

         warnings.length = 0;
         await expectServedLive(await install(env, true));
         expect(refusalWarnings()).toHaveLength(1);

         // A restart: the copy on disk is loaded again by a new environment.
         await env.closeAllConnections();
         env = await Environment.create("testEnv", storage.envPath, []);
         opened.push(env);
         warnings.length = 0;
         await expectServedLive(
            await env.getPackage(parsePackageName(PKG), false),
         );
         expect(refusalWarnings()).toHaveLength(1);
      }, 60_000);
   }

   it("is named by no registered manifest, which a table's drop would read", async () => {
      source = tree("unversioned-registered", CONTENT_MANIFEST);
      const env = await Environment.create("testEnv", storage.envPath, []);
      opened.push(env);
      await install(env);

      expect(await env.registeredManifests()).toEqual([]);
      expect(requested).toEqual([]);
   });

   it("still binds a manifest file it names, as before", async () => {
      const file = path.join(storage.root, "manifest.json");
      fs.writeFileSync(file, JSON.stringify({ entries: {} }));
      source = tree("unversioned-file", file);
      const env = await Environment.create("testEnv", storage.envPath, []);
      opened.push(env);

      const loaded = await install(env);

      expect(loaded.getOperationalFields().manifestBindingStatus).toBe("bound");
      expect(refusalWarnings()).toEqual([]);
   });
});

describe("an unversioned package bound to a manifest file whose clear fails", () => {
   type ClearStep = {
      bindLocalStoreOrLive(pkg: Package, wasBound: boolean): Promise<boolean>;
   };
   let file: string;
   let env: Environment;
   let pkg: Package;

   beforeEach(async () => {
      file = path.join(storage.root, "manifest.json");
      fs.writeFileSync(file, JSON.stringify({ entries: {} }));
      const dir = tree("cleared", file);
      env = await Environment.create("testEnv", storage.envPath, []);
      opened.push(env);
      pkg = await env.installPackage(
         PKG,
         async (stagingPath) =>
            fs.promises.cp(dir, stagingPath, { recursive: true }),
         { update: { location: dir } },
      );
      expect(pkg.getOperationalFields().manifestBindingStatus).toBe("bound");
   });

   it("stays bound to it, its publisher.json as it was", async () => {
      const manifestFile = path.join(storage.envPath, PKG, "publisher.json");
      const fileBefore = fs.readFileSync(manifestFile, "utf-8");
      const clear = spyOn(
         env as unknown as ClearStep,
         "bindLocalStoreOrLive",
      ).mockRejectedValue(new Error("the store could not be read"));
      try {
         await expect(
            env.updatePackage(PKG, { manifestLocation: null }, {}),
         ).rejects.toThrow("the store could not be read");
      } finally {
         clear.mockRestore();
      }
      expect(pkg.getManifestLocation()).toBe(file);
      expect(fs.readFileSync(manifestFile, "utf-8")).toBe(fileBefore);
   });

   it("puts the binding's status back when the clear fails after it has gone live", async () => {
      const clear = spyOn(
         env as unknown as ClearStep,
         "bindLocalStoreOrLive",
      ).mockImplementationOnce(async (target: Package) => {
         target.materialization().binding.markServingLive();
         throw new Error("the models could not be recompiled");
      });
      try {
         await expect(
            env.updatePackage(PKG, { manifestLocation: null }, {}),
         ).rejects.toThrow("the models could not be recompiled");
      } finally {
         clear.mockRestore();
      }
      expect(pkg.getOperationalFields().manifestBindingStatus).toBe("bound");
   });
});
