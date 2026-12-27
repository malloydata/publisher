// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A package write reads and syncs one package's row and loads only that
 * package; the list route is a metadata read that never loads.
 *
 * Real `Environment` over temp directories, the real
 * `EnvironmentStore.addPackageToDatabase`/`addPackage` over a repository that
 * counts its calls. Registered-but-not-resident packages are the ones a
 * database restore leaves behind (`registerConfiguredPackage`). `Package.create`
 * is wrapped only to count loads.
 */
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs/promises";
import * as os from "os";
import * as path from "path";
import sinon from "sinon";
import { PackageController } from "../../controller/package.controller";
import type { ResourceRepository } from "../../storage/DatabaseInterface";
import { inMemoryVersionRegistry } from "../../test_helpers/in_memory_version_registry";
import { fakeOf } from "../../test_helpers/store_fakes";
import { testRetrieval } from "../../test_helpers/test_retrieval";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { Environment } from "../environment/environment";
import { EnvironmentStore } from "../server_root/environment_store";
import { Package } from "./package";

const MODEL = `source: ones is duckdb.sql("SELECT 1 as x")\n`;

describe("a package write reads one row and loads one package", () => {
   let rootDir: string;
   let envPath: string;
   let environment: Environment;
   let created: string[];

   function writePackage(name: string, model = MODEL): void {
      writePackageFiles(
         path.join(envPath, name),
         { "model.malloy": model },
         { manifest: { name, description: `the ${name} package` } },
      );
   }

   /** The environment a restart leaves: three registered, none resident. */
   async function restoredEnvironment(
      broken: string[] = [],
   ): Promise<Environment> {
      for (const name of ["alpha", "beta", "gamma"]) {
         writePackage(
            name,
            broken.includes(name) ? "source: oops is nope.sql(\n" : MODEL,
         );
      }
      const env = await Environment.create("testEnv", envPath, []);
      for (const name of ["alpha", "beta", "gamma"]) {
         env.registerConfiguredPackage(name);
      }
      return env;
   }

   function repositoryCalls() {
      const calls: string[] = [];
      const repository = {
         getEnvironmentByName: async () => {
            calls.push("getEnvironmentByName");
            return { id: "env-1" };
         },
         ensurePackage: async (_environmentId: string, name: string) => {
            calls.push(`ensurePackage:${name}`);
         },
         listPackages: async () => {
            calls.push("listPackages");
            return [];
         },
      };
      return { calls, repository };
   }

   function storeOver(env: Environment, repository: unknown) {
      return {
         // The store's own lookup of an environment's row id.
         catalogIdOf: (
            EnvironmentStore.prototype as unknown as { catalogIdOf: unknown }
         ).catalogIdOf,
         getEnvironment: async () => env,
         storageManager: { getRepository: () => repository },
      };
   }

   async function syncRow(env: Environment, name: string, repository: unknown) {
      const store = storeOver(env, repository);
      await (
         EnvironmentStore.prototype.addPackageToDatabase as (
            environmentName: string,
            packageName: string,
         ) => Promise<void>
      ).call(store, "testEnv", name);
   }

   beforeEach(async () => {
      rootDir = await fs.mkdtemp(path.join(os.tmpdir(), "one-row-"));
      envPath = path.join(rootDir, "env");
      await fs.mkdir(envPath, { recursive: true });
      created = [];
      const original = Package.create.bind(Package);
      sinon
         .stub(Package, "create")
         .callsFake(async (...args: Parameters<typeof Package.create>) => {
            created.push(String(args[1]));
            return original(...args);
         });
   });

   afterEach(async () => {
      sinon.restore();
      await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
   });

   it("syncs one package's row and loads only that package, though others are registered and not resident", async () => {
      environment = await restoredEnvironment();
      const { calls, repository } = repositoryCalls();

      await syncRow(environment, "beta", repository);

      expect(calls).toEqual(["getEnvironmentByName", "ensurePackage:beta"]);
      expect(environment.hasLoadedPackage("beta")).toBe(true);
      expect(environment.hasLoadedPackage("alpha")).toBe(false);
      expect(environment.hasLoadedPackage("gamma")).toBe(false);
      expect(created.length).toBe(1);
   });

   it("writes the package's row from Environment.addPackage itself, as the store wires it, with no caller asking", async () => {
      const env = await Environment.create("testEnv", envPath, []);
      const { calls, repository } = repositoryCalls();
      const proto = EnvironmentStore.prototype as unknown as Record<
         string,
         unknown
      >;
      const store = {
         ...storeOver(env, repository),
         hooks: { packageLoaded: null, packageRetiring: null },
         attachHooks: proto.attachHooks,
         addPackageToDatabase: proto.addPackageToDatabase,
      };
      (proto.attachPackageHooks as (env: Environment) => void).call(store, env);
      writePackage("delta");

      await env.addPackage("delta");

      expect(calls).toEqual(["getEnvironmentByName", "ensurePackage:delta"]);
   });

   it("does not record a load error on another package", async () => {
      environment = await restoredEnvironment(["alpha", "gamma"]);
      const { repository } = repositoryCalls();

      await syncRow(environment, "beta", repository);

      expect([...environment.getFailedPackages().keys()]).toEqual([]);
   });

   it("loads what is registered and not resident when asked to, as the boot does", async () => {
      environment = await restoredEnvironment(["gamma"]);

      await environment.loadRegisteredPackages();

      expect(environment.hasLoadedPackage("alpha")).toBe(true);
      expect(environment.hasLoadedPackage("beta")).toBe(true);
      expect([...environment.getFailedPackages().keys()]).toEqual(["gamma"]);
   });

   it("the list route loads no package", async () => {
      environment = await restoredEnvironment();
      environment.bindVersions(
         inMemoryVersionRegistry() as unknown as ResourceRepository,
         "env-1",
         { downloaderFor: () => async () => {} },
      );
      await environment.getPackage("beta" as never, false);
      created.length = 0;
      const controller = new PackageController(
         fakeOf({ getEnvironment: async () => environment }) as never,
         testRetrieval(fakeOf({})),
      );

      const listed = await controller.listPackages("testEnv");

      expect(created).toEqual([]);
      // Listed from its row, which its load wrote; the others have none yet.
      expect(listed).toEqual([
         {
            name: "beta",
            resource: "/api/v0/environments/testEnv/packages/beta",
            description: "the beta package",
            lastCompile: {
               result: "succeeded",
               finishedAt: expect.any(String),
            },
         },
      ]);
      expect(environment.hasLoadedPackage("alpha")).toBe(false);
   });
});
