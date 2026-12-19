// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An environment delete leaves nothing it owns (SD-F7, composite 1): every
 * package is deleted as a package DELETE deletes it, its warehouse tables
 * reclaimed before anything of it goes, and the delete fails closed. A
 * package that cannot be reclaimed fails the environment's delete, which
 * returns it to live for a retry to finish. Lookups of the environment
 * answer 404 from the delete's start. The reclaim itself, against real
 * tables, is materialization_reclaim.spec.ts's.
 */

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { PackageController } from "../../controller/package.controller";
import { EnvironmentNotFoundError, PackageVersionError } from "../../errors";
import { installSettings } from "../../test_helpers/settings_env";
import { startedStore } from "../../test_helpers/started_store";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { testRetrieval } from "../../test_helpers/test_retrieval";
import { EnvironmentStore } from "./environment_store";
import { parseEnvironmentName } from "../core/identity";

const ENV = "doomed";

let root: string;
let serverRoot: string;
let store: EnvironmentStore;
let restoreSettings: () => void;
/** Each reclaim the delete asked for, as `<environment>/<package>`. */
let reclaimed: string[];
/** What the reclaim does for a package, after recording it. */
let reclaim: (packageName: string) => Promise<void>;

beforeEach(async () => {
   root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "env-delete-fail-closed-")),
   );
   serverRoot = path.join(root, "server");
   fs.mkdirSync(serverRoot);
   restoreSettings = installSettings({ cwd: serverRoot }).restore;
   store = startedStore(new EnvironmentStore(serverRoot));
   await store.finishedInitialization;
   reclaimed = [];
   reclaim = async () => {};
   store.setPackageReclaimHook(async (environment, packageName) => {
      reclaimed.push(`${environment.getEnvironmentName()}/${packageName}`);
      await reclaim(packageName);
   });
   await store.addEnvironment({ name: ENV, connections: [] } as never);
   for (const name of ["alpha", "beta"]) {
      const location = path.join(root, "sources", name);
      writePackageFiles(
         location,
         { "model.malloy": "source: one is duckdb.sql('SELECT 1 AS x')\n" },
         { manifest: { name, version: "1.0.0" } },
      );
      await new PackageController(store, testRetrieval(store)).addPackage(ENV, {
         name,
         location,
      } as never);
   }
});

afterEach(async () => {
   for (const env of store.getLoadedEnvironments()) {
      await env.closeAllConnections().catch(() => undefined);
   }
   await store.storageManager.close().catch(() => undefined);
   restoreSettings();
   fs.rmSync(root, { recursive: true, force: true });
});

const environmentPath = () =>
   path.join(serverRoot, "publisher_data", ENV.toString());

const lookup = () =>
   store.getEnvironment(parseEnvironmentName(ENV), false).then(
      () => "found",
      (error: unknown) =>
         error instanceof EnvironmentNotFoundError ? "404" : error,
   );

describe("an environment delete, fail-closed (SD-F7)", () => {
   it("reclaims every package before the environment goes", async () => {
      expect(fs.existsSync(environmentPath())).toBe(true);
      await store.deleteEnvironment(ENV);
      expect(reclaimed).toEqual([`${ENV}/alpha`, `${ENV}/beta`]);
      expect(await lookup()).toBe("404");
      expect(
         await store.storageManager.getRepository().getEnvironmentByName(ENV),
      ).toBeNull();
      expect(fs.existsSync(environmentPath())).toBe(false);
   });

   it("a package that cannot be reclaimed fails the delete, the environment stays, and a retry finishes it", async () => {
      reclaim = async (packageName) => {
         if (packageName === "beta") {
            throw new PackageVersionError(
               "DELETE_INCOMPLETE",
               `Package beta in environment ${ENV} was not deleted: a table could not be dropped.`,
            );
         }
      };
      const refused = await store
         .deleteEnvironment(ENV)
         .catch((error: unknown) => error);
      expect(refused).toMatchObject({
         reason: "DELETE_INCOMPLETE",
         status: 503,
      });
      expect(String((refused as Error).message)).toContain(
         `Environment ${ENV} was not deleted`,
      );
      // Live again, with what was not reclaimed: beta, and its files.
      expect(await lookup()).toBe("found");
      const environment = await store.getEnvironment(
         parseEnvironmentName(ENV),
         false,
      );
      const listed = (await environment.listPackages()).map((p) => p.name);
      expect(listed).toEqual(["beta"]);
      expect(fs.existsSync(path.join(environmentPath(), "beta"))).toBe(true);
      expect(
         await store.storageManager.getRepository().getEnvironmentByName(ENV),
      ).not.toBeNull();

      reclaim = async () => {};
      await store.deleteEnvironment(ENV);
      expect(await lookup()).toBe("404");
      expect(fs.existsSync(environmentPath())).toBe(false);
   });

   it("a run record naming a package in another case is reclaimed, and does not hold the delete", async () => {
      const repository = store.storageManager.getRepository();
      const row = await repository.getEnvironmentByName(ENV);
      // Written before 0.27, under another spelling of `alpha`.
      await repository.createMaterialization(
         row!.id,
         "ALPHA",
         "MANIFEST_FILE_READY",
      );
      await store.deleteEnvironment(ENV);
      expect(reclaimed).toEqual([
         `${ENV}/ALPHA`,
         `${ENV}/alpha`,
         `${ENV}/beta`,
      ]);
      expect(await lookup()).toBe("404");
   });

   it("a package delete that fails keeps the package's load failure reported", async () => {
      const environment = await store.getEnvironment(
         parseEnvironmentName(ENV),
         false,
      );
      environment.recordPackageAddFailure("gamma", "model.malloy: boom");
      reclaim = async (packageName) => {
         if (packageName === "gamma") {
            throw new PackageVersionError(
               "DELETE_INCOMPLETE",
               "Package gamma was not deleted: a table could not be dropped.",
            );
         }
      };
      const refused = await environment
         .deletePackage("gamma", { removeRecords: async () => {} })
         .catch((error: unknown) => error);
      expect(refused).toMatchObject({ reason: "DELETE_INCOMPLETE" });
      expect(environment.getFailedPackages().get("gamma")).toContain("boom");

      reclaim = async () => {};
      await environment.deletePackage("gamma", {
         removeRecords: async () => {},
      });
      expect(environment.getFailedPackages().has("gamma")).toBe(false);
   });

   it("answers 404 to a lookup from the delete's start", async () => {
      let resume!: () => void;
      const paused = new Promise<void>((resolve) => (resume = resolve));
      let reached!: () => void;
      const reclaiming = new Promise<void>((resolve) => (reached = resolve));
      reclaim = async () => {
         reached();
         await paused;
      };
      const deleted = store.deleteEnvironment(ENV);
      await reclaiming;
      // Mid-delete, its packages not yet reclaimed: already not found.
      expect(await lookup()).toBe("404");
      expect(store.peekEnvironment(ENV)).toBeUndefined();
      resume();
      await deleted;
      expect(await lookup()).toBe("404");
   });

   it("a publish already past its checks when the delete begins finishes first, and is deleted with the rest", async () => {
      const environment = await store.getEnvironment(
         parseEnvironmentName(ENV),
         false,
      );
      const versions = environment.getVersionService()!;
      const registry = (
         versions as unknown as {
            registry: { commitPublish: (...args: unknown[]) => unknown };
         }
      ).registry;
      const commit = registry.commitPublish.bind(registry);
      let release!: () => void;
      const gate = new Promise<void>((resolve) => (release = resolve));
      let reached!: () => void;
      const committing = new Promise<void>((resolve) => (reached = resolve));
      // Paused at its commit: past every check, about to write its row.
      const paused = spyOn(registry, "commitPublish").mockImplementation(
         async (...args: unknown[]) => {
            reached();
            await gate;
            return commit(...args);
         },
      );
      try {
         const publishing = versions
            .publish(
               "gamma",
               async (staging) =>
                  writePackageFiles(
                     staging,
                     {
                        "model.malloy":
                           "source: one is duckdb.sql('SELECT 1 AS x')\n",
                     },
                     { manifest: { name: "gamma", version: "1.0.0" } },
                  ),
               { sourceLocation: "test", promotion: "on-publish" },
            )
            .then(
               () => "published",
               (error: unknown) => error,
            );
         await committing;
         const deleted = store.deleteEnvironment(ENV);
         while (!environment.deleting) {
            await new Promise((resolve) => setTimeout(resolve, 5));
         }
         release();
         expect(await publishing).toBe("published");
         await deleted;
      } finally {
         paused.mockRestore();
      }
      // The delete waited for it, so gamma was listed and deleted too.
      expect(reclaimed).toContain(`${ENV}/gamma`);
      expect(await lookup()).toBe("404");
      expect(fs.existsSync(environmentPath())).toBe(false);
      expect(
         await store.storageManager.getRepository().getEnvironmentByName(ENV),
      ).toBeNull();
   });

   it("a publish that found the environment before its delete began never lands after it", async () => {
      const environment = await store.getEnvironment(
         parseEnvironmentName(ENV),
         false,
      );
      let release!: () => void;
      const gate = new Promise<void>((resolve) => (release = resolve));
      let reached!: () => void;
      const downloading = new Promise<void>((resolve) => (reached = resolve));
      // Resolved the environment, admitted, and paused in its download.
      const publishing = environment
         .getVersionService()!
         .publish(
            "gamma",
            async (staging) => {
               reached();
               await gate;
               writePackageFiles(
                  staging,
                  {
                     "model.malloy":
                        "source: one is duckdb.sql('SELECT 1 AS x')\n",
                  },
                  { manifest: { name: "gamma", version: "1.0.0" } },
               );
            },
            { sourceLocation: "test", promotion: "on-publish" },
         )
         .then(
            () => "published",
            (error: unknown) => error,
         );
      await downloading;
      const deleted = store.deleteEnvironment(ENV);
      while (!environment.deleting) {
         await new Promise((resolve) => setTimeout(resolve, 5));
      }
      // The delete has started: lookups and any new package write refuse.
      expect(await lookup()).toBe("404");
      await expect(environment.addPackage("delta")).rejects.toBeInstanceOf(
         EnvironmentNotFoundError,
      );
      release();
      // The delete waits for it, and its check under the version's lock
      // refuses it before it places or records anything.
      expect(await publishing).toBeInstanceOf(EnvironmentNotFoundError);
      await deleted;
      expect(reclaimed).not.toContain(`${ENV}/gamma`);
      expect(await lookup()).toBe("404");
      expect(fs.existsSync(environmentPath())).toBe(false);
      const repository = store.storageManager.getRepository();
      expect(await repository.getEnvironmentByName(ENV)).toBeNull();
   });
});
