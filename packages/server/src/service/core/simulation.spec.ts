// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Simulated materialization's guard (`materialize.simulate`): while it is on,
 * every materialization write refuses at its service seam with 409
 * `SIMULATION_ACTIVE`, the scheduler and the reclaimer stay off, and startup
 * refuses a frozen server or one watching nothing. With it off, each seam
 * behaves as before (the existing suites pin that).
 */

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import * as sinon from "sinon";
import request from "supertest";
import { MaterializationController } from "../../controller/materialization.controller";
import { PackageController } from "../../controller/package.controller";
import { WatchModeController } from "../../controller/watch-mode.controller";
import { internalErrorToHttpError, SimulationActiveError } from "../../errors";
import { PUBLISHER } from "../connections/types/publisher";
import { startMaterializationSchedulerFromEnv } from "../../boot/main_server";
import { createAdminApp } from "../../routes/admin";
import { createMocks } from "../../test_helpers/materialization_service_harness";
import { buildRouteApp } from "../../test_helpers/route_app";
import { installSettings } from "../../test_helpers/settings_env";
import { startedStore } from "../../test_helpers/started_store";
import { CatalogAdmin } from "../admin/catalog_admin";
import { validateStorageDestinations } from "../connections/connection_config";
import { EnvironmentStore } from "../server_root/environment_store";
import type { MaterializationEnvironment } from "../materialization/host";
import {
   cleanupStorageFiles,
   dropStorageTable,
} from "../materialization/run/storage_admin";
import {
   isProxyDestination,
   plansProxiesAsHost,
   refuseUnderSimulation,
   simulationActive,
   simulationStartupRefusal,
   simulationWatchFailure,
   simulationWatchRefusal,
} from "./simulation";
import { VersionService } from "../versions/version_service";

const SIMULATE = { PUBLISHER_MATERIALIZE_SIMULATE: "true" };

/** Install `env` around every test of the enclosing `describe`. */
function useSettings(env: Record<string, string>): void {
   let restore: (() => void) | undefined;
   beforeEach(() => {
      restore = installSettings({ env }).restore;
   });
   afterEach(() => {
      restore?.();
      restore = undefined;
   });
}

/** That `run` refuses with SIMULATION_ACTIVE, and answers 409 with it. */
async function expectRefused(run: () => unknown): Promise<void> {
   let caught: unknown;
   try {
      await run();
   } catch (error) {
      caught = error;
   }
   expect(caught).toBeInstanceOf(SimulationActiveError);
   const answer = internalErrorToHttpError(caught as Error, { log: false });
   expect(answer.status).toBe(409);
   expect(answer.json.reason).toBe("SIMULATION_ACTIVE");
}

describe("startup with simulation on", () => {
   it("refuses a frozen server, naming the fix", () => {
      const message = simulationStartupRefusal({
         simulate: true,
         frozenConfig: true,
         watchEnvironments: ["dev"],
      });
      expect(message).toContain("frozenConfig is true");
      expect(message).toContain("--no-materialize-simulate");
   });

   it("refuses a server that watches no environment, naming the fix", () => {
      const message = simulationStartupRefusal({
         simulate: true,
         frozenConfig: false,
         watchEnvironments: [],
      });
      expect(message).toContain("no environment is watched");
      expect(message).toContain("--watch-env <environment>");
   });

   it("starts a watching, unfrozen server, and never refuses with it off", () => {
      expect(
         simulationStartupRefusal({
            simulate: true,
            frozenConfig: false,
            watchEnvironments: ["dev"],
         }),
      ).toBeUndefined();
      expect(
         simulationStartupRefusal({
            simulate: false,
            frozenConfig: true,
            watchEnvironments: [],
         }),
      ).toBeUndefined();
   });
});

describe("the setting off", () => {
   useSettings({});

   it("is the default, and refuses nothing", () => {
      expect(simulationActive()).toBe(false);
      expect(() => refuseUnderSimulation("anything")).not.toThrow();
   });

   it("only logs a watch-mode start that fails, and checks no watched name", () => {
      expect(simulationWatchFailure("dev", new Error("gone"))).toBeUndefined();
      expect(simulationWatchRefusal(["nope"], [])).toBeUndefined();
   });
});

describe("a watched environment that did not load, simulation on", () => {
   useSettings(SIMULATE);

   it("refuses readiness when any watched name did not load, naming each", () => {
      const message = simulationWatchRefusal(
         ["nope", "dev", "gone"],
         ["dev", "examples"],
      );
      expect(message).toContain('"nope", "gone" did not load');
      expect(message).toContain('loaded are "dev", "examples"');
      expect(message).toContain("--no-materialize-simulate");
      expect(simulationWatchRefusal(["dev"], [])).toContain(
         "no environment loaded",
      );
   });

   it("is ready when every watched name loaded, from the config or the database alike", () => {
      expect(
         simulationWatchRefusal(["dev", "api_made"], ["api_made", "dev"]),
      ).toBeUndefined();
   });
});

describe("a watch-mode start that fails, simulation on", () => {
   useSettings(SIMULATE);

   it("is a line naming the environment and the cause, for startup to exit with", () => {
      const line = simulationWatchFailure(
         "dev",
         new Error("Environment dev not found"),
      );
      expect(line).toContain('environment "dev"');
      expect(line).toContain("Environment dev not found");
      expect(line).toContain("--no-materialize-simulate");
   });
});

describe("a rejected destination type", () => {
   it("lists publisher as supported only while simulation is on", () => {
      const reason = () =>
         validateStorageDestinations([{ name: "lake", type: "bogus" } as never])
            .rejected[0]?.reason;
      const off = installSettings({ env: {} });
      try {
         expect(reason()).toContain("(supported: ducklake)");
      } finally {
         off.restore();
      }
      const on = installSettings({ env: SIMULATE });
      try {
         expect(reason()).toContain("(supported: ducklake, publisher)");
      } finally {
         on.restore();
      }
   });
});

describe("the refusal's message", () => {
   it("reads as a sentence for every action", () => {
      expect(new SimulationActiveError("deleting a version").message).toMatch(
         /^Deleting a version is refused while simulated materialization is on /,
      );
   });
});

describe("a proxy destination", () => {
   it("is an entry of type publisher, and nothing else", () => {
      expect(isProxyDestination({ type: "publisher" })).toBe(true);
      // The type the connection registry gives a proxy, spelled once there.
      expect(isProxyDestination({ type: PUBLISHER.type })).toBe(true);
      expect(isProxyDestination({ type: "ducklake" })).toBe(false);
      expect(isProxyDestination(undefined)).toBe(false);
   });
});

describe("which loads plan proxies as the host", () => {
   describe("with simulation on", () => {
      useSettings(SIMULATE);

      it("an unversioned package does", () => {
         expect(plansProxiesAsHost({ publishedVersion: false })).toBe(true);
      });

      it("a published version does not, so its proxies are refused as proxies", () => {
         expect(plansProxiesAsHost({ publishedVersion: true })).toBe(false);
      });
   });

   describe("with simulation off", () => {
      it("no package does", () => {
         const { restore } = installSettings({ env: {} });
         try {
            expect(plansProxiesAsHost({ publishedVersion: false })).toBe(false);
            expect(plansProxiesAsHost({ publishedVersion: true })).toBe(false);
         } finally {
            restore();
         }
      });
   });
});

describe("with simulation on, the materialization service refuses", () => {
   useSettings(SIMULATE);

   describe("the materialization service", () => {
      let mocks: ReturnType<typeof createMocks>;
      beforeEach(() => {
         mocks = createMocks();
      });
      afterEach(() => mocks.sandbox.restore());

      it("refuses a create, a delete and a table drop before reading anything", async () => {
         await expectRefused(() =>
            mocks.service.createMaterialization("my-env", "pkg"),
         );
         await expectRefused(() =>
            mocks.service.deleteMaterialization("my-env", "pkg", "m1"),
         );
         await expectRefused(() =>
            mocks.service.dropMaterializedTable("my-env", "pkg", "pg", "t"),
         );
         expect(mocks.repository.getEnvironmentByName.called).toBe(false);
         expect(mocks.repository.getMaterializationById.called).toBe(false);
         expect(mocks.repository.createMaterialization.called).toBe(false);
         expect(mocks.repository.deleteMaterialization.called).toBe(false);
      });

      it("refuses a stop, which would write CANCELLED to an earlier server's run", async () => {
         await expectRefused(() =>
            mocks.service.stopMaterialization("my-env", "pkg", "m1"),
         );
         expect(mocks.repository.getMaterializationById.called).toBe(false);
         expect(mocks.repository.updateMaterialization.called).toBe(false);
      });

      it("refuses a scheduled run, which calls the service directly", async () => {
         await expectRefused(() =>
            mocks.service.createMaterialization("my-env", "pkg", {
               trigger: "scheduler",
               forceRefresh: true,
            }),
         );
      });

      it("answers 409 SIMULATION_ACTIVE on the REST routes", async () => {
         const app = buildRouteApp({
            materializationController: new MaterializationController(
               mocks.service,
            ),
         });
         const pkg = "/api/v0/environments/my-env/packages/pkg";
         for (const res of [
            await request(app).post(`${pkg}/materializations`).send({}),
            await request(app).delete(`${pkg}/materializations/m1`),
            await request(app).post(`${pkg}/materializations/m1?action=cancel`),
            await request(app).delete(
               `${pkg}/connections/pg/materializedTables/orders`,
            ),
         ]) {
            expect(res.status).toBe(409);
            expect(res.body.reason).toBe("SIMULATION_ACTIVE");
         }
      });

      it("skips every reclaim, at startup, on an archive, a delete and a publish", async () => {
         const host = mocks.environmentStore as unknown as {
            getEnvironment: sinon.SinonStub;
         };
         // The fake store has no environments to list: a reclaim that ran
         // would throw on it.
         await mocks.service.reclaimer.reclaimArchivedVersions();
         await mocks.service.reclaimer.reclaimVersionTables(
            "my-env",
            "pkg",
            "1.0.0",
         );
         await mocks.service.reclaimer.cleanUpDeletedVersion(
            "my-env",
            "pkg",
            "1.0.0",
         );
         const environment = {
            getEnvironmentName: sinon.stub().returns("my-env"),
         };
         await mocks.service.reclaimer.reclaimOwedNow(
            environment as unknown as MaterializationEnvironment,
            "pkg",
            "1.0.0",
         );
         expect(host.getEnvironment.called).toBe(false);
         expect(environment.getEnvironmentName.called).toBe(false);
         expect(mocks.repository.listMaterializations.called).toBe(false);
         expect(mocks.repository.getEnvironmentByName.called).toBe(false);
      });

      it("refuses the reclaimer's caller-requested drop", async () => {
         await expectRefused(() =>
            mocks.service.reclaimer.dropConnectionTable({
               environment: {} as never,
               environmentName: "my-env",
               environmentId: "env-1",
               packageName: "pkg",
               connectionName: "pg",
               connection: {} as never,
               physicalTableName: "orders",
            }),
         );
      });
   });
});

describe("the standalone scheduler at shutdown", () => {
   it("registers its stop to run as any shutdown begins, and when another process takes the store", () => {
      const { restore } = installSettings({
         env: { PUBLISHER_MATERIALIZATION_SCHEDULER_ENABLED: "true" },
      });
      try {
         const hooks: Array<() => void> = [];
         const takenOver: Array<() => void> = [];
         let latestMoved:
            | ((environmentName: string, packageName: string) => void)
            | null = null;
         const scheduler = startMaterializationSchedulerFromEnv(
            {
               addLatestMovedListener: (hook: typeof latestMoved) =>
                  (latestMoved = hook),
               attachMaterializationScheduler: () => {},
               storageManager: {
                  onStoreTakenOver: (hook: () => void) => takenOver.push(hook),
               },
            } as never,
            {} as never,
            (hook) => hooks.push(hook),
         );
         expect(scheduler).not.toBeNull();
         // A move of latest reaches the scheduler, which re-arms.
         const rearm = sinon.spy(scheduler!, "latestMoved");
         latestMoved!("env", "pkg");
         expect(rearm.calledOnceWith("env", "pkg")).toBe(true);
         const timer = () => (scheduler as unknown as { timer: unknown }).timer;
         expect(timer()).not.toBeNull();
         expect(hooks).toHaveLength(1);
         hooks[0]!();
         expect(timer()).toBeNull();
         scheduler!.start();
         expect(timer()).not.toBeNull();
         takenOver[0]!();
         expect(timer()).toBeNull();
      } finally {
         restore();
      }
   });
});

describe("with simulation on, the other materialization writes refuse", () => {
   useSettings(SIMULATE);

   it("does not start the scheduler, even when it is enabled", () => {
      const { restore } = installSettings({
         env: {
            ...SIMULATE,
            PUBLISHER_MATERIALIZATION_SCHEDULER_ENABLED: "true",
         },
      });
      try {
         // Neither is read: a scheduler would be constructed over them.
         expect(
            startMaterializationSchedulerFromEnv({} as never, {} as never),
         ).toBeNull();
      } finally {
         restore();
      }
   });

   it("refuses a storage destination's table drop and file cleanup", async () => {
      const destination = { name: "lake", type: "ducklake" as const };
      await expectRefused(() =>
         dropStorageTable({
            destinationName: "lake",
            destinationConnection: destination,
            physicalTableName: "main.orders",
            environmentPath: "/nonexistent",
         }),
      );
      await expectRefused(() =>
         cleanupStorageFiles({
            destinationName: "lake",
            destinationConnection: destination,
            snapshotsOlderThan: new Date(),
            filesOlderThan: new Date(),
         }),
      );
      await expectRefused(() =>
         cleanupStorageFiles({
            destinationName: "lake",
            destinationConnection: destination,
            snapshots: [1],
            listener: "admin-only",
            filesOlderThan: new Date(),
         }),
      );
   });

   describe("the admin catalog API", () => {
      // Never reached: each write refuses before it opens the database.
      const admin = new CatalogAdmin(
         {
            catalogDatabase: "postgres://nobody@127.0.0.1:1/none",
         },
         "admin-only",
      );

      it("refuses every write", async () => {
         await expectRefused(() =>
            admin.createCatalog({ name: "lake", dataPath: "/tmp/lake" }),
         );
         await expectRefused(() => admin.updateCatalog("lake", {}));
         await expectRefused(() =>
            admin.createSchema("lake", "raw", undefined, false),
         );
         await expectRefused(() => admin.deleteSchema("lake", "raw"));
         await expectRefused(() =>
            admin.putTable("lake", "raw", "t", {}, false),
         );
         await expectRefused(() => admin.deleteTable("lake", "raw", "t"));
         await expectRefused(() => admin.deleteSnapshots("lake", new Date()));
         await expectRefused(() =>
            admin.deleteSnapshots("lake", { snapshotIds: [1] }),
         );
         await expectRefused(() => admin.loadTable("lake", "raw", "t", {}));
      });

      it("answers 409 SIMULATION_ACTIVE over HTTP", async () => {
         const app = createAdminApp(admin, null);
         const res = await request(app)
            .delete("/api/v0/catalogs/lake/schemas/raw/tables/t")
            .send();
         expect(res.status).toBe(409);
         expect(res.body.reason).toBe("SIMULATION_ACTIVE");
      });
   });

   describe("watch mode", () => {
      const store = {
         serverRootPath: "/nonexistent",
      } as unknown as EnvironmentStore;

      it("refuses a change on the admin API", async () => {
         const watchMode = new WatchModeController(store);
         await expectRefused(() => watchMode.watch("dev"));
         await expectRefused(() => watchMode.unwatch());

         const admin = createAdminApp(null, watchMode);
         const put = await request(admin)
            .put("/api/v0/watch-mode")
            .send({ environmentName: "dev" });
         expect(put.status).toBe(409);
         expect(put.body.reason).toBe("SIMULATION_ACTIVE");
         expect(
            (await request(admin).delete("/api/v0/watch-mode")).status,
         ).toBe(409);
      });
   });

   describe("versions", () => {
      // The registry is never read: each refusal comes first.
      const versions = new VersionService({} as never, "env-1");

      it("refuses a delete, an archive and a manifest binding", async () => {
         await expectRefused(() => versions.deleteVersion("pkg", "1.0.0"));
         await expectRefused(() => versions.setArchived("pkg", "1.0.0", true));
         await expectRefused(() =>
            versions.setManifest("pkg", "1.0.0", "gs://b/manifest.json"),
         );
         await expectRefused(() => versions.setManifest("pkg", "1.0.0", null));
      });

      it("lets an unarchive through, which reclaims nothing", async () => {
         let caught: unknown;
         try {
            await versions.setArchived("pkg", "1.0.0", false);
         } catch (error) {
            caught = error;
         }
         // It goes on to the registry, which this fake does not have.
         expect(caught).not.toBeInstanceOf(SimulationActiveError);
      });
   });

   it("refuses a package PATCH that binds a manifest, before anything applies", async () => {
      const getEnvironment = sinon.stub();
      const controller = new PackageController(
         {
            publisherConfigIsFrozen: false,
            getEnvironment,
         } as never,
         {} as never,
      );
      await expectRefused(() =>
         controller.updatePackage("my-env", "pkg", {
            name: "pkg",
            description: "changed",
            manifestLocation: "gs://b/manifest.json",
         }),
      );
      expect(getEnvironment.called).toBe(false);
   });

   it("refuses an environment delete", async () => {
      const root = fs.mkdtempSync(path.join(os.tmpdir(), "simulation-env-"));
      const store = startedStore(new EnvironmentStore(root));
      try {
         await store.finishedInitialization;
         await expectRefused(() => store.deleteEnvironment("dev"));
      } finally {
         await (
            store as unknown as { storageManager: { close(): Promise<void> } }
         ).storageManager.close();
         fs.rmSync(root, { recursive: true, force: true });
      }
   });
});
