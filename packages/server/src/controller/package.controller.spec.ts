// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import sinon from "sinon";
import { pathToFileURL } from "url";

import type { components } from "../api";
import {
   BadRequestError,
   FrozenConfigError,
   InputsRefusedError,
   PackageAdmissionRefusedError,
   PackageVersionError,
   BuildPlanRefreshingError,
   BuildPlanUnavailableError,
   internalErrorToHttpError,
   ServiceUnavailableError,
   InstalledFromLocationError,
   PackageNotFoundError,
   VersionRegistryUnboundError,
} from "../errors";
import { logger } from "../logger";
import { installSettings } from "../test_helpers/settings_env";
import { compileURL } from "../service/core/compile_root";
import { PackageController } from "./package.controller";
import { fakeOf } from "../test_helpers/store_fakes";
import type { PackageAdmin } from "../service/server_root/environment_ports";
import { testRetrieval } from "../test_helpers/test_retrieval";

let restoreSettings: (() => void) | undefined;

/** Run this test with `PUBLISHER_PACKAGE_VERSIONING` at `value`, or unset. */
function versioning(value?: string): void {
   restoreSettings?.();
   restoreSettings = installSettings({
      env: value === undefined ? {} : { PUBLISHER_PACKAGE_VERSIONING: value },
   }).restore;
}

/** Turn package versioning on for this test, as a versioned publish needs. */
function versioningOn(): void {
   versioning("on");
}

/**
 * An environment `addPackage` that loads `pkg` and runs the controller's
 * publish checks on it before serving it, as the real one does.
 */
function addPackageChecking(pkg: object) {
   return sinon.fake(
      async (
         _name: string,
         options: { validate?: (p: never) => string | undefined },
      ) => {
         const refusal = options.validate?.(pkg as never);
         if (refusal) throw new BadRequestError(refusal);
         return pkg;
      },
   );
}

afterEach(() => {
   restoreSettings?.();
   restoreSettings = undefined;
});

// DEPRECATED FEATURE COVERAGE — delete together with `explores` (see RELEASE_NOTES deprecations).
describe("deprecated: explores — PackageController.addPackage validation", () => {
   afterEach(() => {
      sinon.restore();
   });

   it("no-location: rejects invalid explores before the package is served, and never deletes it", async () => {
      // The no-location path registers a PRE-EXISTING user directory, so a bad
      // manifest must never deletePackage, which would delete the user's
      // files. The checks run inside the load, before the package is served,
      // so there is nothing to unload either.
      const invalidMsg =
         "Invalid explores entry 'missing.malloy' in publisher.json: file not found";
      const mockPackage = {
         formatInvalidExplores: () => invalidMsg,
         formatInvalidPersistencePolicy: () => "",
         formatLoadGateText: () => "",
         annotationNearMissWarnings: () => [],
      };
      const unloadPackage = sinon.stub().resolves(undefined);
      const deletePackage = sinon.stub().resolves(undefined);
      const addPackage = addPackageChecking(mockPackage);
      const environment = {
         assertPackageSpelling: async () => {},
         assertNoPackageCaseConflict: async () => {},
         getVersionService: () => null,
         metadataForRead: (pkg: { getPackageMetadata(): unknown }) =>
            pkg.getPackageMetadata(),
         addPackage,
         unloadPackage,
         deletePackage,
      };
      const getEnvironment = sinon.stub().resolves(environment);
      const environmentStore = fakeOf<PackageAdmin>({
         publisherConfigIsFrozen: false,
         getEnvironment,
      });

      const controller = new PackageController(
         environmentStore,
         testRetrieval(environmentStore),
      );

      await expect(
         controller.addPackage("env", {
            name: "pkg",
            description: "test",
            explores: ["missing.malloy"],
         }),
      ).rejects.toBeInstanceOf(BadRequestError);

      expect(unloadPackage.called).toBe(false);
      expect(deletePackage.called).toBe(false);
   });

   it("location: a published version runs the publish checks before it is recorded, not as a controller delete", async () => {
      // A publish from a location is a published version: its tree was just
      // downloaded, and the version service runs the checks before anything
      // is recorded, so a refusal leaves nothing to delete or unload.
      versioningOn();
      const invalidMsg =
         "Invalid explores entry 'missing.malloy' in publisher.json: file not found";
      const mockPackage = {
         formatInvalidExplores: () => invalidMsg,
         formatInvalidPersistencePolicy: () => "",
         formatLoadGateText: () => "",
         annotationNearMissWarnings: () => [],
      };
      const versions = versionsPublishing(mockPackage);
      const unloadPackage = sinon.stub().resolves(undefined);
      const deletePackage = sinon.stub().resolves(undefined);
      const environment = {
         assertPackageSpelling: async () => {},
         assertNoPackageCaseConflict: async () => {},
         getVersionService: () => versions,
         unloadPackage,
         deletePackage,
      };
      const getEnvironment = sinon.stub().resolves(environment);
      const environmentStore = fakeOf<PackageAdmin>({
         publisherConfigIsFrozen: false,
         getEnvironment,
      });

      const controller = new PackageController(
         environmentStore,
         testRetrieval(environmentStore),
      );

      await expect(
         controller.addPackage("env", {
            name: "pkg",
            description: "test",
            location: "gs://bucket/pkg.zip",
            explores: ["missing.malloy"],
         }),
      ).rejects.toBeInstanceOf(BadRequestError);

      expect(versions.publish.calledOnce).toBe(true);
      expect(typeof versions.publish.firstCall.args[2].validate).toBe(
         "function",
      );
      expect(deletePackage.called).toBe(false);
      expect(unloadPackage.called).toBe(false);
   });

   it("persists when explores are valid (no-location)", async () => {
      const mockPackage = {
         formatInvalidExplores: () => "",
         formatInvalidPersistencePolicy: () => "",
         formatLoadGateText: () => "",
         annotationNearMissWarnings: () => [],
      };
      const addPackage = sinon.stub().resolves(mockPackage);
      const getEnvironment = sinon.stub().resolves({
         addPackage,
         assertPackageSpelling: async () => {},
         assertNoPackageCaseConflict: async () => {},
         getVersionService: () => null,
         metadataForRead: (pkg: { getPackageMetadata(): unknown }) =>
            pkg.getPackageMetadata(),
      });
      const environmentStore = fakeOf<PackageAdmin>({
         publisherConfigIsFrozen: false,
         getEnvironment,
      });

      const controller = new PackageController(
         environmentStore,
         testRetrieval(environmentStore),
      );

      await controller.addPackage("env", {
         name: "pkg",
         description: "test",
         explores: ["index.malloy"],
      });

      // The row is written by Environment.addPackage itself.
      expect(addPackage.calledOnce).toBe(true);
   });
});

describe("PackageController.addPackage persistence policy validation", () => {
   afterEach(() => {
      sinon.restore();
   });

   it("rejects a publish whose persistence policy is invalid (no-location path)", async () => {
      // An invalid persistence policy (e.g. a schedule on a package-scoped
      // package): the publish must 400 (strict-at-publish; load merely warns)
      // before the package is served.
      const cronMsg =
         'materialization.schedule (cron) in publisher.json requires "scope": ' +
         '"version".';
      const mockPackage = {
         formatInvalidExplores: () => "",
         formatInvalidPersistencePolicy: () => cronMsg,
         formatLoadGateText: () => "",
         annotationNearMissWarnings: () => [],
      };
      const unloadPackage = sinon.stub().resolves(undefined);
      const addPackage = addPackageChecking(mockPackage);
      const environment = {
         assertPackageSpelling: async () => {},
         assertNoPackageCaseConflict: async () => {},
         getVersionService: () => null,
         metadataForRead: (pkg: { getPackageMetadata(): unknown }) =>
            pkg.getPackageMetadata(),
         addPackage,
         unloadPackage,
      };
      const getEnvironment = sinon.stub().resolves(environment);
      const environmentStore = fakeOf<PackageAdmin>({
         publisherConfigIsFrozen: false,
         getEnvironment,
      });

      const controller = new PackageController(
         environmentStore,
         testRetrieval(environmentStore),
      );

      await expect(
         controller.addPackage("env", { name: "pkg", description: "test" }),
      ).rejects.toThrow(cronMsg);

      expect(unloadPackage.called).toBe(false);
   });

   it("location path: the persistence-policy gate refuses the version before it is recorded", async () => {
      versioningOn();
      const cronMsg =
         'materialization.schedule (cron) in publisher.json requires "scope": ' +
         '"version".';
      const mockPackage = {
         formatInvalidExplores: () => "",
         formatInvalidPersistencePolicy: () => cronMsg,
         formatLoadGateText: () => "",
         annotationNearMissWarnings: () => [],
      };
      const environment = {
         assertPackageSpelling: async () => {},
         assertNoPackageCaseConflict: async () => {},
         getVersionService: () => versionsPublishing(mockPackage),
      };
      const getEnvironment = sinon.stub().resolves(environment);
      const environmentStore = fakeOf<PackageAdmin>({
         publisherConfigIsFrozen: false,
         getEnvironment,
      });

      const controller = new PackageController(
         environmentStore,
         testRetrieval(environmentStore),
      );

      await expect(
         controller.addPackage("env", {
            name: "pkg",
            description: "test",
            location: "gs://bucket/pkg.zip",
         }),
      ).rejects.toThrow(cronMsg);
   });
});

describe("PackageController.addPackage incremental policy validation", () => {
   afterEach(() => {
      sinon.restore();
   });

   it("joins the incremental gate into the same 400 as the other publish gates", async () => {
      // The incremental-refresh gate is the fourth strict-at-publish check. A
      // publish that trips two gates must report BOTH — the author fixes one
      // round-trip, not one message at a time.
      const cronMsg =
         'materialization.schedule (cron) in publisher.json requires "scope": ' +
         '"version".';
      const incrementalMsg =
         '#(materialize) source "daily_revenue" declares refresh="incremental" but ' +
         "no watermark=.";
      const mockPackage = {
         formatInvalidExplores: () => "",
         formatInvalidPersistencePolicy: () => cronMsg,
         formatLoadGateText: () => incrementalMsg,
         annotationNearMissWarnings: () => [],
      };
      const unloadPackage = sinon.stub().resolves(undefined);
      const addPackage = addPackageChecking(mockPackage);
      const getEnvironment = sinon.stub().resolves({
         addPackage,
         unloadPackage,
         assertPackageSpelling: async () => {},
         assertNoPackageCaseConflict: async () => {},
         getVersionService: () => null,
         metadataForRead: (pkg: { getPackageMetadata(): unknown }) =>
            pkg.getPackageMetadata(),
      });
      const environmentStore = fakeOf<PackageAdmin>({
         publisherConfigIsFrozen: false,
         getEnvironment,
      });

      const controller = new PackageController(
         environmentStore,
         testRetrieval(environmentStore),
      );

      const error = await controller
         .addPackage("env", { name: "pkg", description: "test" })
         .then(
            () => undefined,
            (err: unknown) => err as Error,
         );

      expect(error).toBeInstanceOf(BadRequestError);
      expect(error!.message).toBe(`${cronMsg}\n${incrementalMsg}`);
      expect(unloadPackage.called).toBe(false);
   });

   it("publishes when the incremental declaration is the only thing declared and it is valid", async () => {
      const mockPackage = {
         formatInvalidExplores: () => "",
         formatInvalidPersistencePolicy: () => "",
         formatLoadGateText: () => "",
         annotationNearMissWarnings: () => [],
      };
      const addPackage = sinon.stub().resolves(mockPackage);
      const getEnvironment = sinon.stub().resolves({
         addPackage,
         assertPackageSpelling: async () => {},
         assertNoPackageCaseConflict: async () => {},
         getVersionService: () => null,
         metadataForRead: (pkg: { getPackageMetadata(): unknown }) =>
            pkg.getPackageMetadata(),
      });
      const environmentStore = fakeOf<PackageAdmin>({
         publisherConfigIsFrozen: false,
         getEnvironment,
      });

      const controller = new PackageController(
         environmentStore,
         testRetrieval(environmentStore),
      );
      await controller.addPackage("env", { name: "pkg", description: "test" });

      // The row is written by Environment.addPackage itself.
      expect(addPackage.calledOnce).toBe(true);
   });
});

// The inline fields, removed in 0.27.0: a package response carries none of
// them, plain or reloaded, even with the retired PUBLISHER_PACKAGE_INLINE_FIELDS
// still set to on.
describe("PackageController.getPackage without the inline fields", () => {
   let restoreSettings: () => void = () => {};
   beforeEach(() => {
      restoreSettings = installSettings({
         env: { PUBLISHER_PACKAGE_INLINE_FIELDS: "on" },
      }).restore;
   });
   afterEach(() => {
      sinon.restore();
      restoreSettings();
   });

   const controllerFor = () => {
      const metadata = { name: "pkg", resource: "/pkg" };
      const _package = {
         getPackageMetadata: () => metadata,
         getOperationalFields: () => ({}),
         getClassificationSummary: () => ({ entryPoints: [] }),
         materialization: () => ({ materializationSummary: () => undefined }),
      };
      const getPackage = sinon.stub().resolves(_package);
      const environment = {
         assertPackageSpelling: async () => {},
         assertNoPackageCaseConflict: async () => {},
         getVersionService: () => null,
         metadataForRead: (pkg: { getPackageMetadata(): unknown }) =>
            pkg.getPackageMetadata(),
         getPackage,
         describePackageStatus: () => ({ serving: true, loading: false }),
      };
      const environmentStore = fakeOf<PackageAdmin>({
         getEnvironment: sinon.stub().resolves(environment),
      });
      const controller = new PackageController(
         environmentStore,
         testRetrieval(environmentStore),
      );
      return { controller, getPackage };
   };

   it("answers a plain GET and a reload with none of them", async () => {
      const plain = await controllerFor().controller.getPackage(
         "env",
         "pkg",
         false,
      );
      const reloaded = controllerFor();
      const withReload = await reloaded.controller.getPackage(
         "env",
         "pkg",
         true,
      );
      expect(reloaded.getPackage.calledWith("pkg", true)).toBe(true);
      for (const pkg of [plain, withReload]) {
         for (const field of [
            "embeddingIndex",
            "classification",
            "status",
            "buildPlan",
            "secureGivens",
         ]) {
            expect(pkg).not.toHaveProperty(field);
         }
      }
      // Only the reload says which path it took.
      expect(withReload.reloadMode).toBe("recompiled");
      expect("reloadMode" in plain).toBe(false);
   });
});

describe("PackageController.updatePackage reinstall decision", () => {
   afterEach(() => {
      sinon.restore();
   });

   const servedPackage = {
      getPackageMetadata: () => ({
         name: "pkg",
         location: "gs://bucket/pkg___1.0.0.zip",
      }),
   };

   function controllerWith(environment: object) {
      const getEnvironment = sinon.stub().resolves({
         assertPackageSpelling: async () => {},
         assertNoPackageCaseConflict: async () => {},
         getVersionService: () => null,
         metadataForRead: (pkg: { getPackageMetadata(): unknown }) =>
            pkg.getPackageMetadata(),
         ...environment,
      });
      const environmentStore = fakeOf<PackageAdmin>({
         publisherConfigIsFrozen: false,
         getEnvironment,
      });
      return {
         controller: new PackageController(
            environmentStore,
            testRetrieval(environmentStore),
         ),
      };
   }

   it("a PATCH whose location matches the installed one updates metadata without reinstalling", async () => {
      // The orchestrator's post-build rebind carries the package's own location
      // alongside the new manifestLocation. Nothing about the content changes
      // under one URI, so this must not re-download and recompile the package.
      const installPackage = sinon.stub().resolves(servedPackage);
      const updatePackage = sinon.stub().resolves({ name: "pkg" });
      const { controller } = controllerWith({
         getPackage: async () => servedPackage,
         awaitPackageLoads: async () => {},
         installPackage,
         updatePackage,
      });

      await controller.updatePackage("env", "pkg", {
         name: "pkg",
         location: "gs://bucket/pkg___1.0.0.zip",
         manifestLocation: "gs://bucket/pkg___1.0.0.manifest.json",
      });

      expect(installPackage.called).toBe(false);
      expect(updatePackage.calledOnce).toBe(true);
   });

   it("refuses a PATCH with a different location, 409 PACKAGE_NOT_VERSIONED, installing nothing", async () => {
      // Installing new content from a location is a publish, and a publish
      // is always a version: the PATCH no longer installs over the
      // unversioned slot, from a recorded location or from none.
      const local = { getPackageMetadata: () => ({ name: "pkg" }) };
      for (const resident of [servedPackage, local]) {
         const installPackage = sinon.stub().resolves(servedPackage);
         const updatePackage = sinon.stub().resolves({ name: "pkg" });
         const { controller } = controllerWith({
            getPackage: async () => resident,
            awaitPackageLoads: async () => {},
            installPackage,
            updatePackage,
         });

         const error = await controller
            .updatePackage("env", "pkg", {
               name: "pkg",
               location: "gs://bucket/pkg___1.0.1.zip",
            })
            .catch((e: Error) => e);

         expect(
            internalErrorToHttpError(error as Error, { log: false }),
         ).toEqual({
            status: 409,
            json: {
               code: 409,
               message: expect.stringContaining(
                  "Publish the location as a version instead",
               ),
               reason: "PACKAGE_NOT_VERSIONED",
               retry: "none",
               scope: "all",
            },
         });
         expect(installPackage.called).toBe(false);
         expect(updatePackage.called).toBe(false);
      }
   });

   it("answers a PATCH with a location for a package that does not exist 404, installing nothing", async () => {
      // It used to install the package; a name that is no package now
      // answers as any other PATCH of it does.
      const installPackage = sinon.stub().resolves(servedPackage);
      const notFound = new PackageNotFoundError("Package pkg not found");
      const getPackage = sinon.stub().rejects(notFound);
      const { controller } = controllerWith({
         awaitPackageLoads: async () => {},
         getPackage,
         installPackage,
         updatePackage: sinon.stub(),
      });

      await expect(
         controller.updatePackage("env", "pkg", {
            name: "pkg",
            location: "gs://bucket/pkg___1.0.0.zip",
         }),
      ).rejects.toBe(notFound);
      expect(getPackage.calledOnce).toBe(true);
      expect(installPackage.called).toBe(false);
   });

   it("a PATCH matching the location of an install in flight waits for it and is then a metadata update", async () => {
      // Nothing is resident while the first install downloads. The decision is
      // made once the install has landed, against the copy it installed, so
      // the PATCH is a metadata update and not a second install of the same
      // location beside the first.
      const installPackage = sinon.stub().resolves(servedPackage);
      const updatePackage = sinon.stub().resolves({ name: "pkg" });
      let resident: typeof servedPackage | undefined;
      const { controller } = controllerWith({
         getPackage: async () => resident,
         awaitPackageLoads: async () => {
            resident = servedPackage; // the install landed while we waited
         },
         installPackage,
         updatePackage,
      });

      await controller.updatePackage("env", "pkg", {
         name: "pkg",
         location: "gs://bucket/pkg___1.0.0.zip",
         manifestLocation: "gs://bucket/pkg___1.0.0.manifest.json",
      });

      expect(installPackage.called).toBe(false);
      expect(updatePackage.calledOnce).toBe(true);
   });

   /** A package resident with `metadata`, as getPackage returns it. */
   const residentWith = (metadata: Record<string, unknown>) => ({
      getPackageMetadata: () => ({
         name: "pkg",
         location: "gs://bucket/pkg___1.0.0.zip",
         ...metadata,
      }),
   });

   type ApiPackage = components["schemas"]["Package"];
   type Admit = (body: ApiPackage, target: ApiPackage) => ApiPackage;
   type Resident = { getPackageMetadata: () => Record<string, unknown> };

   /**
    * Send `body` to a package resident as `resident`. The environment's
    * updatePackage runs `admit` against the resident, as the real one does
    * under the lock. `applied()` is the body that was admitted.
    */
   async function patch(
      body: Record<string, unknown>,
      resident: Resident = servedPackage,
   ) {
      let admitted: ApiPackage | undefined;
      const installPackage = sinon.stub().resolves(servedPackage);
      const updatePackage = sinon
         .stub()
         .callsFake(
            async (
               _name: string,
               update: ApiPackage,
               options: { admit: Admit },
            ) => {
               admitted = options.admit(
                  update,
                  resident.getPackageMetadata() as ApiPackage,
               );
               return { name: "pkg" };
            },
         );
      const { controller } = controllerWith({
         getPackage: async () => resident,
         awaitPackageLoads: async () => {},
         installPackage,
         updatePackage,
      });
      const result = controller.updatePackage("env", "pkg", body as ApiPackage);
      return {
         result,
         installPackage,
         updatePackage,
         applied: () => admitted,
      };
   }

   async function expectRefused(
      body: Record<string, unknown>,
      resident?: Resident,
   ) {
      const { result, applied } = await patch(body, resident);
      await expect(result).rejects.toBeInstanceOf(InstalledFromLocationError);
      await expect(result).rejects.toThrow(/installed from .*reload/);
      expect(applied()).toBeUndefined();
   }

   it("refuses a PATCH that changes what a reload of a location-installed package would discard (409)", async () => {
      // A reload fetches the package again from its location and replaces its
      // files, keeping only the location and the manifest binding, so a change
      // to anything else would silently disappear on the next reload.
      for (const body of [
         {
            name: "pkg",
            location: "gs://bucket/pkg___1.0.0.zip",
            description: "renamed",
         },
         { name: "pkg", description: "renamed" },
         { name: "pkg", queryableSources: "all" },
         { name: "pkg", scope: "version" },
         { name: "pkg", queryMetadata: { team: "x" } },
         { name: "pkg", materialization: { schedule: "0 * * * *" } },
      ]) {
         const { result, installPackage } = await patch(body);
         await expect(result).rejects.toBeInstanceOf(
            InstalledFromLocationError,
         );
         expect(installPackage.called).toBe(false);
         await expectRefused(body);
      }
   });

   it("answers the refusal with 409 and reason PACKAGE_INSTALLED_FROM_LOCATION", async () => {
      const { result } = await patch({ name: "pkg", description: "renamed" });
      const error = await result.catch((e: Error) => e);
      expect(internalErrorToHttpError(error as Error, { log: false })).toEqual({
         status: 409,
         json: {
            code: 409,
            message: expect.stringContaining("was installed from"),
            reason: "PACKAGE_INSTALLED_FROM_LOCATION",
            retry: "none",
            scope: "all",
         },
      });
   });

   it("refuses a PATCH that clears a field a reload would restore", async () => {
      // The PATCH applies an empty description, an empty listing and an empty
      // queryMetadata bag, so each is a change a reload would undo.
      const resident = residentWith({
         description: "Sales",
         explores: ["models/a.malloy"],
         queryMetadata: { team: "x" },
         materialization: { queryMetadata: { team: "x" } },
      });
      await expectRefused({ name: "pkg", description: "" }, resident);
      await expectRefused({ name: "pkg", explores: [] }, resident);
      await expectRefused({ name: "pkg", queryMetadata: {} }, resident);
   });

   it("accepts a PATCH whose empty or null fields the package already reads as", async () => {
      // Null is omitted, and an empty value on a field that is already empty
      // changes nothing: a generated client sends both for fields it was never
      // given.
      const { result, updatePackage } = await patch({
         name: "pkg",
         description: "",
         explores: [],
         queryableSources: null,
         scope: null,
         queryMetadata: null,
         materialization: null,
      });
      await result;
      expect(updatePackage.calledOnce).toBe(true);

      const set = residentWith({
         description: "Sales",
         explores: ["models/a.malloy"],
         scope: "version",
      });
      const nulls = await patch(
         {
            name: "pkg",
            description: null,
            explores: null,
            scope: null,
            materialization: null,
         },
         set,
      );
      await nulls.result;
      expect(nulls.updatePackage.calledOnce).toBe(true);
   });

   it("compares explores as the PATCH applies them, normalized", async () => {
      const resident = residentWith({ explores: ["models/a.malloy"] });
      const { result, updatePackage } = await patch(
         { name: "pkg", explores: ["./models/a.malloy"] },
         resident,
      );
      await result;
      expect(updatePackage.calledOnce).toBe(true);
      await expectRefused(
         { name: "pkg", explores: ["./models/b.malloy"] },
         resident,
      );
   });

   it("accepts a PATCH of a location-installed package that only echoes it back", async () => {
      const { result, updatePackage } = await patch({
         name: "pkg",
         location: "gs://bucket/pkg___1.0.0.zip",
         explores: [],
         scope: "package",
         queryableSources: "declared",
      });
      await result;
      expect(updatePackage.calledOnce).toBe(true);

      const full = {
         description: "Sales",
         explores: ["models/a.malloy"],
         queryableSources: "all",
         scope: "version",
         queryMetadata: { team: "x" },
         materialization: {
            schedule: "0 * * * *",
            queryMetadata: { team: "x" },
         },
      };
      const echoed = await patch({ name: "pkg", ...full }, residentWith(full));
      await echoed.result;
      expect(echoed.updatePackage.calledOnce).toBe(true);
   });

   it("still applies metadata to a package that was not installed from a location", async () => {
      const local = { getPackageMetadata: () => ({ name: "pkg" }) };
      const updatePackage = sinon.stub().resolves({ name: "pkg" });
      const { controller } = controllerWith({
         getPackage: async () => local,
         awaitPackageLoads: async () => {},
         installPackage: sinon.stub(),
         updatePackage,
      });
      await controller.updatePackage("env", "pkg", {
         name: "pkg",
         description: "renamed",
      });
      expect(updatePackage.calledOnce).toBe(true);
   });

   it("a PATCH whose location is null is a metadata update", async () => {
      // A client that serializes unset fields as null names nothing to fetch.
      // Read as a location it would reach the downloader, which has no path to
      // make of null, and the request would fail 500.
      const installPackage = sinon.stub().resolves(servedPackage);
      const updatePackage = sinon.stub().resolves({ name: "pkg" });
      const { controller } = controllerWith({
         getPackage: async () => servedPackage,
         awaitPackageLoads: async () => {},
         installPackage,
         updatePackage,
      });

      await controller.updatePackage("env", "pkg", {
         name: "pkg",
         location: null as unknown as string,
         manifestLocation: "gs://bucket/pkg___1.0.0.manifest.json",
      });

      expect(installPackage.called).toBe(false);
      expect(updatePackage.calledOnce).toBe(true);
   });

   it("a PATCH naming the location of an install in flight waits, and is refused only if that install failed", async () => {
      // While an install (a reload's re-fetch, say) runs, the resident copy
      // may be about to change. The PATCH waits, and is decided against what
      // the install leaves resident: a copy from the location it names, so a
      // metadata update; or, after a rollback, the old copy, so a new
      // location, refused.
      const upgraded = {
         getPackageMetadata: () => ({
            name: "pkg",
            location: "gs://bucket/pkg___1.0.1.zip",
         }),
      };
      const body = { name: "pkg", location: "gs://bucket/pkg___1.0.1.zip" };

      let resident: typeof servedPackage = servedPackage; // …1.0.0.zip
      const succeeded = {
         installPackage: sinon.stub().resolves(upgraded),
         updatePackage: sinon.stub().resolves({ name: "pkg" }),
      };
      await controllerWith({
         getPackage: async () => resident,
         awaitPackageLoads: async () => {
            resident = upgraded;
         },
         ...succeeded,
      }).controller.updatePackage("env", "pkg", body);
      expect(succeeded.installPackage.called).toBe(false);
      expect(succeeded.updatePackage.calledOnce).toBe(true);

      const rolledBack = {
         installPackage: sinon.stub().resolves(upgraded),
         updatePackage: sinon.stub().resolves({ name: "pkg" }),
      };
      const error = await controllerWith({
         getPackage: async () => servedPackage, // the rollback restored …1.0.0.zip
         awaitPackageLoads: async () => {},
         ...rolledBack,
      })
         .controller.updatePackage("env", "pkg", body)
         .catch((e: Error) => e);
      expect((error as PackageVersionError).reason).toBe(
         "PACKAGE_NOT_VERSIONED",
      );
      expect(rolledBack.installPackage.called).toBe(false);
      expect(rolledBack.updatePackage.called).toBe(false);
   });

   it("a PATCH with a location on a package not resident here loads it and judges by its recorded location", async () => {
      // Not resident is not absent (after a restart, say): the package is
      // read (a 404 if there is none), and judged by the location it records,
      // as a resident one is.
      const notResident = (getPackage: sinon.SinonStub) => {
         const installPackage = sinon.stub().resolves(servedPackage);
         const updatePackage = sinon.stub().resolves({ name: "pkg" });
         const { controller } = controllerWith({
            awaitPackageLoads: async () => {},
            getPackage,
            installPackage,
            updatePackage,
         });
         return { controller, installPackage, updatePackage };
      };

      // The location it was installed from: a metadata update.
      const same = notResident(sinon.stub().resolves(servedPackage));
      await same.controller.updatePackage("env", "pkg", {
         name: "pkg",
         location: "gs://bucket/pkg___1.0.0.zip",
         manifestLocation: "gs://bucket/pkg___1.0.0.manifest.json",
      });
      expect(same.updatePackage.calledOnce).toBe(true);
      expect(same.installPackage.called).toBe(false);

      // Another location: refused.
      const getPackage = sinon.stub().resolves(servedPackage);
      const other = notResident(getPackage);
      const error = await other.controller
         .updatePackage("env", "pkg", {
            name: "pkg",
            location: "gs://bucket/pkg___1.0.1.zip",
         })
         .catch((e: Error) => e);
      expect((error as PackageVersionError).reason).toBe(
         "PACKAGE_NOT_VERSIONED",
      );
      expect(getPackage.calledOnce).toBe(true);
      expect(other.installPackage.called).toBe(false);
      expect(other.updatePackage.called).toBe(false);
   });
});

describe("PackageController.reloadPackage", () => {
   afterEach(() => {
      sinon.restore();
   });

   it("a reload from the install location re-records that location on the reinstalled copy", async () => {
      // The re-fetched tree's publisher.json carries no `location`, so a
      // reinstall that does not write it back leaves the next same-location
      // PATCH reading as a change, and reinstalling again.
      const location = "gs://bucket/pkg___1.0.0.zip";
      const manifestLocation = "gs://bucket/pkg___1.0.0.manifest.json";
      // What callers set on the served copy since it was installed; the
      // re-fetched tree's publisher.json has none of it.
      const cached = {
         getPackageMetadata: () => ({
            name: "pkg",
            location,
            description: "set by a PATCH",
            manifestLocation,
            scope: "version" as const,
         }),
      };
      const reinstalled = {
         getPackageMetadata: () => ({ name: "pkg", location }),
         getOperationalFields: () => ({}),
         materialization: () => ({ materializationSummary: () => undefined }),
      };
      const getPackage = sinon.stub().resolves(cached);
      const installPackage = sinon.stub().resolves(reinstalled);
      const environmentStore = fakeOf<PackageAdmin>({
         getEnvironment: sinon.stub().resolves({
            assertPackageSpelling: async () => {},
            assertNoPackageCaseConflict: async () => {},
            getVersionService: () => null,
            metadataForRead: (pkg: { getPackageMetadata(): unknown }) =>
               pkg.getPackageMetadata(),
            packageDeletionCount: () => 3,
            getPackage,
            installPackage,
         }),
      });
      const controller = new PackageController(
         environmentStore,
         testRetrieval(environmentStore),
      );
      sinon
         .stub(
            controller as unknown as { downloadInto: () => Promise<void> },
            "downloadInto",
         )
         .resolves();

      const result = await controller.reloadPackage("env", "pkg");

      expect(result.mode).toBe("reinstalled");
      expect(installPackage.calledOnce).toBe(true);
      // The location is re-recorded, and the install keeps the manifest
      // binding (`reload`), reading it under the package lock, or the package
      // would serve live until the next drift check rebinds it. Nothing else
      // the served copy carried is: the description, surface and policy are
      // the re-fetched tree's to declare, and re-applying them would run
      // publish-time checks after the swap.
      expect(installPackage.firstCall.args[2]).toEqual({
         update: { location },
         reload: true,
         deletionsWhenRead: 3,
      });
   });
});

describe("PackageController.addPackage manifestLocation", () => {
   afterEach(() => {
      sinon.restore();
   });

   const installedPackage = {
      formatInvalidExplores: () => "",
      formatInvalidPersistencePolicy: () => "",
      formatLoadGateText: () => "",
      annotationNearMissWarnings: () => [],
      getInputFindings: () => [],
   };

   function addPackageController(environment: object) {
      const environmentStore = fakeOf<PackageAdmin>({
         publisherConfigIsFrozen: false,
         getEnvironment: sinon.stub().resolves({
            assertPackageSpelling: async () => {},
            assertNoPackageCaseConflict: async () => {},
            getVersionService: () => null,
            metadataForRead: (pkg: { getPackageMetadata(): unknown }) =>
               pkg.getPackageMetadata(),
            ...environment,
         }),
      });
      return new PackageController(
         environmentStore,
         testRetrieval(environmentStore),
      );
   }

   it("hands the publish the body's location and manifestLocation", async () => {
      // The downloaded tree's publisher.json does not carry the manifest the
      // orchestrator computed, so the body is the only place it arrives; the
      // version is recorded bound to it. A null serves live.
      versioningOn();
      const versions = versionsPublishing(installedPackage);
      const controller = addPackageController({
         assertPackageSpelling: async () => {},
         assertNoPackageCaseConflict: async () => {},
         getVersionService: () => versions,
      });

      await controller.addPackage("env", {
         name: "pkg",
         location: "gs://bucket/pkg___1.0.0.zip",
         manifestLocation: "gs://bucket/pkg___1.0.0.manifest.json",
         description: "Sales",
      });
      expect(versions.publish.firstCall.args[0]).toBe("pkg");
      expect(versions.publish.firstCall.args[2]).toMatchObject({
         sourceLocation: "gs://bucket/pkg___1.0.0.zip",
         manifestLocation: "gs://bucket/pkg___1.0.0.manifest.json",
         description: "Sales",
         promotion: "on-publish",
      });

      await controller.addPackage("env", {
         name: "pkg",
         location: "gs://bucket/pkg___1.0.0.zip",
         manifestLocation: null,
      });
      expect(versions.publish.secondCall.args[2].manifestLocation).toBeNull();
   });

   it("a versioned publish: an admission refusal is answered, not recorded as a load failure", async () => {
      // The refusal is this request's answer; the caller places the package
      // elsewhere. Recorded, it would sit in /status's load errors until this
      // server next loaded that package, which it may never do. A failure of
      // the server's own (any other 5xx) is still recorded.
      versioningOn();
      const recordPackageAddFailure = sinon.stub();
      const refusing = addPackageController({
         assertPackageSpelling: async () => {},
         assertNoPackageCaseConflict: async () => {},
         getVersionService: () =>
            versionsPublishing(
               installedPackage,
               new PackageAdmissionRefusedError("under memory pressure"),
            ),
         recordPackageAddFailure,
      });
      await expect(
         refusing.addPackage("env", {
            name: "pkg",
            location: "gs://bucket/pkg___1.0.0.zip",
         }),
      ).rejects.toBeInstanceOf(ServiceUnavailableError);
      expect(recordPackageAddFailure.called).toBe(false);

      // Any other 5xx is the server's own problem and is recorded, including
      // a worker-pool failure that is also a ServiceUnavailableError: its
      // message carries the cause (an errno) an operator has to fix.
      const failing = addPackageController({
         assertPackageSpelling: async () => {},
         assertNoPackageCaseConflict: async () => {},
         getVersionService: () =>
            versionsPublishing(
               installedPackage,
               new Error("bucket unreachable"),
            ),
         recordPackageAddFailure,
      });
      await expect(
         failing.addPackage("env", {
            name: "pkg",
            location: "gs://bucket/pkg___1.0.0.zip",
         }),
      ).rejects.toThrow("bucket unreachable");
      expect(recordPackageAddFailure.calledOnce).toBe(true);

      const workerPool = addPackageController({
         assertPackageSpelling: async () => {},
         assertNoPackageCaseConflict: async () => {},
         getVersionService: () =>
            versionsPublishing(
               installedPackage,
               new ServiceUnavailableError(
                  "Package-load worker pool unavailable: EACCES: permission denied",
               ),
            ),
         recordPackageAddFailure,
      });
      await expect(
         workerPool.addPackage("env", {
            name: "pkg",
            location: "gs://bucket/pkg___1.0.0.zip",
         }),
      ).rejects.toBeInstanceOf(ServiceUnavailableError);
      expect(recordPackageAddFailure.calledTwice).toBe(true);
   });
});

describe("PackageController.updatePackage on a versioned package", () => {
   afterEach(() => {
      sinon.restore();
   });

   function versionedPatchController() {
      const loaded = { name: "pkg" };
      const versions = {
         isVersioned: async () => true,
         latestOf: async () => "2.0.0",
         getVersion: async () => ({
            sourceLocation: "gs://bucket/pkg-2.0.0.zip",
         }),
         setManifest: sinon.stub().resolves(loaded),
         setPackageDescription: sinon.stub().resolves(undefined),
      };
      const environmentStore = fakeOf<PackageAdmin>({
         publisherConfigIsFrozen: false,
         getEnvironment: sinon.stub().resolves({
            assertPackageSpelling: async () => {},
            assertNoPackageCaseConflict: async () => {},
            getVersionService: () => versions,
            getPackage: sinon.stub().resolves(loaded),
            describePackage: sinon
               .stub()
               .resolves({ name: "pkg", versionId: "2.0.0" }),
            withPackageLock: async (_n: string, fn: () => Promise<unknown>) =>
               fn(),
         }),
      });
      return {
         controller: new PackageController(
            environmentStore,
            testRetrieval(environmentStore),
         ),
         versions,
      };
   }

   it("rebinds latest to a manifest URI, and leaves the binding alone on a null or empty one", async () => {
      // A generated client serializes a field it was never given as null, so
      // a null is unset here, as it is on a publish. Read as a clear, it
      // would turn latest back to serving live with a 200. Clearing is
      // PUT .../versions/{version}/manifest's.
      const { controller, versions } = versionedPatchController();
      for (const manifestLocation of [null, ""]) {
         const patched = await controller.updatePackage("env", "pkg", {
            name: null as unknown as string,
            location: null as unknown as string,
            manifestLocation,
            description: null as unknown as string,
         });
         expect(patched).toMatchObject({ versionId: "2.0.0" });
      }
      expect(versions.setManifest.called).toBe(false);

      await controller.updatePackage("env", "pkg", {
         manifestLocation: "gs://bucket/pkg-2.0.0.manifest.json",
      });
      expect(versions.setManifest.firstCall.args).toEqual([
         "pkg",
         "2.0.0",
         "gs://bucket/pkg-2.0.0.manifest.json",
      ]);
   });
});

describe("PackageController.addPackage from a location", () => {
   const installedPackage = {
      formatInvalidExplores: () => "",
      formatInvalidPersistencePolicy: () => "",
      formatLoadGateText: () => "",
      annotationNearMissWarnings: () => [],
      getInputFindings: () => [],
   };

   afterEach(() => {
      sinon.restore();
   });

   function controllerWith(versions: object, installPackage: sinon.SinonStub) {
      const environmentStore = fakeOf<PackageAdmin>({
         publisherConfigIsFrozen: false,
         getEnvironment: sinon.stub().resolves({
            assertPackageSpelling: async () => {},
            assertNoPackageCaseConflict: async () => {},
            getVersionService: () => versions,
            installPackage,
         }),
      });
      return new PackageController(
         environmentStore,
         testRetrieval(environmentStore),
      );
   }

   it("refuses a location publish with 409 VERSION_REGISTRY_UNBOUND when the environment's version registry is not bound, never installing in place", async () => {
      const installPackage = sinon.stub().resolves(installedPackage);
      const error = await controllerWith(null as never, installPackage)
         .addPackage("env", { name: "pkg", location: "gs://bucket/pkg.zip" })
         .catch((e: unknown) => e);
      expect(error).toBeInstanceOf(VersionRegistryUnboundError);
      expect((error as Error).message).toContain("Environment env");
      const answered = internalErrorToHttpError(error as Error, { log: false });
      expect([answered.status, answered.json.reason]).toEqual([
         409,
         "VERSION_REGISTRY_UNBOUND",
      ]);
      expect(installPackage.called).toBe(false);
   });

   it("publishes a version even where PUBLISHER_PACKAGE_VERSIONING=off is still set", async () => {
      // The retired setting is not read: nothing turns versioning off.
      versioning("off");
      const versions = versionsPublishing(installedPackage);
      const installPackage = sinon.stub().resolves(installedPackage);
      await controllerWith(versions, installPackage).addPackage("env", {
         name: "pkg",
         location: "gs://bucket/pkg.zip",
      });
      expect(versions.publish.calledOnce).toBe(true);
      expect(installPackage.called).toBe(false);
   });

   it("on: a tree that declares no version is refused with the version service's 400", async () => {
      versioningOn();
      const versions = versionsPublishing(
         installedPackage,
         new PackageVersionError("PACKAGE_VERSION_MISSING", "no version"),
      );
      const installPackage = sinon.stub().resolves(installedPackage);
      const refused = await controllerWith(versions, installPackage)
         .addPackage("env", { name: "pkg", location: "gs://bucket/pkg.zip" })
         .then(
            () => undefined,
            (err: unknown) => err,
         );
      expect((refused as PackageVersionError).reason).toBe(
         "PACKAGE_VERSION_MISSING",
      );
      expect(installPackage.called).toBe(false);
   });
});

/**
 * A version service whose publish fails with `failWith` (as a download, or a
 * tree with no version, does), or otherwise runs the publish checks it is
 * handed on `loaded`, as the real one does before it records anything, and
 * answers with it.
 */
function versionsPublishing(loaded: unknown, failWith?: Error) {
   return {
      isVersioned: async () => false,
      publish: sinon
         .stub()
         .callsFake(
            async (
               _packageName: string,
               _downloader: unknown,
               options: { validate?: (pkg: unknown) => string | undefined },
            ) => {
               if (failWith) throw failWith;
               const msg = options.validate?.(loaded);
               if (msg) throw new BadRequestError(msg);
               return { loaded, version: {}, created: true };
            },
         ),
   };
}

describe("PackageController.getPackageBuildPlan", () => {
   function controllerServing(pkg: {
      getBuildPlan: () => unknown;
      isBuildPlanUnavailable: () => boolean;
      whenBuildPlanCurrent?: () => Promise<void>;
      getVersionId?: () => string | undefined;
   }): PackageController {
      const environmentStore = fakeOf<PackageAdmin>({
         getEnvironment: sinon.stub().resolves({
            getPackage: sinon.stub().resolves({
               whenBuildPlanCurrent: () => Promise.resolve(),
               getPackagePath: () => "/data/env/pkg",
               ...pkg,
            }),
         }),
      });
      return new PackageController(
         environmentStore,
         testRetrieval(environmentStore),
      );
   }

   it("is the load's plan", async () => {
      // Its files named in the package's folder, not the one it compiles in.
      const inFolder = (url: string) => ({
         graphs: [],
         sources: { [`s@${url}`]: {} },
      });
      const plan = inFolder(compileURL("m.malloy").href);
      const controller = controllerServing({
         getBuildPlan: () => plan,
         isBuildPlanUnavailable: () => false,
      });
      expect(await controller.getPackageBuildPlan("env", "pkg")).toEqual(
         inFolder(pathToFileURL("/data/env/pkg/m.malloy").href) as never,
      );
   });

   it("waits for a re-derivation a connection edit started (ms2data/service#6145)", async () => {
      // A connection edit can move content addresses; the route must never
      // hand out the plan from before it.
      const stale = { graphs: [], sources: { s: { sourceEntityId: "old" } } };
      const fresh = { graphs: [], sources: { s: { sourceEntityId: "new" } } };
      let current: unknown = stale;
      let finish!: () => void;
      const refreshed = new Promise<void>((resolve) => {
         finish = () => {
            current = fresh;
            resolve();
         };
      });
      const controller = controllerServing({
         getBuildPlan: () => current,
         isBuildPlanUnavailable: () => false,
         whenBuildPlanCurrent: () => refreshed,
      });
      const read = controller.getPackageBuildPlan("env", "pkg");
      // Let the route reach the plan read before the refresh lands.
      await new Promise((resolve) => setTimeout(resolve, 10));
      finish();
      expect(await read).toEqual(fresh as unknown as Awaited<typeof read>);
   });

   it("answers 503 with Retry-After when the re-derivation outlasts the wait (BuildPlanRefreshingError)", async () => {
      const controller = controllerServing({
         getBuildPlan: () => null,
         isBuildPlanUnavailable: () => false,
         whenBuildPlanCurrent: () =>
            Promise.reject(new BuildPlanRefreshingError("refreshing")),
      });
      const err = await controller
         .getPackageBuildPlan("env", "pkg")
         .catch((e: unknown) => e);
      expect(err).toBeInstanceOf(BuildPlanRefreshingError);
      const answer = internalErrorToHttpError(err as Error, { log: false });
      expect(answer.status).toBe(503);
      expect(answer.headers).toEqual({ "Retry-After": "5" });
      expect(answer.json.reason).toBe("BUILD_PLAN_REFRESHING");
   });

   it("answers the stored tables' part, marked, where the extracts could not be planned, and asks nothing else of the package", async () => {
      const marked = {
         graphs: [],
         sources: { s: {} },
         extractsUnplanned: true,
      };
      // The double has the plan and nothing that plans: a read that started
      // a planning would call what it lacks, and throw.
      const controller = controllerServing({
         getBuildPlan: () => marked,
         isBuildPlanUnavailable: () => false,
      });
      expect(await controller.getPackageBuildPlan("env", "pkg")).toEqual(
         marked as never,
      );
   });

   it("hands out the package's one plan, its indexes included", async () => {
      // The empty plan of a package that plans no table is the package's
      // to render (index_upstreams.spec.ts).
      const served = {
         graphs: [],
         sources: {},
         refusedSources: {},
         omittedSources: [],
         omittedFiles: [],
         indexes: [],
      };
      const controller = controllerServing({
         getBuildPlan: () => served,
         isBuildPlanUnavailable: () => false,
      });
      expect(await controller.getPackageBuildPlan("env", "pkg")).toEqual(
         served as never,
      );
   });

   it("hands out the plan's omittedSources as the package derived them", async () => {
      const plan = {
         graphs: [],
         sources: {},
         refusedSources: {},
         omittedSources: [
            {
               sourceID:
                  "orders__rollup__category__1@file:///p/m.malloy.preaggregate.malloy",
               reason: "rollup_companion_failed",
            },
         ],
      };
      const controller = controllerServing({
         getBuildPlan: () => plan,
         isBuildPlanUnavailable: () => false,
      });
      expect(
         (await controller.getPackageBuildPlan("env", "pkg")).omittedSources,
      ).toEqual(plan.omittedSources);
   });

   it("is a 409 BUILD_PLAN_UNAVAILABLE when the plan could not be derived at load", async () => {
      const controller = controllerServing({
         getBuildPlan: () => null,
         isBuildPlanUnavailable: () => true,
      });
      const error = await controller.getPackageBuildPlan("env", "pkg").then(
         () => undefined,
         (e: unknown) => e,
      );
      expect(error).toBeInstanceOf(BuildPlanUnavailableError);
      expect(internalErrorToHttpError(error as Error)).toMatchObject({
         status: 409,
         json: { reason: "BUILD_PLAN_UNAVAILABLE" },
      });
   });

   it("tells a published version to publish again, and a package to reload", async () => {
      const messageFor = async (versionId: string | undefined) => {
         const controller = controllerServing({
            getBuildPlan: () => null,
            isBuildPlanUnavailable: () => true,
            getVersionId: () => versionId,
         });
         return controller.getPackageBuildPlan("env", "pkg").then(
            () => "",
            (e: Error) => e.message,
         );
      };
      expect(await messageFor(undefined)).toContain("reload the package");
      const version = await messageFor("1.0.0");
      expect(version).toContain("publish a new version");
      expect(version).not.toContain("reload the");
   });
});

describe("PackageController.dryRunPackage", () => {
   type DryRunOptions = {
      validate?: (pkg: unknown) => string | undefined;
      describe: (pkg: unknown, versionId: string | undefined) => unknown;
   };

   /** A controller whose environment answers a dry run with `answer`. */
   function controllerWith(
      answer: (options: DryRunOptions) => Promise<unknown>,
      { frozen = false, versioned = true } = {},
   ) {
      const seen: DryRunOptions[] = [];
      const environment = {
         assertPackageSpelling: async () => {},
         assertNoPackageCaseConflict: async () => {},
         getVersionService: () => (versioned ? {} : null),
         dryRunInstall: (
            _name: string,
            _download: unknown,
            options: DryRunOptions,
         ) => {
            seen.push(options);
            return answer(options);
         },
      };
      const getEnvironment = sinon.stub().resolves(environment);
      const controller = new PackageController(
         fakeOf<PackageAdmin>({
            publisherConfigIsFrozen: frozen,
            getEnvironment,
         }),
         testRetrieval(
            fakeOf<PackageAdmin>({
               publisherConfigIsFrozen: frozen,
               getEnvironment,
            }),
         ),
      );
      return { controller, seen, getEnvironment };
   }

   /** A loaded package's facade: `verdicts` previewed, and no summary. */
   const facade = (
      verdicts: unknown[] = [],
      summary: (verdicts: unknown[]) => unknown = () => undefined,
   ) => ({
      // No contract captured: a dry run adds nothing about its inputs.
      inputsAnswer: () => ({}),
      // Nor any finding of its load.
      getInputFindings: () => [],
      getPackagePath: () => "/data/env/pkg",
      materialization: () => ({
         previewServeVerdicts: async () => verdicts,
         materializationSummary: (draft: unknown, judged: unknown[]) => {
            // The dry run judges its own verdicts; it plans no draft.
            expect(draft).toBeUndefined();
            return summary(judged);
         },
      }),
   });
   const loadedPackage = {
      getPackageMetadata: () => ({ name: "pkg", warnings: [] }),
      ...facade(),
      getBuildPlan: () => ({ graphs: [], sources: {} }),
      isBuildPlanUnavailable: () => false,
   };
   const body = { name: "pkg", location: "gs://bucket/pkg.zip" };

   it("is refused on a frozen server, as a publish is, before anything is loaded", async () => {
      const { controller, getEnvironment } = controllerWith(async () => ({}), {
         frozen: true,
      });
      await expect(
         controller.dryRunPackage("env", body),
      ).rejects.toBeInstanceOf(FrozenConfigError);
      expect(getEnvironment.called).toBe(false);
   });

   it("answers the plan with its mark where the extracts could not be planned, also when extracts are all the package stores", async () => {
      const marked = { graphs: [], sources: {}, extractsUnplanned: true };
      const { controller } = controllerWith(async (options) =>
         options.describe(
            { ...loadedPackage, getBuildPlan: () => marked },
            undefined,
         ),
      );
      const answer = await controller.dryRunPackage("env", body);
      expect(answer.buildPlan).toEqual(marked as never);
   });

   it("answers the package as it would load, with the location it came from and no serving state", async () => {
      const { controller } = controllerWith(async (options) =>
         options.describe(loadedPackage, undefined),
      );
      const answer = await controller.dryRunPackage("env", body);
      expect(answer).toEqual({
         name: "pkg",
         warnings: [],
         location: "gs://bucket/pkg.zip",
      });
   });

   it("applies a binding record to the staged copy before the publish's checks, refusing what the publish refuses", async () => {
      const contract = {
         inputs: [{ connectionName: "lake", handle: "orders", kind: "table" }],
      };
      /** A staged copy whose findings the record's verdicts decide. */
      const staged = () => {
         let findings: { severity: string; code: string; message: string }[] =
            [];
         return {
            ...loadedPackage,
            getInputContract: () => contract,
            getStoredContract: () => contract,
            formatInvalidExplores: () => "",
            formatInvalidPersistencePolicy: () => "",
            formatLoadGateText: () => "",
            annotationNearMissWarnings: () => [],
            getInputFindings: () => findings,
            // Refusing the one source it serves: nothing servable.
            applyRecordedVerdicts: (
               verdicts: Map<string, { verdict: string }>,
            ) => {
               if (
                  [...verdicts.values()].some((v) => v.verdict === "refused")
               ) {
                  findings = [
                     {
                        severity: "error",
                        code: "load-nothing-servable",
                        message: "No source of the package can be served.",
                     },
                  ];
               }
               return true;
            },
         };
      };
      const { controller } = controllerWith(async (options) => {
         const pkg = staged();
         options.validate?.(pkg);
         return options.describe(pkg, undefined);
      });
      const withRecord = (handle: string, verdict = "bound") => ({
         ...body,
         bindingRecord: {
            generation: 1,
            handles: [
               {
                  connectionName: "lake",
                  handle,
                  verdict,
                  reason: verdict === "bound" ? "healed" : "refused",
                  ...(verdict === "refused"
                     ? {
                          findings: [
                             {
                                id: "0123456789abcdef",
                                scope: "source",
                                cause: "origin",
                                code: "load-table-missing",
                                severity: "error",
                                message: "gone",
                                why: "",
                                phase: "load",
                                detectedAt: "2026-12-12T00:00:00.000Z",
                             },
                          ],
                       }
                     : {}),
               },
            ],
         },
      });
      await expect(
         controller.dryRunPackage("env", withRecord("absent") as never),
      ).rejects.toThrow(/reads no handle absent/);
      await expect(
         controller.dryRunPackage(
            "env",
            withRecord("orders", "refused") as never,
            true,
         ),
      ).rejects.toBeInstanceOf(InputsRefusedError);
      // A request with a binding record is a placement: not strict unless
      // it says so, so the refusal degrades it and is answered.
      const degraded = await controller.dryRunPackage(
         "env",
         withRecord("orders", "refused") as never,
      );
      expect((degraded.inputFindings ?? []).map((f) => f.code)).toEqual([
         "load-nothing-servable",
      ]);
      await controller.dryRunPackage("env", withRecord("orders") as never);
   });

   it("passes a binding record over on a copy with no contract, as the publish does", async () => {
      let applied = 0;
      const { controller, seen } = controllerWith(async (options) => {
         const pkg = {
            ...loadedPackage,
            getInputContract: () => undefined,
            formatInvalidExplores: () => "",
            formatInvalidPersistencePolicy: () => "",
            formatLoadGateText: () => "",
            annotationNearMissWarnings: () => [],
            getInputFindings: () => [],
            applyRecordedVerdicts: () => {
               applied += 1;
               return true;
            },
         };
         options.validate?.(pkg);
         return options.describe(pkg, undefined);
      });
      await controller.dryRunPackage("env", {
         ...body,
         manifestLocation: "gs://bucket/manifest.json",
         bindingRecord: { generation: 1, handles: [] },
      } as never);
      expect(applied).toBe(0);
      // A placement, not strict: its load is an accepted version's
      // (docs/inputs.md, §5).
      expect((seen[0] as { publish?: unknown }).publish).toEqual({
         contract: undefined,
         accepted: true,
      });
   });

   it("forwards the input contract a dry run's load captured", async () => {
      const inputs = {
         inferredContracts: [{ connectionName: "lake", table: "orders" }],
         inputs: [{ connectionName: "lake", handle: "orders" }],
         contract: { contractsMalloy: "source: x", schema: { inputs: [] } },
      };
      const { controller } = controllerWith(async (options) =>
         options.describe(
            { ...loadedPackage, inputsAnswer: () => inputs },
            undefined,
         ),
      );
      const answer = await controller.dryRunPackage("env", body);
      expect(answer).toMatchObject(inputs);
   });

   // ms2data/service#7090: what a publish would build and serve.
   it("adds the build plan and the previewed serve verdicts when the package materializes", async () => {
      const buildPlan = {
         graphs: [],
         sources: { "orders@file:///pkg/m.malloy": { name: "orders" } },
      };
      const verdict = {
         sourceName: "orders",
         sourceID: "orders@file:///pkg/m.malloy",
         origin: "persist",
         tier: "database",
         verdict: "awaiting_build",
         message: "`orders` will serve from its table once a build binds it.",
      };
      const summary = {
         mode: "local",
         counts: {
            bound: 0,
            awaiting_build: 1,
            not_buildable: 0,
            refused: 0,
            failed: 0,
         },
         items: [{ name: "orders", state: "awaiting_build" }],
      };
      let judged: unknown[] | undefined;
      const { controller } = controllerWith(async (options) =>
         options.describe(
            {
               ...loadedPackage,
               ...facade([verdict], (verdicts) => {
                  judged = verdicts;
                  return summary;
               }),
               getBuildPlan: () => buildPlan,
            },
            undefined,
         ),
      );
      const answer = await controller.dryRunPackage("env", body);
      expect(answer).toMatchObject({
         buildPlan,
         serveVerdicts: [verdict],
         materializationSummary: summary,
      });
      // The summary is judged over the very verdicts the answer carries.
      expect(judged).toEqual([verdict]);
   });

   it("M-15: answers the one build plan of a package whose only stored sources are extracts", async () => {
      const served = {
         graphs: [],
         sources: { "q@file:///pkg/m.malloy": { name: "q" } },
      };
      const { controller } = controllerWith(async (options) =>
         options.describe(
            {
               ...loadedPackage,
               getBuildPlan: () => served,
            },
            undefined,
         ),
      );
      const answer = await controller.dryRunPackage("env", body);
      expect((answer as { buildPlan?: unknown }).buildPlan).toEqual(served);
   });

   it("answers a plan that holds only a file omission, so the caller sees the failure", async () => {
      const plan = {
         graphs: [],
         sources: {},
         omittedFiles: [
            { file: "file:///pkg/m.malloy", reason: "rollup_companion_failed" },
         ],
      };
      const { controller } = controllerWith(async (options) =>
         options.describe(
            { ...loadedPackage, getBuildPlan: () => plan },
            undefined,
         ),
      );
      const answer = await controller.dryRunPackage("env", body);
      expect((answer as { buildPlan?: unknown }).buildPlan).toEqual(plan);
   });

   it("M-15: answers no plan when the persist plan could not be derived, though extracts are planned", async () => {
      const { controller } = controllerWith(async (options) =>
         options.describe(
            {
               ...loadedPackage,
               isBuildPlanUnavailable: () => true,
               getBuildPlan: () => ({
                  graphs: [],
                  sources: { "q@file:///pkg/m.malloy": { name: "q" } },
               }),
            },
            undefined,
         ),
      );
      const answer = await controller.dryRunPackage("env", body);
      expect((answer as { buildPlan?: unknown }).buildPlan).toBeUndefined();
   });

   it("M-15: lets an extract plan still being made reach the caller, never reading as no extracts", async () => {
      const refreshing = new Error("refreshing");
      const { controller } = controllerWith(async (options) =>
         options.describe(
            {
               ...loadedPackage,
               getBuildPlan: () => {
                  throw refreshing;
               },
            },
            undefined,
         ),
      );
      await expect(controller.dryRunPackage("env", body)).rejects.toBe(
         refreshing,
      );
   });

   it("refuses inputs that fail their binding check 424, as a strict publish does, unless strict=false", async () => {
      versioningOn();
      const { controller, seen } = controllerWith(
         async (options) => options.describe(loadedPackage, "1.2.0"),
         { versioned: true },
      );
      const drifted = {
         formatInvalidExplores: () => "",
         formatInvalidPersistencePolicy: () => "",
         formatLoadGateText: () => "",
         annotationNearMissWarnings: () => [],
         getInputFindings: () => [
            {
               id: "f",
               scope: "source",
               cause: "origin",
               code: "load-type-field-missing",
               severity: "error",
               message: "m",
               why: "w",
               phase: "load",
               detectedAt: "t",
            },
         ],
      };
      await controller.dryRunPackage("env", body);
      expect(() => seen[0].validate!(drifted)).toThrow(InputsRefusedError);
      await controller.dryRunPackage("env", body, false);
      expect(seen[1].validate!(drifted)).toBeUndefined();
   });

   it("places a version whose request carries a contractLocation without strictPublish, unless strict=true", async () => {
      versioningOn();
      const drifted = {
         formatInvalidExplores: () => "",
         formatInvalidPersistencePolicy: () => "",
         formatLoadGateText: () => "",
         annotationNearMissWarnings: () => [],
         getInputFindings: () => [
            {
               id: "f",
               scope: "source",
               cause: "origin",
               code: "load-type-field-missing",
               severity: "error",
               message: "m",
               why: "w",
               phase: "load",
               detectedAt: "t",
            },
         ],
      };
      const versions = versionsPublishing(drifted);
      const environmentStore = fakeOf<PackageAdmin>({
         publisherConfigIsFrozen: false,
         getEnvironment: sinon.stub().resolves({
            assertPackageSpelling: async () => {},
            assertNoPackageCaseConflict: async () => {},
            getVersionService: () => versions,
         }),
      });
      const controller = new PackageController(
         environmentStore,
         testRetrieval(environmentStore),
      );
      const publish = { name: "pkg", location: "gs://bucket/pkg.zip" };
      const placement = {
         ...publish,
         contractLocation: "gs://bucket/pkg/1.0.0/contract.json",
      };
      // A publish stays strict under strictPublish (on by default).
      await expect(
         controller.addPackage("env", publish as never),
      ).rejects.toBeInstanceOf(InputsRefusedError);
      // A placement of an accepted version degrades instead.
      await controller.addPackage("env", placement as never);
      // Unless the host asks for a strict load.
      await expect(
         controller.addPackage("env", placement as never, true),
      ).rejects.toBeInstanceOf(InputsRefusedError);
   });

   it("dry-runs a request that carries a contractLocation as the placement it previews: not strict, unless strict=true", async () => {
      versioningOn();
      const { controller, seen } = controllerWith(
         async (options) => options.describe(loadedPackage, "1.2.0"),
         { versioned: true },
      );
      const drifted = {
         formatInvalidExplores: () => "",
         formatInvalidPersistencePolicy: () => "",
         formatLoadGateText: () => "",
         annotationNearMissWarnings: () => [],
         getInputFindings: () => [
            {
               id: "f",
               scope: "source",
               cause: "origin",
               code: "load-type-field-missing",
               severity: "error",
               message: "m",
               why: "w",
               phase: "load",
               detectedAt: "t",
            },
         ],
      };
      const placement = {
         ...body,
         contractLocation: "gs://bucket/pkg/1.0.0/contract.json",
      };
      await controller.dryRunPackage("env", placement as never);
      expect(seen[0].validate!(drifted)).toBeUndefined();
      await controller.dryRunPackage("env", placement as never, true);
      expect(() => seen[1].validate!(drifted)).toThrow(InputsRefusedError);
   });

   it("with versioning on, reads the tree's version and names it in the answer", async () => {
      versioningOn();
      const { controller } = controllerWith(
         async (options) => options.describe(loadedPackage, "1.2.0"),
         { versioned: true },
      );
      const answer = await controller.dryRunPackage("env", body);
      expect((answer as { versionId?: string }).versionId).toBe("1.2.0");
   });

   it("with versioning on, refuses the request fields a versioned publish refuses, before loading anything", async () => {
      versioningOn();
      const { controller, seen } = controllerWith(
         async (options) => options.describe(loadedPackage, "1.2.0"),
         { versioned: true },
      );
      await expect(
         controller.dryRunPackage("env", {
            ...body,
            manifestLocation: "relative/manifest.json",
         }),
      ).rejects.toBeInstanceOf(BadRequestError);
      await expect(
         controller.dryRunPackage("env", {
            ...body,
            description: 7 as unknown as string,
         }),
      ).rejects.toBeInstanceOf(BadRequestError);
      expect(seen).toHaveLength(0);
      // A manifest location it can read, and null (serve live), are accepted.
      await controller.dryRunPackage("env", {
         ...body,
         manifestLocation: "gs://bucket/manifest.json",
      });
      expect(seen).toHaveLength(1);
   });

   it("answers 409 VERSION_REGISTRY_UNBOUND naming the environment when its version registry is not bound, loading nothing", async () => {
      const { controller, seen } = controllerWith(
         async (options) => options.describe(loadedPackage, undefined),
         { versioned: false },
      );
      const error = await controller
         .dryRunPackage("env", body)
         .catch((e: unknown) => e);
      expect(error).toBeInstanceOf(VersionRegistryUnboundError);
      expect((error as Error).message).toContain("Environment env");
      const answered = internalErrorToHttpError(error as Error, { log: false });
      expect([answered.status, answered.json.reason]).toEqual([
         409,
         "VERSION_REGISTRY_UNBOUND",
      ]);
      expect(seen).toHaveLength(0);
   });

   it("reads a version even where PUBLISHER_PACKAGE_VERSIONING=off is still set", async () => {
      versioning("off");
      const { controller } = controllerWith(
         async (options) => options.describe(loadedPackage, undefined),
         { versioned: true },
      );
      await controller.dryRunPackage("env", body);
   });

   it("classifies a failure without logging it, since the route logs it once", async () => {
      const errorLog = spyOn(logger, "error");
      try {
         const { controller } = controllerWith(async () => {
            throw new Error("EACCES: /var/publisher");
         });
         await expect(controller.dryRunPackage("env", body)).rejects.toThrow(
            "EACCES",
         );
         expect(errorLog).not.toHaveBeenCalled();
      } finally {
         errorLog.mockRestore();
      }
   });

   it("passes a memory-backpressure refusal through as the publish would answer it", async () => {
      const { controller } = controllerWith(async () => {
         throw new PackageAdmissionRefusedError("memory pressure");
      });
      const error = await controller
         .dryRunPackage("env", body)
         .catch((e: unknown) => e);
      expect(error).toBeInstanceOf(PackageAdmissionRefusedError);
      expect(
         internalErrorToHttpError(error as Error, { log: false }).status,
      ).toBe(503);
   });
});
