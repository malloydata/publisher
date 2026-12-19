// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A single-package read carries `materializationSchedule`: where this
// server's scheduler holds the schedule the package declares.

import { describe, expect, it } from "bun:test";
import sinon from "sinon";
import type {
   MaterializationScheduleReader,
   PackageAdmin,
} from "../service/environment_ports";
import { fakeOf } from "../test_helpers/store_fakes";
import { testRetrieval } from "../test_helpers/test_retrieval";
import { PackageController } from "./package.controller";

const HOURLY = "0 * * * *";

function controllerFor(opts: {
   schedule?: string | null;
   versionId?: string;
   disarmedReason?: string;
   scheduler?: MaterializationScheduleReader;
}) {
   const metadata = {
      name: "pkg",
      resource: "/pkg",
      materialization: { schedule: opts.schedule ?? null },
      ...(opts.versionId ? { versionId: opts.versionId } : {}),
   };
   const _package = {
      getPackageMetadata: () => metadata,
      materialization: () => ({
         scheduleDisarmedReason: () => opts.disarmedReason,
      }),
   };
   const environment = {
      getPackage: sinon.stub().resolves(_package),
      describePackage: async () => metadata,
   };
   const environmentStore = fakeOf<PackageAdmin>({
      getEnvironment: sinon.stub().resolves(environment),
      materializationScheduler: () => opts.scheduler,
   });
   return new PackageController(
      environmentStore,
      testRetrieval(environmentStore),
   );
}

describe("PackageController.getPackage: materializationSchedule", () => {
   it("is absent when the package declares no schedule", async () => {
      const pkg = await controllerFor({}).getPackage("env", "pkg", false);
      expect(pkg.materializationSchedule).toBeUndefined();
   });

   it("is disarmed scheduler_off when no scheduler runs", async () => {
      const pkg = await controllerFor({ schedule: HOURLY }).getPackage(
         "env",
         "pkg",
         false,
      );
      expect(pkg.materializationSchedule).toEqual({
         cron: HOURLY,
         state: "disarmed",
         reason: "scheduler_off",
         failureStreak: 0,
      });
   });

   it("is disarmed with the package's own reason before the scheduler's view", async () => {
      const scheduleStatus = sinon.stub();
      const pkg = await controllerFor({
         schedule: HOURLY,
         versionId: "1.0.0",
         disarmedReason: "not_latest",
         scheduler: {
            scheduleStatus,
            schedulerStatus: () => ({ enabled: true }),
         },
      }).getPackage("env", "pkg", false);
      expect(pkg.materializationSchedule).toEqual({
         cron: HOURLY,
         state: "disarmed",
         reason: "not_latest",
         failureStreak: 0,
      });
      expect(scheduleStatus.called).toBe(false);
   });

   it("is the scheduler's view of the package or version otherwise", async () => {
      const view = {
         cron: HOURLY,
         state: "held" as const,
         heldBy: "run-1",
         failureStreak: 0,
      };
      const scheduleStatus = sinon.stub().returns(view);
      const pkg = await controllerFor({
         schedule: HOURLY,
         versionId: "1.0.0",
         scheduler: {
            scheduleStatus,
            schedulerStatus: () => ({ enabled: true }),
         },
      }).getPackage("env", "pkg", false);
      expect(pkg.materializationSchedule).toEqual(view);
      expect(scheduleStatus.firstCall.args).toEqual([
         { environmentName: "env", packageName: "pkg", versionId: "1.0.0" },
         HOURLY,
      ]);
   });
});
