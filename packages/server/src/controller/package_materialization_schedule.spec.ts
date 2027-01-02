// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A single-package read carries `materializationSchedule`: where this
// server's scheduler holds the schedule the package declares.

import { describe, expect, it } from "bun:test";
import sinon from "sinon";
import type {
   MaterializationScheduleReader,
   PackageAdmin,
} from "../service/server_root/environment_ports";
import { fakeOf } from "../test_helpers/store_fakes";
import { testRetrieval } from "../test_helpers/test_retrieval";
import { PackageController } from "./package.controller";

const HOURLY = "0 * * * *";

function controllerFor(opts: {
   schedule?: string | null;
   versionId?: string;
   disarmedReason?: string;
   reasonThrows?: boolean;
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
         scheduleDisarmedReason: () => {
            if (opts.reasonThrows) throw new Error("metadata unread");
            return opts.disarmedReason;
         },
      }),
   };
   const environment = {
      getPackage: sinon.stub().resolves(_package),
      metadataForRead: (pkg: { getPackageMetadata(): unknown }) =>
         pkg.getPackageMetadata(),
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

   it("is disarmed with the package's own binding or policy reason before the scheduler's view", async () => {
      const scheduleStatus = sinon.stub();
      const recordedSchedule = sinon.stub().returns({
         cron: HOURLY,
         state: "armed",
         failureStreak: 0,
      });
      const pkg = await controllerFor({
         schedule: HOURLY,
         versionId: "1.0.0",
         disarmedReason: "host_owned",
         scheduler: {
            scheduleStatus,
            recordedSchedule,
            schedulerStatus: () => ({ enabled: true }),
         },
      }).getPackage("env", "pkg", false);
      expect(pkg.materializationSchedule).toEqual({
         cron: HOURLY,
         state: "disarmed",
         reason: "host_owned",
         failureStreak: 0,
      });
      expect(recordedSchedule.called).toBe(false);
      expect(scheduleStatus.called).toBe(false);
   });

   it("is disarmed not_latest from the package only until a sweep records the version", async () => {
      const view = {
         cron: HOURLY,
         state: "armed" as const,
         nextFireAt: "2026-01-01T01:00:00.000Z",
         failureStreak: 0,
      };
      const recordedSchedule = sinon.stub().returns(undefined);
      const scheduler = {
         scheduleStatus: sinon.stub(),
         recordedSchedule,
         schedulerStatus: () => ({ enabled: true as const }),
      };
      const read = () =>
         controllerFor({
            schedule: HOURLY,
            versionId: "1.0.0",
            disarmedReason: "not_latest",
            scheduler,
         }).getPackage("env", "pkg", false);
      expect((await read()).materializationSchedule).toEqual({
         cron: HOURLY,
         state: "disarmed",
         reason: "not_latest",
         failureStreak: 0,
      });
      // The sweep chose this version as `latest` after a move the status
      // snapshot has not read yet: the sweep's record answers.
      recordedSchedule.returns(view);
      expect((await read()).materializationSchedule).toEqual(view);
      expect(scheduler.scheduleStatus.called).toBe(false);
   });

   it("is the scheduler's view when the package's reason cannot be read", async () => {
      const view = { cron: HOURLY, state: "armed" as const, failureStreak: 0 };
      const scheduleStatus = sinon.stub().returns(view);
      const pkg = await controllerFor({
         schedule: HOURLY,
         versionId: "1.0.0",
         reasonThrows: true,
         scheduler: {
            scheduleStatus,
            recordedSchedule: () => undefined,
            schedulerStatus: () => ({ enabled: true }),
         },
      }).getPackage("env", "pkg", false);
      expect(pkg.materializationSchedule).toEqual(view);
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
            recordedSchedule: () => undefined,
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
